# Copyright 2026 The Veridelta Contributors
# SPDX-License-Identifier: Apache-2.0

"""Resolve the rule that governs each column, and predict its type after its rules.

The engine, pushdown, `suggest`, and the config checks all read these helpers, so
this module sits below the other private modules and imports none of them.
"""

import re
from collections import Counter
from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import Final, NamedTuple, TypedDict, TypeGuard, cast

import polars as pl

from veridelta.exceptions import ConfigError, DataIntegrityError
from veridelta.models import (
    CastTarget,
    ColumnRules,
    DiffConfig,
    DiffRule,
    SentinelValue,
    WhitespaceMode,
    normalize_column_name,
)


class EffectiveRule(TypedDict):
    """Per-column settings after specific, pattern, and global rules are merged."""

    abs_tol: float
    rel_tol: float
    treat_null: bool
    whitespace: WhitespaceMode
    null_values: list[SentinelValue]
    null_values_explicit: bool
    case_insensitive: bool
    regex_replace: dict[str, str] | None
    value_map: dict[str, str] | None
    pad_zeros: int | None
    datetime_format: str | None
    timezone: str | None
    cast_to: CastTarget | None
    ignore: bool
    max_levenshtein_distance: int | None
    min_jaro_winkler_similarity: float | None


def unusable_sentinel_error(
    column: str, dtype: pl.DataType, sentinels: Sequence[SentinelValue]
) -> ConfigError:
    """Build the error for an explicit rule whose sentinels can never match."""
    return ConfigError(
        f"Column '{column}' has type {dtype}, which cannot hold any of the "
        f"null_values {list(sentinels)!r} configured for it. Quote text sentinels "
        "and leave numbers unquoted so each one matches its column type."
    )


def unparsed_values_error(
    column: str, fmt: str, side: str, count: int, *, two_forms: bool = False
) -> DataIntegrityError:
    """Build the error for a `datetime_format` that meets values it does not fit.

    Such a value read as NULL would match every other one, so a format with a
    typo would pass a whole column. Like `unconverted_values_error`, this one
    counts the values and quotes none.

    Args:
        column (str): The column the rule governs.
        fmt (str): The format the rule sets.
        side (str): The side that holds the values, `source` or `target`.
        count (int): How many values do not fit.
        two_forms (bool): Whether the other side holds the column as text too,
            and every value of it fits. One format then reads one side alone,
            and correcting it would move the stop to the other side.
    """
    counted = "1 value does" if count == 1 else f"{count} values do"
    opening = (
        f"Column '{column}' sets datetime_format='{fmt}', but {counted} not fit it in the "
        f"{side} dataset"
    )
    if two_forms:
        other = "target" if side == "source" else "source"
        return DataIntegrityError(
            f"{opening}, while every value of the {other} dataset fits it. If the two sides "
            "write the column in two forms, one format reads one of them alone. Keep the "
            f"format for the {other}, and read the {side} as a date where it is read: a csv "
            "file whose dates are ISO 8601, such as 2026-01-05, takes schema_overrides with "
            "Date or Datetime in its options. Or rewrite one side's form into the other's "
            "with regex_replace. If the values are placeholders, map them to null with "
            "null_values."
        )
    return DataIntegrityError(
        f"{opening}. Correct the format, or map such values to null with null_values."
    )


def duplicate_keys_error(keys: list[str], side: str, count: int) -> DataIntegrityError:
    """Build the error for primary keys that repeat within one dataset."""
    return DataIntegrityError(
        f"Primary keys {keys} are not unique in {side} dataset. "
        f"Found {count} duplicate rows. Clean your data before diffing."
    )


def unconverted_values_error(column: str, target: str, side: str, count: int) -> DataIntegrityError:
    """Build the error for a `cast_to` that meets values it cannot convert.

    Polars' own error quotes the values, which can be personal data or text
    written to mislead an agent, so this one counts them instead.
    """
    counted = "1 value does" if count == 1 else f"{count} values do"
    return DataIntegrityError(
        f"Column '{column}' sets cast_to='{target}', but {counted} not convert to it in "
        f"the {side} dataset. Map such values to null with null_values, or convert the "
        "column where it is read."
    )


def uncastable_error(column: str, target: str, dtype: pl.DataType) -> ConfigError:
    """Build the error for a `cast_to` that no value of the column's type can take."""
    return ConfigError(
        f"Column '{column}' sets cast_to='{target}', but holds {dtype}, which "
        f"cannot be cast to {target}. Convert it where it is read, such as in "
        "a database query."
    )


_ISO_EXAMPLES: Final = {"Date": "2026-01-05", "Datetime": "2026-01-05T10:30:00"}
"""The text a `cast_to` of each temporal type reads, as the key error shows it."""


def mixed_key_types_error(
    mixed: Sequence[tuple[str, pl.DataType, pl.DataType]],
) -> ConfigError:
    """Build the error for primary keys whose two sides hold types a join cannot pair.

    Args:
        mixed (Sequence[tuple[str, pl.DataType, pl.DataType]]): Each such key,
            with its source type and its target type after normalization.

    Returns:
        ConfigError: One error naming every key, for a local run and pushdown alike.
    """
    described = ", ".join(
        f"'{key}' ({source} in the source, {target} in the target)" for key, source, target in mixed
    )
    name = _cast_name(*mixed[0][1:])
    remedy = (
        "Convert the key where it is read, so both sides hold one type: cast_to names no "
        f"type that holds a {mixed[0][1]} and a {mixed[0][2]}."
        if name is None
        else f"Give each a rule with cast_to, such as cast_to: {name}, so both sides hold one type."
    )
    # Any key of a date or a timestamp against text gets the rest, whatever its place.
    for key, source, target in mixed:
        reads = _cast_name(source, target)
        text = isinstance(source, pl.String) or isinstance(target, pl.String)
        if reads in _ISO_EXAMPLES and text:
            opening = "That cast" if reads == name else f"For '{key}', a cast_to of {reads}"
            remedy += (
                f" {opening} reads text in ISO 8601 form alone, such as {_ISO_EXAMPLES[reads]}. For "
                "text in another form, set datetime_format in the rule too. Or, where a file's "
                "options read the key as dates and both sides write the date the same way, name "
                "it as String under schema_overrides there, so both sides hold text."
            )
            break
    return ConfigError(
        "Rows pair only on keys of one type, or of two integer or two float types, "
        f"and these primary keys hold two other types: {described}. {remedy}"
    )


def _cast_name(source: pl.DataType, target: pl.DataType) -> str | None:
    """Name the `cast_to` type that fits a key of two types: the type of the side that is no text.

    Text usually writes the other side's values, so the other side's type
    reads both. A type that `cast_to` does not name, such as a time of day,
    or reads from no text, such as a boolean, has none.
    """
    dtype = target if isinstance(source, pl.String) else source
    if dtype.is_integer():
        return "Int64"
    if dtype.is_float() or dtype.is_decimal():
        return "Float64"
    if isinstance(dtype, pl.Date):
        return "Date"
    return "Datetime" if isinstance(dtype, pl.Datetime) else None


def reject_unzoned_timezone(column: str, dtype: pl.DataType, zone: str) -> None:
    """Raise unless a column can take a `timezone` rule: a timestamp that carries its zone."""
    if not isinstance(dtype, pl.Datetime):
        raise ConfigError(
            f"Column '{column}' sets timezone='{zone}' but holds {dtype}, not a "
            "timestamp. Parse it with datetime_format first."
        )
    if dtype.time_zone is None:
        raise ConfigError(
            f"Column '{column}' sets timezone='{zone}' but its timestamps are "
            "timezone-naive. Veridelta will not assume an origin zone, because "
            "guessing wrong shifts every value silently. Store the column with a "
            "timezone, or parse it with a datetime_format carrying an offset such as "
            "'%z', or compare it without a timezone rule."
        )


def _carries_zone(dtype: object) -> bool:
    """Whether a type is a timestamp that carries its timezone."""
    return isinstance(dtype, pl.Datetime) and dtype.time_zone is not None


_MAP: Final[type[pl.DataType] | None] = getattr(pl, "Map", None)
"""The map type, which Polars has from 2.0. An older Polars has no such type."""


def entries_type(dtype: object) -> pl.List | None:
    """Return the list of key and value structs that holds a map type's values, or None.

    Polars 2 reads a map of a Parquet file or a table as `Map`, where an
    older Polars reads a list of structs with the fields `key` and `value`.
    A map casts to that list with every entry in its place, so a map is
    compared as the list on either Polars.

    Args:
        dtype (object): A type, as a schema holds it or as a nested type names a member.

    Returns:
        pl.List | None: The list type of the map's entries, or None for a type
            that is no map.
    """
    if _MAP is None or not isinstance(dtype, _MAP):
        return None
    held = cast("pl.Map", dtype)
    return pl.List(pl.Struct({"key": held.key, "value": held.value}))


def _guesses_zone(source: object, target: object) -> bool:
    """Whether converting between two types reads a date or a naive timestamp as UTC.

    A list, an array, or a struct converts its values one by one, so the pair
    is read at every depth, and a struct by the fields both sides name. Polars
    types a nested member as an instance or a bare class, and a schema holds
    instances. A map is read as the list of its entries.
    """
    source, target = entries_type(source) or source, entries_type(target) or target
    if isinstance(source, (pl.List, pl.Array)) and isinstance(target, (pl.List, pl.Array)):
        return _guesses_zone(source.inner, target.inner)
    if isinstance(source, pl.Struct) and isinstance(target, pl.Struct):
        fields = {field.name: field.dtype for field in target.fields}
        return any(
            field.name in fields and _guesses_zone(field.dtype, fields[field.name])
            for field in source.fields
        )
    if _carries_zone(source) == _carries_zone(target):
        return False
    return all(isinstance(dtype, (pl.Date, pl.Datetime)) for dtype in (source, target))


def reject_zone_guess(column: str, source: pl.DataType, target: pl.DataType) -> None:
    """Raise when one side's timestamps carry a timezone and the other side's carry none.

    Converting between the two would read the side with no zone, a date or a
    naive timestamp, as UTC, which `reject_unzoned_timezone` refuses to assume
    for a `timezone` rule. The same holds for the values of a list, an array,
    or a struct.

    Raises:
        ConfigError: If exactly one of the two types is a timestamp with a zone,
            and the other is a date or a timestamp, at any depth.
    """
    if not _guesses_zone(source, target):
        return
    # `cast_to` names no nested type, so it resolves only a column of plain timestamps.
    cast = (
        "or give the column a rule with cast_to, such as cast_to: Datetime, which reads a "
        "zoned timestamp in UTC, "
        if isinstance(source, (pl.Date, pl.Datetime))
        else ""
    )
    raise ConfigError(
        f"Column '{column}' holds {source} in the source and {target} in the target, and "
        "only one of them carries a timezone. Veridelta assumes no zone for the other "
        f"side, since a wrong guess shifts every value. Store both sides with a timezone, {cast}"
        "or set strict_types: true to report the column as type drift."
    )


def type_name(dtype: object) -> str:
    """Name a type without the categories of an Enum, which are values of the column.

    A warning goes to a log, which may show no value. A list, an array, or a
    struct is named with its members, each named the same way.
    """
    if isinstance(dtype, pl.Enum):
        return "Enum"
    if isinstance(dtype, pl.List):
        return f"List({type_name(dtype.inner)})"
    if isinstance(dtype, pl.Array):
        return f"Array({type_name(dtype.inner)}, shape={dtype.shape})"
    if isinstance(dtype, pl.Struct):
        fields = ", ".join(f"{field.name!r}: {type_name(field.dtype)}" for field in dtype.fields)
        return f"Struct({{{fields}}})"
    return str(dtype)


def quoted_list(names: Sequence[str]) -> str:
    """Join names as `'a'`, `'a' and 'b'`, or `'a', 'b', and 'c'`."""
    quoted = [repr(name) for name in names]
    if len(quoted) < 3:
        return " and ".join(quoted)
    return f"{', '.join(quoted[:-1])}, and {quoted[-1]}"


def rename_pairs(rules: Sequence[DiffRule]) -> dict[str, str]:
    """Map each renamed source column to its target spelling."""
    pairs: dict[str, str] = {}
    for rule in rules:
        # An `ignore` rule counts too: its pair tells the target side which column to drop.
        if rule.rename_to and len(rule.column_names) == 1:
            pairs.setdefault(rule.column_names[0], rule.rename_to)
    return pairs


def _rule_spellings(pairs: Mapping[str, str], column: str) -> tuple[str, ...]:
    """List the names a rule may use for a column, in order of precedence."""
    source = next((src for src, tgt in pairs.items() if tgt == column), column)
    if source == column:
        return (column,)
    # In a swap or chain, a rule naming `column` governs the source column renamed away from it.
    if pairs.get(column, column) != column:
        return (source,)
    return (column, source)


def named_rule(rules: Sequence[DiffRule], column: str) -> tuple[int, DiffRule] | None:
    """Resolve the rule that governs a column by naming it, with its place in the list."""
    for name in _rule_spellings(rename_pairs(rules), column):
        for index, rule in enumerate(rules):
            if name in rule.column_names:
                return index, rule
    return None


def _governing_rule(rules: Sequence[DiffRule], column: str) -> tuple[int, DiffRule] | None:
    """Resolve the single rule governing a column, with its place in the list.

    A rule that names the column comes before one whose pattern matches it.
    """
    named = named_rule(rules, column)
    if named is not None:
        return named
    for index, rule in enumerate(rules):
        if rule.pattern and re.match(rule.pattern, column):
            return index, rule
    return None


def match_rule(rules: Sequence[DiffRule], column: str) -> DiffRule | None:
    """Resolve the single rule governing a column, exact names before patterns."""
    governing = _governing_rule(rules, column)
    return None if governing is None else governing[1]


RuleNote = tuple[tuple[str | int, ...], str]
"""Where a rule, or a setting of one, sits in the configuration, and why a run skips it."""

_NAMING_FIELDS: Final = frozenset({"column_names", "pattern", "rename_to"})
"""The fields that say which column a rule is for, and set nothing on it."""


def shadowed_rules(rules: Sequence[DiffRule]) -> list[RuleNote]:
    """Describe each rule that names a column another rule governs.

    One rule governs each column, so the settings of the other are skipped. A
    rule that only renames sets nothing, and a pattern behind a rule that names
    the column is the documented order, so neither is described.
    """
    pairs = rename_pairs(rules)
    notes: list[RuleNote] = []
    for index, rule in enumerate(rules):
        if not rule.model_fields_set - _NAMING_FIELDS:
            continue
        for name in rule.column_names:
            governing = named_rule(rules, pairs.get(name, name))
            if governing is not None and governing[0] != index:
                notes.append(
                    (
                        ("rules", index),
                        f"rules[{index}] names '{name}', which rules[{governing[0]}] governs, "
                        "so its settings do nothing for that column. One rule governs each "
                        "column: merge the two.",
                    )
                )
    return notes


_CHANGES_TEXT: Final = "It changes text alone."
_LOOSENS_NUMBERS: Final = (
    "It loosens only a column whose source holds numbers, or one that cast_to turns into numbers."
)
_SCORES_TEXT: Final = (
    "It scores only a column whose source holds text, or one that cast_to turns into text."
)
_TOLERANCES: Final = frozenset({"absolute_tolerance", "relative_tolerance"})
"""The settings that loosen numbers, which a file's author sets on a column of amounts."""


def skipped_settings(
    diff: DiffConfig,
    columns: Iterable[tuple[str, pl.DataType, pl.DataType]],
    *,
    why_text: Callable[[str], str] | None = None,
    why_dates: Callable[[str], str] | None = None,
) -> list[RuleNote]:
    """Describe each setting that a rule writes for a column whose types skip it.

    Each column comes under the name both sides share once renamed, with the
    type the source stores and the type the target stores. Only a rule that
    names the column is read: a pattern, like a global default, is written for
    columns of several types. The note of `why_dates` is the exception, since
    it speaks of one column's dates and not of a setting that does nothing.

    A tolerance on a column that a file reader made text is the case its
    author least expects, since the file holds numbers there. So `why_text`,
    when the caller knows how each side was read, is asked why the column is
    text, and its answer ends the note.

    A `datetime_format` reads text alone, so beside a side that a file reader
    made dates it reads the other side only. So `why_dates`, when the caller
    knows how each side was read, is asked which side the reader's
    `try_parse_dates` read, and its answer makes a note of its own. A rule
    whose pattern matches the column gets that note too.
    """
    notes: list[RuleNote] = []
    for column, source, target in columns:
        governing = _governing_rule(diff.rules, column)
        if governing is None or governing[1].ignore:
            continue
        index, rule = governing
        named = named_rule(diff.rules, column) is not None
        text = isinstance(source, pl.String) or isinstance(target, pl.String)
        # As `_build_match_expr` does, a tolerance and a similarity limit read the
        # type the source holds after normalization.
        compared = normalized_dtype(fold_rule_defaults(rule, diff), source) or source
        loosened = compared.is_numeric()
        scored = isinstance(compared, pl.String)
        skipped = {
            "regex_replace": (bool(rule.regex_replace) and not text, _CHANGES_TEXT),
            "whitespace_mode": (
                rule.whitespace_mode not in (None, "none") and not text,
                _CHANGES_TEXT,
            ),
            "case_insensitive": (bool(rule.case_insensitive) and not text, _CHANGES_TEXT),
            "value_map": (
                bool(rule.value_map) and not isinstance(source, pl.String),
                "It translates text in the source alone.",
            ),
            "datetime_format": (
                bool(rule.datetime_format) and not text and rule.pad_zeros is None,
                "It parses text alone.",
            ),
            "absolute_tolerance": (
                bool(rule.absolute_tolerance) and not loosened,
                _LOOSENS_NUMBERS,
            ),
            "relative_tolerance": (
                bool(rule.relative_tolerance) and not loosened,
                _LOOSENS_NUMBERS,
            ),
            "max_levenshtein_distance": (
                rule.max_levenshtein_distance is not None and not scored,
                _SCORES_TEXT,
            ),
            "min_jaro_winkler_similarity": (
                rule.min_jaro_winkler_similarity is not None and not scored,
                _SCORES_TEXT,
            ),
        }
        found = [setting for setting, (is_skipped, _) in skipped.items() if is_skipped and named]
        explained = ""
        if why_text is not None and text and _TOLERANCES.intersection(found):
            explained = why_text(column)
        notes.extend(
            (
                ("rules", index, setting),
                f"rules[{index}] sets {setting} on '{column}', which holds "
                f"{type_name(source)} in the source and {type_name(target)} in the target, "
                "so the setting does nothing there. "
                f"{skipped[setting][1]}{explained if setting in _TOLERANCES else ''}",
            )
            for setting in found
        )
        read = why_dates(column) if why_dates is not None and rule.datetime_format and text else ""
        if read:
            reads = "source" if isinstance(source, pl.String) else "target"
            notes.append(
                (
                    ("rules", index, "datetime_format"),
                    f"rules[{index}] sets datetime_format on '{column}', which holds "
                    f"{type_name(source)} in the source and {type_name(target)} in the target, "
                    f"so the format reads the {reads} alone. {read}",
                )
            )
    return notes


def alignment_maps(
    rules: list[DiffRule], columns: Sequence[str], *, rename: bool
) -> tuple[dict[str, str], set[str]]:
    """Derive the `rename_to` map and `ignore` drop set for one frame's columns."""
    pairs = rename_pairs(rules)
    rename_map: dict[str, str] = {}
    to_drop: set[str] = set()
    for column in columns:
        aligned = pairs.get(column, column) if rename else column
        rule = match_rule(rules, aligned)
        if rule is not None and rule.ignore:
            to_drop.add(column)
        elif aligned != column:
            rename_map[column] = aligned
    return rename_map, to_drop


class ColumnScope(NamedTuple):
    """The columns a run leaves out, named as the run sees them once source columns are renamed."""

    ignored: list[str]
    """Columns an `ignore` rule drops, on either side, source order first."""
    source_only: list[str]
    """Columns only the source has, in source order."""
    target_only: list[str]
    """Columns only the target has, in target order."""


def column_scope(
    rules: list[DiffRule], source_columns: Sequence[str], target_columns: Sequence[str]
) -> ColumnScope:
    """Say which of two sides' columns a run does not compare, and why.

    The columns are read as `drop_and_rename` reads them: after
    `normalize_column_names`, and before any rule applies.
    """
    renames, source_dropped = alignment_maps(rules, source_columns, rename=True)
    _, target_dropped = alignment_maps(rules, target_columns, rename=False)
    pairs = rename_pairs(rules)
    ignored = [pairs.get(column, column) for column in source_columns if column in source_dropped]
    ignored += [
        column for column in target_columns if column in target_dropped and column not in ignored
    ]
    source = [
        renames.get(column, column) for column in source_columns if column not in source_dropped
    ]
    target = [column for column in target_columns if column not in target_dropped]
    in_source, in_target = set(source), set(target)
    return ColumnScope(
        ignored,
        [column for column in source if column not in in_target],
        [column for column in target if column not in in_source],
    )


def normalize_header_names(frame: pl.LazyFrame) -> pl.LazyFrame:
    """Strip and lowercase every column name, as `normalize_column_names` asks."""
    names = frame.collect_schema().names()
    normalized = [normalize_column_name(name) for name in names]
    collisions = sorted(name for name, count in Counter(normalized).items() if count > 1)
    if collisions:
        raise ConfigError(
            f"normalize_column_names maps more than one header onto {collisions}. "
            "Rename the duplicates at the source, or disable normalize_column_names."
        )
    return frame.rename(dict(zip(names, normalized, strict=True)))


def fold_rule_defaults(rule: DiffRule | None, diff: DiffConfig) -> EffectiveRule:
    """Layer one matched rule over the configuration's `default_*` settings."""
    effective: EffectiveRule = {
        "abs_tol": diff.default_absolute_tolerance,
        "rel_tol": diff.default_relative_tolerance,
        "treat_null": diff.default_treat_null_as_equal,
        "whitespace": diff.default_whitespace_mode,
        "null_values": diff.default_null_values,
        "null_values_explicit": False,
        "case_insensitive": False,
        "regex_replace": None,
        "value_map": None,
        "pad_zeros": None,
        "datetime_format": None,
        "timezone": None,
        "cast_to": None,
        "ignore": False,
        # No `default_*` counterpart: loosening every text column at once would
        # also forgive identifiers and codes that must match exactly.
        "max_levenshtein_distance": None,
        "min_jaro_winkler_similarity": None,
    }
    if rule is None:
        return effective

    if rule.absolute_tolerance is not None:
        effective["abs_tol"] = rule.absolute_tolerance
    if rule.relative_tolerance is not None:
        effective["rel_tol"] = rule.relative_tolerance
    if rule.treat_null_as_equal is not None:
        effective["treat_null"] = rule.treat_null_as_equal
    if rule.whitespace_mode is not None:
        effective["whitespace"] = rule.whitespace_mode
    if rule.null_values is not None:
        effective["null_values"] = rule.null_values
        effective["null_values_explicit"] = True
    if rule.case_insensitive is not None:
        effective["case_insensitive"] = rule.case_insensitive

    effective["regex_replace"] = rule.regex_replace
    effective["value_map"] = rule.value_map
    effective["pad_zeros"] = rule.pad_zeros
    effective["datetime_format"] = rule.datetime_format
    effective["timezone"] = rule.timezone
    effective["cast_to"] = rule.cast_to
    effective["ignore"] = rule.ignore
    effective["max_levenshtein_distance"] = rule.max_levenshtein_distance
    effective["min_jaro_winkler_similarity"] = rule.min_jaro_winkler_similarity
    return effective


def rules_applied(
    diff: DiffConfig,
    compared_columns: Sequence[str],
    forgiven_counts: Mapping[str, int] | None = None,
) -> tuple[ColumnRules, ...]:
    """Summarize the rules each compared column ran under, as both engines resolve them.

    A rule's values become counts here, so the result never carries a value
    map's entries, a regex's text, or a null sentinel. `forgiven_counts` holds
    what a local run counted under `count_forgiven_values`, by column.
    """
    counted = forgiven_counts or {}
    summaries: list[ColumnRules] = []
    for column in compared_columns:
        effective = fold_rule_defaults(match_rule(diff.rules, column), diff)
        summaries.append(
            ColumnRules(
                column=column,
                absolute_tolerance=effective["abs_tol"],
                relative_tolerance=effective["rel_tol"],
                null_matches_null=effective["treat_null"],
                whitespace_mode=effective["whitespace"],
                case_insensitive=effective["case_insensitive"],
                null_value_count=len(effective["null_values"]),
                regex_replacement_count=len(effective["regex_replace"] or {}),
                value_map_size=len(effective["value_map"] or {}),
                pad_zeros=effective["pad_zeros"],
                datetime_format=effective["datetime_format"],
                timezone=effective["timezone"],
                cast_to=effective["cast_to"],
                max_levenshtein_distance=effective["max_levenshtein_distance"],
                min_jaro_winkler_similarity=effective["min_jaro_winkler_similarity"],
                forgiven_count=counted.get(column),
            )
        )
    return tuple(summaries)


_VALUE_REWRITING_SETTINGS: Final = (
    "whitespace_mode",
    "case_insensitive",
    "null_value_count",
    "regex_replacement_count",
    "value_map_size",
    "pad_zeros",
    "datetime_format",
    "timezone",
    "cast_to",
)
"""The `ColumnRules` settings that rewrite a value before the comparison.

The rest, the tolerances, `treat_null_as_equal`, and the similarity limits,
change only how two values compare, so the values compared are the originals.
"""


def rewrites_values(rules: ColumnRules) -> bool:
    """Return whether any of a column's settings rewrites a value before the comparison."""
    return any(
        getattr(rules, name) != ColumnRules.model_fields[name].default
        for name in _VALUE_REWRITING_SETTINGS
    )


def has_rule(rules: ColumnRules) -> bool:
    """Return whether any setting differs from its default, so the column's match is changed."""
    return any(
        getattr(rules, name) != field.default
        for name, field in ColumnRules.model_fields.items()
        if name not in {"column", "forgiven_count"}
    )


CAST_TARGETS: Final[dict[CastTarget, pl.DataType]] = {
    "Int64": pl.Int64(),
    "Float64": pl.Float64(),
    "String": pl.String(),
    "Boolean": pl.Boolean(),
    "Date": pl.Date(),
    "Datetime": pl.Datetime(),
}
"""`cast_to` name to the dtype it resolves to."""


UNCASTABLE: Final[dict[type[pl.DataType], frozenset[CastTarget]]] = {
    pl.Binary: frozenset({"Int64", "Float64", "Boolean", "Date", "Datetime"}),
    pl.String: frozenset({"Boolean"}),
    pl.Categorical: frozenset({"Int64", "Float64", "Boolean", "Date", "Datetime"}),
    pl.Decimal: frozenset({"Date", "Datetime"}),
    pl.Date: frozenset({"Boolean"}),
    pl.Datetime: frozenset({"Boolean"}),
    pl.Time: frozenset({"Boolean", "Date", "Datetime"}),
    pl.Duration: frozenset({"String", "Boolean", "Date", "Datetime"}),
    pl.List: frozenset(CAST_TARGETS),
}
"""`cast_to` targets `cast_expr` refuses for each column type, whatever its values.

Polars refuses them only once a value reaches the cast, which in a run is
mid-comparison. Checking the type first turns that into a `ConfigError` before
any row is read, in a run and in `validate --schemas` alike. A test holds the
table to what `cast_expr` does. A categorical column refuses the numbers on
every Polars: before 2.0 the cast returned the dictionary codes, not the values.
"""


def cast_expr(
    expr: pl.Expr, dtype: pl.DataType, target: pl.DataType, *, strict: bool = True
) -> pl.Expr:
    """Cast `expr`, a column holding `dtype`, to `target`.

    Polars 2.0 no longer casts text into a date or a timestamp, so a `String`
    column reaches a `Date` or `Datetime` target through `str.to_date` or
    `str.to_datetime`, with the formats the cast took before 2.0: `2026-01-01`
    for a date, and `2026-01-01T10:30:00` with optional fractional seconds for
    a timestamp. A fixed format keeps a value such as `01/02/2026` from being
    read as a date, which inferring the format would do.

    A decimal reaches an integer toward zero, as a float does. Polars rounded
    a decimal half to even before 2.1 and truncates it since, so the fraction
    is dropped here first, and one configuration gives one verdict on every
    release. Every other pair goes through `cast`. With `strict` off, a value
    that does not convert becomes null instead of failing the run.
    """
    if isinstance(dtype, pl.String):
        if isinstance(target, pl.Date):
            return expr.str.to_date(format="%Y-%m-%d", strict=strict)
        if isinstance(target, pl.Datetime):
            return expr.str.to_datetime(
                format="%Y-%m-%dT%H:%M:%S%.f",
                time_unit=target.time_unit,
                time_zone=target.time_zone,
                strict=strict,
            )
    if dtype.is_decimal() and target.is_integer():
        expr = pl.when(expr < 0).then(expr.ceil()).otherwise(expr.floor())
    return expr.cast(target, strict=strict)


_OFFSET_DIRECTIVE: Final = re.compile(r"%%|%[:#]*z")
"""A literal `%%`, or a `%z` offset directive in any of its chrono spellings."""


def normalized_dtype(effective: EffectiveRule, dtype: pl.DataType | None) -> pl.DataType | None:
    """Predict a column's dtype after stages 1 through 7, from its stored dtype."""
    if effective["cast_to"] is not None:
        return CAST_TARGETS[effective["cast_to"]]
    return cast_source_dtype(effective, dtype)


def cast_source_dtype(effective: EffectiveRule, dtype: pl.DataType | None) -> pl.DataType | None:
    """Predict the dtype `cast_to` reads: a column's dtype after stages 1 through 6."""
    dtype = parsed_dtype(effective, dtype)
    if effective["timezone"] and isinstance(dtype, pl.Datetime):
        dtype = pl.Datetime(dtype.time_unit, effective["timezone"])
    return dtype


def parsed_dtype(effective: EffectiveRule, dtype: pl.DataType | None) -> pl.DataType | None:
    """Predict a column's dtype after stages 1 through 6a, before timezone and cast."""
    if effective["pad_zeros"] is not None:
        dtype = pl.String()
    fmt = effective["datetime_format"]
    if fmt and isinstance(dtype, pl.String):
        # A `%z` outside a `%%` escape reads a UTC offset, so the result is aware.
        aware = any(token != "%%" for token in _OFFSET_DIRECTIVE.findall(fmt))
        dtype = pl.Datetime("us", "UTC" if aware else None)
    return dtype


_FRACTION_SPELLINGS: Final[dict[str, str]] = {"%%": "%%", ".%f": "%.f", "%f": "%6f"}
"""Polars spellings of Python's fraction directive, plus the escape that hides one."""


_FRACTION_DIRECTIVE: Final = re.compile(r"%%|\.%f|%f")
"""A literal `%%`, which may precede an `f`, or `%f` with or without its dot."""


def polars_datetime_format(fmt: str) -> str:
    """Spell a Python `strptime` format the way Polars reads it."""
    # Polars' `%f` counts nanoseconds, so a Python fraction such as `.5` would read as 5 ns.
    return _FRACTION_DIRECTIVE.sub(lambda match: _FRACTION_SPELLINGS[match[0]], fmt)


def is_real_number(value: object) -> TypeGuard[int | float]:
    """Return whether a value is an `int` or `float`, and not a `bool`."""
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def drop_and_rename(
    rules: list[DiffRule], source: pl.LazyFrame, target: pl.LazyFrame
) -> tuple[pl.LazyFrame, pl.LazyFrame]:
    """Drop each side's ignored columns, and give the source's renamed ones their target names."""
    src_cols = source.collect_schema().names()
    tgt_cols = target.collect_schema().names()

    src_rename, src_drop = alignment_maps(rules, src_cols, rename=True)
    kept = [name for name in src_cols if name not in src_drop]
    named = [src_rename.get(name, name) for name in kept]
    for old, new in src_rename.items():
        if named.count(new) > 1:
            raise ConfigError(
                f"A rule renames the source column '{old}' to '{new}', and the source would "
                f"then hold two columns named '{new}'. Give rename_to a name that no other "
                "source column has or takes, or leave the other column out where the source "
                "is read."
            )
    # The target already carries the post-rename spellings, which the
    # resolver matches under either name.
    _, tgt_drop = alignment_maps(rules, tgt_cols, rename=False)

    return source.drop(list(src_drop)).rename(src_rename), target.drop(list(tgt_drop))


def missing_keys(
    primary_keys: Sequence[str], sides: Mapping[str, str] | None, side: str, columns: list[str]
) -> str | None:
    """Say which primary keys a side lacks, and what it holds instead.

    Args:
        primary_keys (Sequence[str]): The configuration's primary keys.
        sides (Mapping[str, str] | None): How each side was read, when known.
        side (str): `source` or `target`.
        columns (list[str]): The side's columns after alignment.

    Returns:
        str | None: The message, or `None` when every key is present.
    """
    present = set(columns)
    missing = [key for key in primary_keys if key not in present]
    if not missing:
        return None
    where = f"the {side}"
    if sides is not None:
        where += f", {sides[side]}"
    keys = quoted_list(missing)
    noun, verb = ("key", "is") if len(missing) == 1 else ("keys", "are")
    if not columns:
        return f"The primary {noun} {keys} {verb} not among the columns of {where}. No column was read."
    shown = ", ".join(repr(column)[:60] for column in columns[:10])
    if len(columns) > 10:
        shown += f", and {len(columns) - 10} more"
    near = _near_pairs(missing, columns)
    hint = ""
    if near:
        listed = ", ".join(f"{key!r} with {column!r}" for key, column in near)
        hint = (
            f" These would pair if case and spacing were ignored: {listed}. Set "
            "normalize_column_names: true in a configuration file, or write the key as "
            "the column is named."
        )
    return (
        f"The primary {noun} {keys} {verb} not among the columns of {where}. "
        f"The columns read are: {shown}.{hint}"
    )


def _near_pairs(only_source: Sequence[str], only_target: Sequence[str]) -> list[tuple[str, str]]:
    """Pair each source-only column with a target-only one that differs only in case or spacing."""
    folded: dict[str, str] = {}
    for name in only_target:
        folded.setdefault(normalize_column_name(name), name)
    return [
        (name, folded[normalize_column_name(name)])
        for name in only_source
        if normalize_column_name(name) in folded
    ]


def _pairing_hint(only_source: Sequence[str], only_target: Sequence[str], *, in_place: bool) -> str:
    """Say how to pair one-sided columns that may hold the same data under two names.

    Columns that differ only in case or spacing are named pair by pair. A pair
    compared where it is stored keeps its stored names, so there the way is a
    `rename_to` rule, never `normalize_column_names`. With no such pair, a
    column on each side still earns a word about `rename_to`.
    """
    if not (only_source and only_target):
        return ""
    pairs = _near_pairs(only_source, only_target)
    if not pairs:
        return (
            " If a source column holds a target column's data under another name, give it "
            "a rule with rename_to."
        )
    listed = ", ".join(f"{source!r} with {target!r}" for source, target in pairs)
    if in_place:
        way = (
            "Pushdown reads names as they are stored, so give each of these source columns "
            "a rule with rename_to."
        )
    else:
        way = (
            "Set normalize_column_names: true to compare them, or give each of these "
            "source columns a rule with rename_to."
        )
    return f" These would pair if case and spacing were ignored: {listed}. {way}"


def _ways_to_proceed(only_source: Sequence[str], only_target: Sequence[str]) -> str:
    """Name the settings under which a run with these one-sided columns starts."""
    modes = ["intersection"]
    if not only_source:
        modes.append("allow_additions")
    if not only_target:
        modes.append("allow_removals")
    return (
        " To leave a column out, give it a rule with ignore: true. To compare only the "
        f"columns both sides have, set schema_mode to {' or '.join(modes)} in the "
        "configuration, or pass --schema-mode with two files. Either way the report "
        "names each column left out."
    )


def one_sided_columns(only_source: Sequence[str], only_target: Sequence[str]) -> str:
    """Name the columns each side alone has, as `only the source has 'a'; only the target has 'b'`."""
    parts: list[str] = []
    if only_source:
        parts.append(f"only the source has {quoted_list(only_source)}")
    if only_target:
        parts.append(f"only the target has {quoted_list(only_target)}")
    return "; ".join(parts)


def check_schema(
    config: DiffConfig,
    source: pl.LazyFrame,
    target: pl.LazyFrame,
    sides: Mapping[str, str] | None,
    *,
    in_place: bool = False,
) -> None:
    """Enforce the primary keys and the configured `SchemaMode` on two aligned sides.

    A refusal names the columns on each side, the ones that would pair if case
    and spacing were ignored, and the settings under which the run starts.
    `in_place` says the pair is compared where it is stored, which
    `normalize_column_names` cannot rename.
    """
    source_names = source.collect_schema().names()
    target_names = target.collect_schema().names()
    source_cols, target_cols = set(source_names), set(target_names)

    for side, names in (("source", source_names), ("target", target_names)):
        message = missing_keys(config.primary_keys, sides, side, names)
        if message is not None:
            raise ConfigError(message)

    # Sorted, since a set prints in an order that changes from run to run.
    only_source = sorted(source_cols - target_cols)
    only_target = sorted(target_cols - source_cols)
    mode = config.schema_mode
    if mode == "exact" and (only_source or only_target):
        message = f"EXACT schema match failed: {one_sided_columns(only_source, only_target)}."
    elif mode == "allow_additions" and only_source:
        message = f"Target is missing required source columns: {quoted_list(only_source)}."
    elif mode == "allow_removals" and only_target:
        message = f"Target contains unauthorized additional columns: {quoted_list(only_target)}."
    else:
        return
    message += _pairing_hint(only_source, only_target, in_place=in_place)
    message += _ways_to_proceed(only_source, only_target)
    if sides is not None:
        message += f" The source is {sides['source']}, and the target is {sides['target']}."
    raise ConfigError(message)


def refuse_nothing_compared(
    compared: Sequence[object],
    scope: ColumnScope,
    sides: Mapping[str, str] | None,
    *,
    in_place: bool = False,
) -> None:
    """Refuse a run that leaves a one-sided column out and compares nothing besides the keys.

    Two tables that hold their keys alone still compare, and so does a pair
    whose other columns each have an `ignore` rule: neither leaves a column out
    that the configuration does not name.

    Raises:
        ConfigError: If no column is compared and at least one is on one side only.
    """
    if compared or not (scope.source_only or scope.target_only):
        return
    message = (
        "No column would be compared: besides the primary keys, no column is left to "
        f"compare, since {one_sided_columns(scope.source_only, scope.target_only)}."
    )
    message += _pairing_hint(scope.source_only, scope.target_only, in_place=in_place)
    message += (
        " To compare the primary keys alone, give each of these columns a rule with ignore: true."
    )
    if sides is not None:
        message += f" The source is {sides['source']}, and the target is {sides['target']}."
    raise ConfigError(message)


def validate_probe_schemas(config: DiffConfig, source: pl.LazyFrame, target: pl.LazyFrame) -> None:
    """Align two column probes and enforce `schema_mode`, as `DiffEngine.validate_schemas` does.

    The probes come from a pair compared where it is stored, so a refusal
    names `rename_to` for columns that differ only in case or spacing.
    """
    if config.normalize_column_names:
        source = normalize_header_names(source)
        target = normalize_header_names(target)
    source, target = drop_and_rename(config.rules, source, target)
    check_schema(config, source, target, None, in_place=True)
