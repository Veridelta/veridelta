# Copyright 2026 The Veridelta Contributors
# SPDX-License-Identifier: Apache-2.0

"""Resolve the rule that governs each column, and predict its type after its rules.

The engine, pushdown, `suggest`, and the config checks all read these helpers, so
this module sits below the other private modules and imports none of them.
"""

import re
from collections import Counter
from collections.abc import Mapping, Sequence
from typing import Final, NamedTuple, TypedDict, TypeGuard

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
    return ConfigError(
        "Rows pair only on keys of one type, or of two integer or two float types, "
        f"and these primary keys hold two other types: {described}. Give each "
        "a rule with cast_to, such as cast_to: Int64, so both sides hold one type."
    )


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


def match_rule(rules: Sequence[DiffRule], column: str) -> DiffRule | None:
    """Resolve the single rule governing a column, exact names before patterns."""
    for name in _rule_spellings(rename_pairs(rules), column):
        for rule in rules:
            if name in rule.column_names:
                return rule
    for rule in rules:
        if rule.pattern and re.match(rule.pattern, column):
            return rule
    return None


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
    expr: pl.Expr, dtype: pl.DataType | None, target: pl.DataType, *, strict: bool = True
) -> pl.Expr:
    """Cast `expr`, a column holding `dtype`, to `target`.

    Polars 2.0 no longer casts text into a date or a timestamp, so a `String`
    column reaches a `Date` or `Datetime` target through `str.to_date` or
    `str.to_datetime`, with the formats the cast took before 2.0: `2026-01-01`
    for a date, and `2026-01-01T10:30:00` with optional fractional seconds for
    a timestamp. A fixed format keeps a value such as `01/02/2026` from being
    read as a date, which inferring the format would do. Every other pair goes
    through `cast`. With `strict` off, a value that does not convert becomes
    null instead of failing the run.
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
    return expr.cast(target, strict=strict)


_OFFSET_DIRECTIVE: Final = re.compile(r"%%|%[:#]*z")
"""A literal `%%`, or a `%z` offset directive in any of its chrono spellings."""


def normalized_dtype(effective: EffectiveRule, dtype: pl.DataType | None) -> pl.DataType | None:
    """Predict a column's dtype after stages 1 through 7, from its stored dtype."""
    if effective["cast_to"] is not None:
        return CAST_TARGETS[effective["cast_to"]]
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
    return (
        f"The primary {noun} {keys} {verb} not among the columns of {where}. "
        f"The columns read are: {shown}."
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
        "No column would be compared: besides the primary keys, the two sides share no "
        f"column, since {one_sided_columns(scope.source_only, scope.target_only)}."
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
