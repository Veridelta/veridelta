# Copyright 2026 The Veridelta Contributors
# SPDX-License-Identifier: Apache-2.0

"""Plan a comparison that runs as SQL inside the warehouse that holds both sides.

It resolves each column's rule against the probed schemas, refuses what SQL
cannot compare as a local run does, and leaves every statement to the compiler
in `veridelta.connectors.sql`.
"""

import logging
from collections.abc import Iterator, Mapping, Sequence
from typing import Final, NamedTuple, cast

import polars as pl

from veridelta._matching import pairable
from veridelta._resolution import (
    UNCASTABLE,
    ColumnScope,
    EffectiveRule,
    RuleNote,
    cast_source_dtype,
    column_scope,
    duplicate_keys_error,
    fold_rule_defaults,
    match_rule,
    mixed_key_types_error,
    normalized_dtype,
    parsed_dtype,
    refuse_nothing_compared,
    reject_unzoned_timezone,
    reject_zone_guess,
    rename_pairs,
    rules_applied,
    shadowed_rules,
    skipped_settings,
    uncastable_error,
    unconverted_values_error,
    unparsed_values_error,
    unusable_sentinel_error,
    validate_probe_schemas,
)
from veridelta._results import (
    accept_pushdown_baseline,
    build_summary,
    check_baseline_keys,
    export_artifacts,
)
from veridelta.connectors import database as database_connectors
from veridelta.connectors.base import PushdownQueryType, PushdownSession
from veridelta.connectors.sql import (
    SampleQuery,
    SQLPushdownCompiler,
    UnparsedQuery,
    compares_as_bigint,
    rounded_side,
)
from veridelta.exceptions import ConfigError, ConnectorError, DataIntegrityError
from veridelta.models import (
    SQL_IDENTIFIER_SEGMENT,
    AcceptedChange,
    Baseline,
    CastTarget,
    DiffConfig,
    DiffResult,
    DiffRule,
    normalize_column_name,
)
from veridelta.sentinels import usable_sentinels

logger = logging.getLogger("veridelta.engine")


_NUMBER_CASTS: Final[frozenset[CastTarget]] = frozenset({"Int64", "Float64", "String", "Boolean"})
_TEXT_CASTS: Final[frozenset[CastTarget]] = frozenset(
    {"Int64", "Float64", "String", "Date", "Datetime"}
)
_TEMPORAL_CASTS: Final[frozenset[CastTarget]] = frozenset({"String", "Date", "Datetime"})


def _sql_casts(dtype: pl.DataType) -> frozenset[CastTarget]:
    """Return the `cast_to` targets a database reaches as Polars does from one column type.

    Any other pair is refused. Polars reads a date as its day number and a
    timestamp as its count of microseconds, where a database refuses the cast
    or counts another unit. Polars writes a time of day without its fraction,
    and binary data as the text its bytes spell, where a database writes
    hexadecimal.
    """
    if dtype.is_numeric() or isinstance(dtype, pl.Boolean):
        return _NUMBER_CASTS
    if isinstance(dtype, pl.String):
        return _TEXT_CASTS
    if isinstance(dtype, pl.Date | pl.Datetime):
        return _TEMPORAL_CASTS
    return frozenset()


def _text_as_polars(dtype: pl.DataType) -> bool:
    """Whether a database writes the type as the text Polars writes, so it meets any other text."""
    return (
        dtype.is_integer()
        or dtype.is_decimal()
        or isinstance(dtype, pl.Boolean | pl.String | pl.Date)
    )


def _text_of_its_own(dtype: pl.DataType) -> bool:
    """Whether a database writes the type as other text than Polars, yet one text per value.

    Polars writes the float one as `1.0` and Postgres as `1`. Polars writes a
    timestamp with every fraction digit of its unit and a database with only
    those that are not zero. Each is still one text per value, so two sides of
    one such type reach the local verdict, and a side of another type does not.
    """
    return dtype.is_float() or isinstance(dtype, pl.Datetime)


def _refuse_other_text(setting: str, held: Sequence[tuple[str, pl.DataType]]) -> None:
    """Refuse a setting that writes a column as text a database writes another way than Polars.

    Raises:
        ConfigError: If a side holds a type no database writes as Polars
            does, unless both sides hold that one type and each value has one text.
    """
    for name, dtype in held:
        if _text_as_polars(dtype):
            continue
        if _text_of_its_own(dtype) and all(other == dtype for _, other in held):
            continue
        others = [str(other) for _, other in held if other != dtype]
        beside = f" beside {others[0]}" if others else ""
        raise ConfigError(
            f"Column '{name}' sets {setting}, which writes {dtype}{beside} as text, and a "
            "database writes it another way than a local run does. Pushdown compares such "
            "text only where both sides hold one type and each value has one text, as two "
            "columns of floats or of timestamps do. Convert the column in a view, or compare "
            "locally (pushdown: false)."
        )


def _enforce_cast_preconditions(
    effective: EffectiveRule, sides: tuple[tuple[str, pl.Schema], ...]
) -> None:
    """Fail a `cast_to` or a `pad_zeros` that a database would apply another way than Polars.

    Raises:
        ConfigError: If the column's type cannot be cast to the target, with
            the error a local run raises, or if a database converts the type
            by other rules than Polars.
    """
    if effective["pad_zeros"] is not None:
        _refuse_other_text("pad_zeros", [(name, schema[name]) for name, schema in sides])
    target = effective["cast_to"]
    if target is None:
        return
    # A stored type always leaves a type behind; only a column no probe saw leaves None.
    held = [
        (name, cast("pl.DataType", cast_source_dtype(effective, schema[name])))
        for name, schema in sides
    ]
    for name, dtype in held:
        if target in UNCASTABLE.get(type(dtype), frozenset()):
            raise uncastable_error(name, target, dtype)
        if target not in _sql_casts(dtype):
            raise ConfigError(
                f"Column '{name}' sets cast_to='{target}' on {dtype}, which pushdown cannot "
                "convert as a local run does: a database converts it by its own rules, or "
                "not at all. Convert the column in a view, or compare locally "
                "(pushdown: false)."
            )
    if target == "String":
        _refuse_other_text("cast_to='String'", held)


def _enforce_pushdown_preconditions(
    effective: EffectiveRule, sides: tuple[tuple[str, pl.Schema], ...]
) -> None:
    """Fail a pushdown rule that the probed column types can never satisfy."""
    if effective["null_values_explicit"] and effective["null_values"]:
        held = [(name, dtype) for name, schema in sides if (dtype := schema.get(name)) is not None]
        # A list that fits one side alone stands, as on text compared with stored dates.
        if held and not any(usable_sentinels(effective["null_values"], dtype) for _, dtype in held):
            raise unusable_sentinel_error(*held[0], effective["null_values"])
    if effective["timezone"]:
        for name, schema in sides:
            # The zone rule reads the column after padding and parsing, as locally.
            dtype = parsed_dtype(effective, schema.get(name))
            # Stage 6b emits no SQL: a zone label cannot change a verdict. Its precondition
            # still holds, so pushdown never compares columns a local run refuses.
            if dtype is not None:
                reject_unzoned_timezone(name, dtype, effective["timezone"])
    _enforce_cast_preconditions(effective, sides)


def pushdown_rule(
    stored: str,
    aligned: str,
    rule: DiffRule | None,
    effective: EffectiveRule,
    *,
    absolute_tolerance: float | None = None,
    relative_tolerance: float | None = None,
    treat_null_as_equal: bool | None = None,
    max_levenshtein_distance: int | None = None,
) -> DiffRule:
    """Re-materialize a folded rule as the fully specified `DiffRule` the compiler reads."""
    return DiffRule(
        column_names=[stored],
        rename_to=None if aligned == stored else aligned,
        absolute_tolerance=absolute_tolerance,
        relative_tolerance=relative_tolerance,
        treat_null_as_equal=treat_null_as_equal,
        whitespace_mode=effective["whitespace"],
        null_values=effective["null_values"],
        # No `default_*` counterpart exists, so the compiler sees it as written.
        case_insensitive=rule.case_insensitive if rule is not None else None,
        regex_replace=effective["regex_replace"],
        value_map=effective["value_map"],
        pad_zeros=effective["pad_zeros"],
        datetime_format=effective["datetime_format"],
        timezone=effective["timezone"],
        cast_to=effective["cast_to"],
        # No Jaro-Winkler counterpart: the resolver refuses that limit, since
        # no warehouse can reproduce it.
        max_levenshtein_distance=max_levenshtein_distance,
    )


def resolve_pushdown_keys(
    diff: DiffConfig, source_schema: pl.Schema, target_schema: pl.Schema
) -> list[DiffRule]:
    """Expand configuration into the normalization each primary key receives.

    Raises:
        ConfigError: If a key's rule cannot hold its probed type, or if a key's
            two sides hold types a local run's join cannot pair. A database
            would convert one side and pair them, so text `"007"` would meet
            the integer `7` where a local run refuses the key.
    """
    source_names = set(source_schema.names())
    pairs = rename_pairs(diff.rules)

    resolved: list[DiffRule] = []
    mixed: list[tuple[str, pl.DataType, pl.DataType]] = []
    for key in diff.primary_keys:
        # Schema validation has already proven the key survives alignment, so
        # either a present column is renamed onto it or it is stored as is.
        stored = next(
            (src for src, tgt in pairs.items() if tgt == key and src in source_names), key
        )
        rule = match_rule(diff.rules, key)
        effective = fold_rule_defaults(rule, diff)
        _enforce_pushdown_preconditions(effective, ((stored, source_schema), (key, target_schema)))
        source = normalized_dtype(effective, source_schema[stored])
        target = normalized_dtype(effective, target_schema[key])
        if source is not None and target is not None and not pairable(source, target):
            mixed.append((key, source, target))
        resolved.append(pushdown_rule(stored, key, rule, effective))
    if mixed:
        raise mixed_key_types_error(mixed)
    return resolved


def pushdown_columns(
    diff: DiffConfig, source_schema: pl.Schema, target_schema: pl.Schema
) -> Iterator[tuple[str, str, DiffRule | None, EffectiveRule]]:
    """Walk the probed source columns a warehouse statement compares."""
    target_lookup = set(target_schema.names())
    keys = set(diff.primary_keys)
    pairs = rename_pairs(diff.rules)
    for column in source_schema.names():
        aligned = pairs.get(column, column)
        if aligned in keys or aligned not in target_lookup:
            continue
        rule = match_rule(diff.rules, aligned)
        if rule is not None and rule.ignore:
            continue
        effective = fold_rule_defaults(rule, diff)
        _enforce_pushdown_preconditions(
            effective, ((column, source_schema), (aligned, target_schema))
        )
        yield column, aligned, rule, effective


def resolve_pushdown_rules(
    diff: DiffConfig, source_schema: pl.Schema, target_schema: pl.Schema
) -> list[DiffRule]:
    """Expand configuration into one fully specified rule per compared column."""
    resolved: list[DiffRule] = []
    for column, aligned, rule, effective in pushdown_columns(diff, source_schema, target_schema):
        # As in `_build_match_expr`, a tolerance loosens only a column compared as
        # a number, and a similarity limit only one compared as text. An unknown
        # type keeps both, unless `datetime_format` would parse the text.
        normalized = normalized_dtype(effective, source_schema.get(column))
        numeric = normalized is None or normalized.is_numeric()
        if normalized is None:
            text = not effective["datetime_format"]
        else:
            text = isinstance(normalized, pl.String)
        if text and effective["min_jaro_winkler_similarity"] is not None:
            raise ConfigError(
                f"Column '{aligned}' sets min_jaro_winkler_similarity, which warehouse "
                "pushdown cannot evaluate the way a local run does: Snowflake's "
                "JAROWINKLER_SIMILARITY ignores case and returns a whole number from 0 to "
                "100, and Databricks has no Jaro-Winkler function. Use "
                "max_levenshtein_distance, which compiles to SQL, or compare file or "
                "lakehouse copies of these tables locally."
            )

        resolved.append(
            pushdown_rule(
                column,
                aligned,
                rule,
                effective,
                absolute_tolerance=effective["abs_tol"] if numeric else 0.0,
                relative_tolerance=effective["rel_tol"] if numeric else 0.0,
                treat_null_as_equal=effective["treat_null"],
                max_levenshtein_distance=effective["max_levenshtein_distance"] if text else None,
            )
        )
    return resolved


def _compared_dtypes(
    diff: DiffConfig, rule: DiffRule, source_schema: pl.Schema, target_schema: pl.Schema
) -> tuple[pl.DataType | None, pl.DataType | None]:
    """Predict the dtypes a local run would compare one pushdown column as."""
    effective = fold_rule_defaults(rule, diff)
    stored = rule.column_names[0]
    return (
        normalized_dtype(effective, source_schema.get(stored)),
        normalized_dtype(effective, target_schema.get(rule.rename_to or stored)),
    )


def wide_integer_columns(
    diff: DiffConfig, rules: Sequence[DiffRule], source_schema: pl.Schema, target_schema: pl.Schema
) -> frozenset[str]:
    """Name the tolerance columns a warehouse must subtract in a wider integer type."""
    return frozenset(
        rule.rename_to or rule.column_names[0]
        for rule in rules
        if (rule.absolute_tolerance or rule.relative_tolerance)
        and all(
            dtype is not None and dtype.is_integer()
            for dtype in _compared_dtypes(diff, rule, source_schema, target_schema)
        )
    )


def type_drift_columns(
    diff: DiffConfig, rules: Sequence[DiffRule], source_schema: pl.Schema, target_schema: pl.Schema
) -> frozenset[str]:
    """Name the columns `strict_types` fails because their two sides differ in type."""
    if not diff.strict_types:
        return frozenset()
    drift: set[str] = set()
    for rule in rules:
        source, target = _compared_dtypes(diff, rule, source_schema, target_schema)
        if source is not None and target is not None and source != target:
            drift.add(rule.rename_to or rule.column_names[0])
    return frozenset(drift)


def _same_inside(source: object, target: object) -> bool:
    """Whether two types hold one plain type at every depth, as a list and an array of it do."""
    sequences = (pl.List, pl.Array)
    if isinstance(source, sequences) and isinstance(target, sequences):
        return _same_inside(source.inner, target.inner)
    return source == target


def _comparable_in_sql(source: pl.DataType, target: pl.DataType) -> bool:
    """Whether a database compares the pair as a local run does: one type, or two numbers.

    A list, an array, a struct, or a map is one type only where the values
    inside are, numbers included: a local run compares each value inside by
    the rule its type follows, and a database converts the whole value.
    """
    if source.is_nested() or target.is_nested():
        return _same_inside(source, target)
    if source.is_numeric() and target.is_numeric():
        return True
    return source.base_type() == target.base_type()


def _rounds(source: pl.DataType, target: pl.DataType) -> bool:
    """Whether a database rounds one side, a decimal or an integer no BIGINT holds, to a float."""
    side = rounded_side(source, target)
    return side is not None and not compares_as_bigint(source if side == "source" else target)


def refuse_mixed_pushdown_types(
    diff: DiffConfig, rules: Sequence[DiffRule], source_schema: pl.Schema, target_schema: pl.Schema
) -> None:
    """Refuse a compared column whose two sides hold types a database would convert itself.

    A local run converts the target to the source type and counts a value only
    when it converts back to itself. A database converts one side by its own
    rules, so text against a number, a date against a timestamp, or text
    against a timestamp can reach different verdicts. Two numeric types
    compare by value in both. A database rounds an integer or a decimal to
    compare it with a float, where a local run compares the two exactly, so
    the compiler writes that comparison for an integer `BIGINT` holds, and a
    decimal or a wider integer needs a tolerance or a cast. A list, an array,
    a struct, or a map is refused where a value inside holds two types, numbers
    included, since the compiler writes no comparison of the values inside.
    `strict_types` fails a pair of types in both.

    Raises:
        ConfigError: If a compared column holds two such types, or holds a
            timestamp with a timezone on one side only, as a local run refuses.
    """
    if diff.strict_types:
        return
    mixed: list[str] = []
    rounded: list[str] = []
    nested = False
    for rule in rules:
        source, target = _compared_dtypes(diff, rule, source_schema, target_schema)
        if source is None or target is None or source == target:
            continue
        name = rule.rename_to or rule.column_names[0]
        reject_zone_guess(name, source, target)
        described = f"'{name}' ({source} in the source, {target} in the target)"
        if not _comparable_in_sql(source, target):
            mixed.append(described)
            nested = nested or source.is_nested() or target.is_nested()
        elif not (rule.absolute_tolerance or rule.relative_tolerance) and _rounds(source, target):
            rounded.append(described)
    if mixed:
        # No cast names a nested type, so such a column has one way less.
        inside = (
            " A list, an array, a struct, or a map takes no cast_to, and counts as two types where "
            "a value inside does, numbers included: compare such a column locally "
            "(pushdown: false)."
            if nested
            else ""
        )
        raise ConfigError(
            f"Pushdown compares two types only when both are numeric, and these columns "
            f"hold two other types: {', '.join(mixed)}. A database would convert one side "
            "by its own rules, where a local run converts the target to the source type "
            "and counts only a value that converts back to itself. Give each a rule with "
            f"cast_to, or set strict_types: true.{inside}"
        )
    if rounded:
        raise ConfigError(
            "Pushdown cannot compare a decimal, or an integer past the 64-bit signed range, "
            f"with a float exactly, and these columns hold such a pair: {', '.join(rounded)}. "
            "A database rounds the decimal or integer to a float first, so a value the "
            "float cannot hold would match, where a local run reports it. Give each a "
            "rule with a tolerance or with cast_to, or set strict_types: true, or compare "
            "locally (pushdown: false)."
        )


def by_position(frame: pl.DataFrame, names: Sequence[str], label: str) -> pl.DataFrame:
    """Name a result's columns by their place in the statement, not by what the driver returns.

    A database may hand back a column name in another case than the statement
    wrote it, as Redshift folds names to lowercase and can fold them to
    uppercase, so a result is read by position after its width is checked.
    """
    if frame.width != len(names):
        unit = "column" if frame.width == 1 else "columns"
        raise ConnectorError(
            f"{label} returned {frame.width} {unit} where the statement selects {len(names)}."
        )
    return pl.DataFrame(dict(zip(names, frame.get_columns(), strict=True)))


def _column_mismatches_from_frame(frame: pl.DataFrame, columns: Sequence[str]) -> dict[str, int]:
    """Reduce the single-row mismatch tally to positive counts, one per compared column."""
    if frame.height != 1:
        raise ConnectorError("Column mismatch query did not return exactly one row.")

    counts: dict[str, int] = {}
    for column, value in (
        by_position(frame, columns, "The column mismatch query").row(0, named=True).items()
    ):
        # SUM over an empty join returns NULL rather than zero.
        if value is None:
            continue
        try:
            count = int(value)
        except (TypeError, ValueError) as exc:
            raise ConnectorError(f"Column mismatch count for '{column}' was not numeric.") from exc
        if count > 0:
            counts[column] = count
    return counts


def _pushdown_scalar(
    connector: PushdownSession,
    statement: str,
    query_type: PushdownQueryType,
    label: str,
) -> int:
    """Collect the single integer an aggregate pushdown statement returns."""
    frame = connector.execute_pushdown(statement, query_type=query_type).collect()
    if frame.height != 1 or frame.width != 1:
        raise ConnectorError(f"{label} did not return a single value.")
    try:
        # Drivers may surface COUNT(*) or SUM as an integer, float, or decimal scalar.
        return int(frame.item())
    except (TypeError, ValueError) as exc:
        raise ConnectorError(f"{label} returned a non-numeric value.") from exc


def unparsed_statements(
    compiler: SQLPushdownCompiler,
    diff: DiffConfig,
    key_rules: Sequence[DiffRule],
    rules: Sequence[DiffRule],
    tables: tuple[str, str],
    schemas: tuple[pl.Schema, pl.Schema],
) -> tuple[UnparsedQuery | None, UnparsedQuery | None]:
    """Compile the count of values no `datetime_format` fits, for the source, then the target.

    A side that parses no column has no statement.
    """
    source_table, target_table = tables
    source_types, target_types = schemas
    return (
        compiler.compile_unparsed_query(
            source_table,
            diff.primary_keys,
            list(rules),
            is_source=True,
            key_rules=key_rules,
            types=source_types,
        ),
        compiler.compile_unparsed_query(
            target_table,
            diff.primary_keys,
            list(rules),
            is_source=False,
            key_rules=key_rules,
            types=target_types,
        ),
    )


def _raise_unparsed(unparsed: dict[str, dict[str, tuple[str, int]]]) -> None:
    """Raise for the first column a side's `datetime_format` does not fit, source first.

    Args:
        unparsed (dict[str, dict[str, tuple[str, int]]]): For each side, each
            parsed column's format and the count of its values that do not fit.

    Raises:
        DataIntegrityError: If a side holds such a value.
    """
    for side, columns in unparsed.items():
        other = unparsed.get("target" if side == "source" else "source", {})
        for column, (fmt, count) in columns.items():
            if count:
                # The other side's text all fits: the two sides write two forms.
                two_forms = other.get(column, (fmt, None))[1] == 0
                raise unparsed_values_error(column, fmt, side, count, two_forms=two_forms)


def reject_unparsed_pushdown_values(
    connector: PushdownSession,
    tables: tuple[str, str],
    statements: tuple[UnparsedQuery | None, UnparsedQuery | None],
) -> None:
    """Fail a pair that holds a value its `datetime_format` or `cast_to` cannot read.

    A local run stops on both, and checks every format before any cast.

    Raises:
        DataIntegrityError: If a side holds such a value. The error counts the
            values and quotes none.
        ConnectorError: If a count comes back in another shape than the
            statement selects, or is no number.
    """
    unparsed: dict[str, dict[str, tuple[str, int]]] = {}
    unconverted: list[DataIntegrityError] = []
    for table, query, side in zip(tables, statements, ("source", "target"), strict=True):
        if query is None:
            continue
        label = f"Unparsed value query for '{table}'"
        frame = connector.execute_pushdown(query.statement, query_type="unparsed").collect()
        if frame.height != 1:
            raise ConnectorError(f"{label} did not return exactly one row.")
        counted = (*query.columns, *query.casts)
        values = by_position(frame, [name for name, _setting in counted], label).row(0)
        try:
            counts = [int(value) for value in values]
        except (TypeError, ValueError) as exc:
            raise ConnectorError(f"{label} returned a non-numeric value.") from exc
        parsed = len(query.columns)
        unparsed[side] = {
            column: (fmt, count)
            for (column, fmt), count in zip(query.columns, counts[:parsed], strict=True)
        }
        for (column, target), count in zip(query.casts, counts[parsed:], strict=True):
            if count:
                unconverted.append(unconverted_values_error(column, target, side, count))
    # A local run checks every format on both sides before any cast.
    _raise_unparsed(unparsed)
    if unconverted:
        raise unconverted[0]


def duplicate_key_statements(
    compiler: SQLPushdownCompiler,
    diff: DiffConfig,
    key_rules: Sequence[DiffRule],
    tables: tuple[str, str],
    schemas: tuple[pl.Schema, pl.Schema],
) -> tuple[str, str]:
    """Compile the count of repeated normalized keys for the source, then the target."""
    source_table, target_table = tables
    source_types, target_types = schemas
    return (
        compiler.compile_duplicate_key_query(
            source_table, diff.primary_keys, is_source=True, key_rules=key_rules, types=source_types
        ),
        compiler.compile_duplicate_key_query(
            target_table,
            diff.primary_keys,
            is_source=False,
            key_rules=key_rules,
            types=target_types,
        ),
    )


def reject_duplicate_pushdown_keys(
    connector: PushdownSession,
    diff: DiffConfig,
    tables: tuple[str, str],
    statements: tuple[str, str],
) -> None:
    """Fail a pair whose normalized primary keys repeat on either side, as a local run does."""
    for table, statement, side in zip(tables, statements, ("SOURCE", "TARGET"), strict=True):
        duplicates = _pushdown_scalar(
            connector, statement, "duplicates", f"Duplicate key query for '{table}'"
        )
        if duplicates:
            raise duplicate_keys_error(diff.primary_keys, side, duplicates)


def _reject_warehouse_header_normalization(diff: DiffConfig, *schemas: pl.Schema) -> None:
    """Refuse `normalize_column_names` where it would rename a warehouse column."""
    if not diff.normalize_column_names:
        return
    changed = [
        name for schema in schemas for name in schema.names() if name != normalize_column_name(name)
    ]
    if changed:
        raise ConfigError(
            f"normalize_column_names would rename the warehouse columns {changed}. "
            "Pushdown quotes identifiers exactly as they are stored, so disable "
            "normalize_column_names and write column names in their stored case."
        )


def probe_relation(connector: PushdownSession, table: str) -> tuple[pl.LazyFrame, pl.Schema]:
    """Read a relation's columns with a zero-row probe, as a warehouse run starts.

    Returns the probe, which `validate_probe_schemas` reads, and the columns with the
    types the warehouse declares.
    """
    probe = connector.execute_pushdown(
        connector.compiler.compile_schema_probe_query(table), query_type="schema"
    )
    schema = probe.collect_schema()
    if isinstance(connector, database_connectors.PostgresPushdownSession):
        # The probe reads every numeric as Decimal(38, 10); the catalog has the declared type.
        schema = _with_declared_types(schema, connector.declared_types(table))
    return probe, schema


def validate_pushdown_schema(
    connector: PushdownSession,
    source_table: str,
    target_table: str,
    diff: DiffConfig,
) -> tuple[pl.Schema, pl.Schema]:
    """Enforce `schema_mode` against warehouse relations before comparing them."""
    source_probe, source_schema = probe_relation(connector, source_table)
    target_probe, target_schema = probe_relation(connector, target_table)
    _reject_warehouse_header_normalization(diff, source_schema, target_schema)
    validate_probe_schemas(diff, source_probe, target_probe)
    return source_schema, target_schema


def _with_declared_types(schema: pl.Schema, declared: Mapping[str, pl.DataType]) -> pl.Schema:
    """Replace probed column types with the types the catalog declares."""
    return pl.Schema({name: declared.get(name, dtype) for name, dtype in schema.items()})


def _pushdown_scope(
    diff: DiffConfig, source_schema: pl.Schema, target_schema: pl.Schema
) -> ColumnScope:
    """Say which stored columns a warehouse run leaves out, as a local run's summary names them.

    The names are the stored ones: `normalize_column_names` is refused where
    it would rename a column.
    """
    return column_scope(diff.rules, source_schema.names(), target_schema.names())


def _refuse_unwritable_names(key_rules: Sequence[DiffRule], rules: Sequence[DiffRule]) -> None:
    """Name each column a statement would hold whose name the compiler cannot write.

    The compiler writes a name into SQL only when the allowlist admits it:
    ASCII letters, digits, and underscores. It refuses any other name without
    saying which, since it sees one segment at a time. This check runs before
    it, and names every such key and compared column with its side.

    Args:
        key_rules (Sequence[DiffRule]): The resolved rule of each primary key.
        rules (Sequence[DiffRule]): The resolved rule of each compared column.

    Raises:
        ConnectorError: If a key or a compared column has such a name.
    """
    named: list[str] = []
    for kind, resolved in (("primary key", key_rules), ("column", rules)):
        for rule in resolved:
            stored = rule.column_names[0]
            sides = {"source": stored, "target": rule.rename_to or stored}
            refused: dict[str, list[str]] = {}
            for side, name in sides.items():
                if SQL_IDENTIFIER_SEGMENT.fullmatch(name) is None:
                    refused.setdefault(name, []).append(side)
            named.extend(
                f"{kind} '{name}' of the {' and the '.join(where)}"
                for name, where in refused.items()
            )
    if not named:
        return
    listed = named[0] if len(named) == 1 else f"{', '.join(named[:-1])}, and {named[-1]}"
    raise ConnectorError(
        f"Pushdown cannot write {listed} into SQL: a statement holds a name only when it is "
        "ASCII letters, digits, and underscores, and starts with no digit. Leave a column out "
        "with ignore: true, compare a view that renames it, or compare locally "
        "(pushdown: false). A primary key cannot be left out."
    )


class _PushdownPlan(NamedTuple):
    """What a warehouse run learns before it reads a row."""

    source_schema: pl.Schema
    target_schema: pl.Schema
    key_rules: list[DiffRule]
    rules: list[DiffRule]


def skipped_pushdown_settings(diff: DiffConfig, plan: _PushdownPlan) -> list[RuleNote]:
    """Describe each setting a rule writes for a column whose probed types skip it."""
    source, target = plan.source_schema, plan.target_schema
    pairs = rename_pairs(diff.rules)
    return skipped_settings(
        diff,
        (
            (aligned, dtype, target[aligned])
            for column, dtype in source.items()
            if (aligned := pairs.get(column, column)) in target
        ),
    )


def plan_pushdown(
    connector: PushdownSession, source_table: str, target_table: str, diff: DiffConfig
) -> _PushdownPlan:
    """Probe both relations, then resolve the keys and rules against them."""
    source_schema, target_schema = validate_pushdown_schema(
        connector, source_table, target_table, diff
    )
    # Keys first, as a local run pairs rows before it compares a column.
    key_rules = resolve_pushdown_keys(diff, source_schema, target_schema)
    rules = resolve_pushdown_rules(diff, source_schema, target_schema)
    refuse_nothing_compared(
        rules, _pushdown_scope(diff, source_schema, target_schema), None, in_place=True
    )
    refuse_mixed_pushdown_types(diff, rules, source_schema, target_schema)
    _refuse_unwritable_names(key_rules, rules)
    return _PushdownPlan(source_schema, target_schema, key_rules, rules)


class _PushdownStatements(NamedTuple):
    """Every statement a pushdown run executes, compiled once from its plan."""

    unparsed: tuple[UnparsedQuery | None, UnparsedQuery | None]
    """The count of values no `datetime_format` fits in the source, then the target."""
    duplicates: tuple[str, str]
    """The count of repeated normalized keys in the source, then the target."""
    counts: tuple[str, str]
    """The row count of the source, then the target."""
    changed: str
    added: str
    missing: str
    columns: str | None
    """The per-column mismatch tally, or None when no column is compared."""
    sample: SampleQuery | None
    """The changed rows with values, or None without `pushdown_sample_rows` or a compared column."""


def compile_pushdown(
    compiler: SQLPushdownCompiler, tables: tuple[str, str], diff: DiffConfig, plan: _PushdownPlan
) -> _PushdownStatements:
    """Compile every statement a pushdown run executes, so a check compiles what a run runs.

    Every join reads normalized keys, so a key the rules transform matches across
    the two relations exactly where a local run would match it.
    """
    source_table, target_table = tables
    keys = diff.primary_keys
    source_types, target_types, key_rules, rules = plan
    wide_integers = wide_integer_columns(diff, rules, source_types, target_types)
    type_drift = type_drift_columns(diff, rules, source_types, target_types)
    sample = (
        compiler.compile_changed_sample_query(
            source_table,
            target_table,
            keys,
            rules,
            limit=diff.pushdown_sample_rows,
            source_types=source_types,
            target_types=target_types,
            key_rules=key_rules,
            wide_integers=wide_integers,
            type_drift=type_drift,
        )
        if diff.pushdown_sample_rows
        else None
    )
    return _PushdownStatements(
        unparsed=unparsed_statements(
            compiler, diff, key_rules, rules, tables, (source_types, target_types)
        ),
        duplicates=duplicate_key_statements(
            compiler, diff, key_rules, tables, (source_types, target_types)
        ),
        counts=(
            compiler.compile_count_query(source_table),
            compiler.compile_count_query(target_table),
        ),
        changed=compiler.compile_query(
            source_table,
            target_table,
            keys,
            rules,
            source_types=source_types,
            target_types=target_types,
            key_rules=key_rules,
            wide_integers=wide_integers,
            type_drift=type_drift,
        ),
        added=compiler.compile_added_query(
            source_table,
            target_table,
            keys,
            source_types=source_types,
            target_types=target_types,
            key_rules=key_rules,
        ),
        missing=compiler.compile_missing_query(
            source_table,
            target_table,
            keys,
            source_types=source_types,
            target_types=target_types,
            key_rules=key_rules,
        ),
        columns=compiler.compile_column_mismatch_query(
            source_table,
            target_table,
            keys,
            rules,
            source_types=source_types,
            target_types=target_types,
            key_rules=key_rules,
            wide_integers=wide_integers,
            type_drift=type_drift,
        ),
        sample=sample,
    )


FLAGS_CHUNK: Final = 200
"""Accepted changed rows one flags statement names, so a long baseline stays within
every dialect's statement size."""


def _changed_flags(
    connector: PushdownSession,
    tables: tuple[str, str],
    diff: DiffConfig,
    plan: _PushdownPlan,
    changed: pl.DataFrame,
    compared_columns: Sequence[str],
    entries: Sequence[AcceptedChange],
) -> pl.DataFrame:
    """Fetch the match flag of every compared column for the changed rows a baseline names.

    One statement per `FLAGS_CHUNK` entries. Each returns a row only for a key
    the changed-row count includes, with its keys and a flag per compared
    column, and no value. An entry whose row does not differ returns nothing.
    """
    source_types, target_types, key_rules, rules = plan
    wide_integers = wide_integer_columns(diff, rules, source_types, target_types)
    type_drift = type_drift_columns(diff, rules, source_types, target_types)
    frames = [
        changed.clear().with_columns(
            pl.lit(True).alias(f"{column}_is_match") for column in compared_columns
        )
    ]
    for start in range(0, len(entries), FLAGS_CHUNK):
        chunk = [entry.key for entry in entries[start : start + FLAGS_CHUNK]]
        query = connector.compiler.compile_changed_flags_query(
            *tables,
            diff.primary_keys,
            rules,
            chunk,
            source_types=source_types,
            target_types=target_types,
            key_rules=key_rules,
            wide_integers=wide_integers,
            type_drift=type_drift,
        )
        if query is None:
            break
        frame = connector.execute_pushdown(query.statement, query_type="flags").collect()
        frames.append(by_position(frame, list(query.renames.values()), "The match flags query"))
    return pl.concat(frames, how="vertical_relaxed")


class _Accepted(NamedTuple):
    """What a baseline left of a pushdown run, after the flags are read."""

    added: pl.DataFrame
    removed: pl.DataFrame
    changed: pl.DataFrame
    column_mismatches: dict[str, int]
    changed_sample: pl.DataFrame | None
    accepted_count: int
    accepted: Baseline | None


def _accept(
    connector: PushdownSession,
    tables: tuple[str, str],
    diff: DiffConfig,
    plan: _PushdownPlan,
    baseline: Baseline | None,
    frames: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame],
    compared_columns: list[str],
    column_mismatches: dict[str, int],
    changed_sample: pl.DataFrame | None,
) -> _Accepted:
    """Apply a baseline to what the warehouse returned, or pass it through without one."""
    added, removed, changed = frames
    if baseline is None:
        return _Accepted(added, removed, changed, column_mismatches, changed_sample, 0, None)
    names = list(diff.primary_keys)
    flags = _changed_flags(
        connector, tables, diff, plan, changed, compared_columns, baseline.changed
    )
    kept = accept_pushdown_baseline(
        baseline, names, frames, compared_columns, flags, column_mismatches
    )
    sample = changed_sample
    if sample is not None:
        # The sample was read before the baseline applied, so it drops the rows that left.
        sample = sample.join(kept.changed.select(names), on=names, how="semi", nulls_equal=True)
        if sample.is_empty():
            sample = None
    return _Accepted(
        kept.added,
        kept.removed,
        kept.changed,
        kept.column_mismatches,
        sample,
        kept.rows,
        kept.accepted,
    )


def collect_pushdown_summary(
    connector: PushdownSession,
    source_table: str,
    target_table: str,
    diff: DiffConfig,
    baseline: Baseline | None = None,
) -> DiffResult:
    """Compile and collect the warehouse key checks, counts, mismatches, and anti-joins.

    With a baseline, one more statement per `FLAGS_CHUNK` accepted changed rows
    fetches those rows' match flags, and the drift the baseline lists leaves
    the keys and the counts as it leaves a local run's.
    """
    tables = (source_table, target_table)
    if baseline is not None:
        check_baseline_keys(baseline, list(diff.primary_keys))
    plan = plan_pushdown(connector, source_table, target_table, diff)
    # A run returns no findings, so a rule or a setting it skips goes to the log.
    for _path, message in (*shadowed_rules(diff.rules), *skipped_pushdown_settings(diff, plan)):
        logger.warning("%s", message)
    # As in a local run, a ConfigError from rule resolution or compiling wins
    # over a value no format fits and over repeated keys, and either of those
    # stops the run before any count or join executes. The formats come first:
    # a key that does not parse is NULL in the database, and would repeat.
    statements = compile_pushdown(connector.compiler, tables, diff, plan)
    reject_unparsed_pushdown_values(connector, tables, statements.unparsed)
    reject_duplicate_pushdown_keys(connector, diff, tables, statements.duplicates)

    source_total, target_total = (
        _pushdown_scalar(connector, statement, "count", f"Row count query for '{table}'")
        for table, statement in zip(tables, statements.counts, strict=True)
    )
    keys = diff.primary_keys
    changed = _key_rows(connector, statements.changed, "mismatch", keys, "The changed rows query")
    added = _key_rows(connector, statements.added, "added", keys, "The added rows query")
    removed = _key_rows(connector, statements.missing, "missing", keys, "The removed rows query")

    # Post-rename names, matching what the local path records, so the same
    # column reads the same way whichever engine ran it.
    compared_columns = [rule.rename_to or rule.column_names[0] for rule in plan.rules]
    column_mismatches: dict[str, int] = {}
    if statements.columns is not None:
        tally = connector.execute_pushdown(statements.columns, query_type="columns").collect()
        column_mismatches = _column_mismatches_from_frame(tally, compared_columns)
    changed_sample = (
        None
        if statements.sample is None or changed.is_empty()
        else _collect_changed_sample(connector, statements.sample)
    )
    kept = _accept(
        connector,
        tables,
        diff,
        plan,
        baseline,
        (added, removed, changed),
        compared_columns,
        column_mismatches,
        changed_sample,
    )

    # Pushdown projects primary keys only, never full rows, so the suffix keeps
    # these files from being mistaken for local artifacts.
    frames = {
        "added_rows_pks_only": kept.added,
        "removed_rows_pks_only": kept.removed,
        "changed_rows_pks_only": kept.changed,
    }
    if kept.changed_sample is not None:
        # A sample holds values, so its own name sets it apart from the keys.
        frames["changed_rows_sample"] = kept.changed_sample
    artifacts_written = export_artifacts(frames, diff.output_path, diff.output_format)

    return DiffResult(
        summary=build_summary(
            diff,
            kept.changed,
            kept.added,
            kept.removed,
            source_total,
            target_total,
            kept.column_mismatches,
            artifacts_written,
            kept.accepted_count,
            compared_columns=compared_columns,
            scope=_pushdown_scope(diff, plan.source_schema, plan.target_schema),
        ),
        added=kept.added,
        removed=kept.removed,
        changed=kept.changed,
        primary_keys=tuple(diff.primary_keys),
        compared_columns=tuple(compared_columns),
        keys_only=True,
        changed_sample=kept.changed_sample,
        accepted=kept.accepted,
        rules_applied=rules_applied(diff, compared_columns),
    )


def _key_rows(
    connector: PushdownSession,
    statement: str,
    query_type: PushdownQueryType,
    keys: Sequence[str],
    label: str,
) -> pl.DataFrame:
    """Fetch the keys a statement selects, named by the primary keys in order."""
    return by_position(
        connector.execute_pushdown(statement, query_type=query_type).collect(), keys, label
    )


def _collect_changed_sample(connector: PushdownSession, sample: SampleQuery) -> pl.DataFrame:
    """Fetch up to `pushdown_sample_rows` changed rows with both sides' values."""
    frame = connector.execute_pushdown(sample.statement, query_type="samples").collect()
    return by_position(frame, list(sample.renames.values()), "The changed rows sample")
