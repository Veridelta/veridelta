# Copyright 2026 The Veridelta Contributors
# SPDX-License-Identifier: Apache-2.0

"""Load, align, and compare datasets.

Holds the `DiffEngine` that loads, aligns, and compares the two sides with
Polars. Its helpers live in private modules beside it, and `__all__` lists the
public names, the file loaders from `_reading.py` among them.
"""

import logging
from collections.abc import Callable, Generator
from contextlib import contextmanager
from dataclasses import replace
from functools import partial
from pathlib import Path
from typing import Final

import polars as pl

from veridelta._checks import (
    database_findings,
    error_finding,
    error_from_exception,
    fuzzy_extra_findings,
    missing_extra_findings,
    pushdown_findings,
    pushdown_schema_findings,
    refuse_unread_patterns,
    regex_findings,
    shadowed_rule_findings,
    shown_message,
    skipped_findings,
    unknown_column_findings,
    unset_variable_findings,
    warning_finding,
)
from veridelta._matching import (
    bytes_match,
    exact_match,
    nested_match,
    null_equality,
    pairable,
    same_value,
    similarity_expr,
    similarity_test,
    soft_cast,
    tolerance_match,
    written_match,
)
from veridelta._pushdown import (
    collect_pushdown_summary,
    probe_relation,
)
from veridelta._reading import (
    ArrowLoader,
    AvroLoader,
    BaseLoader,
    CSVLoader,
    ExcelLoader,
    JSONLoader,
    LoaderFactory,
    NDJSONLoader,
    ParquetLoader,
    csv_dates_reason,
    csv_text_reason,
    describe_sides,
    reread_failure,
    schema_frame,
    settle_csv_types,
)
from veridelta._resolution import (
    CAST_TARGETS,
    UNCASTABLE,
    ColumnScope,
    EffectiveRule,
    RuleNote,
    cast_expr,
    check_schema,
    column_scope,
    drop_and_rename,
    duplicate_keys_error,
    fold_rule_defaults,
    has_rule,
    match_rule,
    mixed_key_types_error,
    normalize_header_names,
    polars_datetime_format,
    quoted_list,
    refuse_nothing_compared,
    reject_unzoned_timezone,
    reject_zone_guess,
    rewrites_values,
    rules_applied,
    shadowed_rules,
    skipped_settings,
    uncastable_error,
    unconverted_values_error,
    unparsed_values_error,
    unusable_sentinel_error,
)
from veridelta._results import (
    accept_baseline,
    build_summary,
    export_artifacts,
    local_column_mismatches,
)
from veridelta._suggest import (
    DEFAULT_MAX_SHARE,
    SUGGESTED_EXAMPLES,
    check_max_share,
    column_proposal,
    differing_only_in,
    suggested_rule,
)
from veridelta._value_maps import (
    DEFAULT_MIN_CONFIDENCE,
    DEFAULT_MIN_SUPPORT,
    check_value_map_thresholds,
    collect_value_map_proposals,
    compares_mapped_text,
    value_map_proposal,
    value_map_query,
)
from veridelta._warehouses import (
    WarehousePair,
    check_backend_pairing,
    is_warehouse,
    table_name,
    warehouse_session,
)
from veridelta.config import load_config
from veridelta.connectors.sql import (
    SAMPLE_BUCKETS,
)
from veridelta.exceptions import (
    ConfigError,
    ConnectorError,
    DataIntegrityError,
    VerideltaError,
)
from veridelta.models import (
    Baseline,
    ConfigFinding,
    DatabaseConfig,
    DiffConfig,
    DiffResult,
    DuckDBConfig,
    RuleSuggestion,
    RunProvenance,
    SourceRef,
    ValueMapProposal,
)
from veridelta.sentinels import usable_sentinels

logger = logging.getLogger("veridelta.engine")

__all__ = [
    "DEFAULT_MAX_SHARE",
    "DEFAULT_MIN_CONFIDENCE",
    "DEFAULT_MIN_SUPPORT",
    "ArrowLoader",
    "AvroLoader",
    "BaseLoader",
    "CSVLoader",
    "DiffEngine",
    "EffectiveRule",
    "ExcelLoader",
    "JSONLoader",
    "LoaderFactory",
    "NDJSONLoader",
    "ParquetLoader",
]


_ORIGINAL_SUFFIX: Final = "__veridelta_original"
"""The suffix of a ruled column's copy of its original values, under `count_forgiven_values`."""


def _original_hash(column: str, types_differ: bool) -> pl.Expr:
    """Hash a column's original values, as text when the two sides hold different types.

    A rule such as `datetime_format` lets the sides differ in type, and two
    types never hash alike, so those originals hash as text.
    """
    original = pl.col(column).cast(pl.String) if types_differ else pl.col(column)
    return original.hash(seed=0).alias(column + _ORIGINAL_SUFFIX)


def _originals_differ(column: str, schema: pl.Schema, *, hashed: bool) -> pl.Expr:
    """Say whether a row's two original values differ, a NULL on both sides counting as equal.

    A column whose rules rewrite values compares the hashes of its originals;
    two different values share a hash with odds of about 1 in 2**64, which can
    only undercount. Any other column compares the values it was compared on,
    which are its originals. Two numbers of different types compare as
    numbers, so `20` equals `20.0`, and two times as times, so a date equals
    the same instant as a datetime; other different types compare as text.
    """
    if hashed:
        source = pl.col(f"{column}{_ORIGINAL_SUFFIX}_source")
        target = pl.col(f"{column}{_ORIGINAL_SUFFIX}_target")
        return source.ne_missing(target)
    source = pl.col(f"{column}_source")
    target = pl.col(f"{column}_target")
    source_type = schema[f"{column}_source"]
    target_type = schema[f"{column}_target"]
    both_numeric = source_type.is_numeric() and target_type.is_numeric()
    both_temporal = source_type.is_temporal() and target_type.is_temporal()
    if source_type != target_type and not (both_numeric or both_temporal):
        source, target = source.cast(pl.String), target.cast(pl.String)
    return source.ne_missing(target)


class DiffEngine:
    """Compare two datasets on their primary keys and report what differs.

    The engine takes two Polars `LazyFrame` inputs and a `DiffConfig`, applies
    the nine-stage `DiffRule` pipeline to each side, then joins on the primary
    keys to classify rows as added (target-only), removed (source-only), or
    changed (present on both sides with at least one compared column
    differing). Nothing is materialized until `run()` collects the joins, so
    the source frames can be lazy `scan_*` graphs. The joins are collected in
    memory, so the memory a run needs grows with the rows on each side.

    These entry points cover the usual situations:

    - `DiffEngine(config, source, target).run()` for frames you already hold.
      In-memory `DataFrame` inputs must be wrapped with `.lazy()` first.
      The frames are compared as they are typed: a CSV or JSON Lines file
      scanned by the caller keeps Polars' inference from its first rows, so
      `pl.scan_csv` reads `00123` as `123`. `run_from_configs` types a file
      by every value.
    - `DiffEngine.run_from_configs(diff, source, target)` for `SourceRef`
      pairs from YAML. File, lakehouse, database, and DuckDB pairs load
      through `LoaderFactory` and run locally. A same-warehouse pair, or a
      Postgres or DuckDB pair that sets `pushdown`, compiles to SQL and runs
      where it is stored.
    - `DiffEngine.validate_schemas(...)` to enforce `schema_mode` and primary
      key presence on metadata alone, before any rows are read.
    - `DiffEngine.validate_rules(...)` to also resolve every rule and build
      each column's comparison, still on metadata alone.
    - `DiffEngine(config, source, target).propose_value_maps()`, or
      `DiffEngine.propose_value_maps_from_configs(...)` for any `SourceRef`
      pair, counted in the warehouse for same-warehouse pairs, to suggest
      `value_map` entries from how the two sides' values line up, without
      running the comparison.

    Attributes:
        config (DiffConfig): Primary keys, rules, defaults, and threshold.
        source (pl.LazyFrame): Source side; mutated in place as alignment and
            normalization stages run.
        target (pl.LazyFrame): Target side, treated as the authoritative schema.

    Raises:
        ConfigError: From `run()` when primary keys are missing, `schema_mode`
            is violated, or a rule cannot apply to the column it names.
        DataIntegrityError: From `run()` when primary keys are not unique on
            either side after normalization, or a `cast_to` meets a value it
            cannot convert, or a `datetime_format` a value it does not fit.
    """

    def __init__(
        self, config: DiffConfig, source_df: pl.LazyFrame, target_df: pl.LazyFrame
    ) -> None:
        """Hold the configuration and the two datasets to compare.

        `run()` aligns the datasets and compares them.

        Args:
            config (DiffConfig): Keys, rules, and settings for the comparison.
            source_df (pl.LazyFrame): Source rows, as stored.
            target_df (pl.LazyFrame): Target rows, as stored.
        """
        self.config = config
        self.source: pl.LazyFrame = source_df
        self.target: pl.LazyFrame = target_df
        # The columns `count_forgiven_values` counts, those of them whose rules
        # rewrite values and so carry a hash of each original, and the counts.
        self._counted_columns: list[str] = []
        self._rewritten_columns: list[str] = []
        self._forgiven_counts: dict[str, int] = {}
        # How each side was read, set by the entry points that load a `SourceRef`,
        # so an error can name the file and its format rather than only a column.
        self._sides: dict[str, str] | None = None
        # For each side with a `datetime_format` or a `cast_to`, a query that counts
        # the values each one cannot read. It runs only once a collect fails.
        self._parse_checks: dict[str, pl.LazyFrame] = {}
        self._cast_checks: dict[str, pl.LazyFrame] = {}
        # The columns alignment leaves out, which the summary names.
        self._scope = ColumnScope([], [], [])
        self._skipped_settings: list[RuleNote] = []
        # Why a file reader made a column text, set by the entry points that load a
        # `SourceRef`, for the warning about a tolerance the text skips.
        self._why_text: Callable[[str], str] | None = None
        # Which side a file reader's `try_parse_dates` read as dates, set the same way,
        # for the warning about a `datetime_format` that then reads the other side alone.
        self._why_dates: Callable[[str], str] | None = None
        # The sides an entry point loaded from a `SourceRef`, which a failed run
        # reads again to find a file whose values do not fit its types.
        self._loaded: tuple[SourceRef, ...] = ()

    @classmethod
    def _on_sources(cls, diff: DiffConfig, source: SourceRef, target: SourceRef) -> "DiffEngine":
        """Load both sides and build an engine whose errors name them."""
        frames = LoaderFactory.load(source), LoaderFactory.load(target)
        settled = settle_csv_types(diff, source, target, frames)
        engine = cls(diff, *settled)
        engine._sides = describe_sides(source, target)
        engine._why_text = partial(csv_text_reason, diff, (source, target), settled)
        engine._why_dates = partial(csv_dates_reason, diff, (source, target), settled)
        engine._loaded = (source, target)
        return engine

    @classmethod
    def run_from_configs(
        cls,
        diff: DiffConfig,
        source: SourceRef,
        target: SourceRef,
        *,
        baseline: Baseline | None = None,
        provenance: RunProvenance | None = None,
    ) -> DiffResult:
        """Route a comparison to pushdown or local Polars evaluation.

        Args:
            diff (DiffConfig): Comparison settings and rules.
            source (SourceRef): Source file, lakehouse, database, DuckDB, or warehouse config.
            target (SourceRef): Target file, lakehouse, database, DuckDB, or warehouse config.
            baseline (Baseline | None): Drift to accept, which either engine leaves
                out of the counts and the verdict. A pair compared where it is
                stored fetches a match flag per column for the changed rows the
                baseline names, and no value.
            provenance (RunProvenance | None): What the run read and where it
                ran, set on the summary unchanged. `veridelta run` passes one.

        Returns:
            DiffResult: The result. A pushdown pair returns counts and keys, and a
                local pair also returns the differing rows.

        Raises:
            ConfigError: If primary keys are missing, `schema_mode` is violated, or a
                baseline lists rows by other primary keys than the run compares on.
            DataIntegrityError: If either dataset repeats a normalized primary key,
                or holds a value its `cast_to` cannot convert or its
                `datetime_format` does not fit.
            ConnectorError: If warehouse backends are mixed or connections differ.

        Examples:
            >>> from veridelta.models import DiffConfig, SourceConfig
            >>> diff = DiffConfig(primary_keys=["order_id"])
            >>> source = SourceConfig(path="legacy/orders.parquet", format="parquet")
            >>> target = SourceConfig(path="modern/orders.parquet", format="parquet")
            >>> result = DiffEngine.run_from_configs(diff, source, target)  # doctest: +SKIP
        """
        pair = check_backend_pairing(source, target)
        if pair is not None:
            result = pair.with_session(
                lambda session, source_table, target_table: collect_pushdown_summary(
                    session, source_table, target_table, diff, baseline=baseline
                )
            )
        else:
            # `run()` normalizes headers and applies renames exactly once, so the
            # frames go to it straight from the loaders: aligning them first and
            # renaming again would undo a swap and collapse a chain.
            result = cls._on_sources(diff, source, target).run(baseline=baseline)
        if provenance is None:
            return result
        recorded_summary = result.summary.model_copy(update={"provenance": provenance})
        return replace(result, summary=recorded_summary)

    @classmethod
    def validate_schemas(
        cls, config: DiffConfig, source_df: pl.LazyFrame, target_df: pl.LazyFrame
    ) -> None:
        """Align structure and enforce `SchemaMode` without comparing any rows.

        Operates on schema metadata only, so callers may pass zero-row frames.

        Args:
            config (DiffConfig): Comparison settings and rules.
            source_df (pl.LazyFrame): Source frame or column probe.
            target_df (pl.LazyFrame): Target frame or column probe.

        Raises:
            ConfigError: If primary keys are missing or schema constraints are violated.
        """
        engine = cls(config, source_df, target_df)
        engine._align_structure()
        engine._validate_schema()

    @classmethod
    def validate_rules(
        cls, config: DiffConfig, source_df: pl.LazyFrame, target_df: pl.LazyFrame
    ) -> list[str]:
        """Check everything a run checks before it reads a row.

        Goes past `validate_schemas`: every rule is resolved against the aligned
        columns, both schemas are normalized, and each column's comparison is built. A
        rule the run could not honor fails here, such as a null sentinel its column's
        type cannot hold, or a similarity limit without the `fuzzy` extra. Operates on
        schema metadata only, so callers may pass zero-row frames. Repeated keys and
        invalid regular expressions surface only when rows are read.

        Args:
            config (DiffConfig): Comparison settings and rules.
            source_df (pl.LazyFrame): Source frame or column probe.
            target_df (pl.LazyFrame): Target frame or column probe.

        Returns:
            list[str]: The columns a run would compare, in source order, under their
                target names.

        Raises:
            ConfigError: If primary keys are missing or hold two types a join
                cannot pair, schema constraints are violated, or a rule cannot
                apply as configured.
        """
        return cls(config, source_df, target_df)._plan()[0]

    @staticmethod
    def check_configs(
        diff: DiffConfig,
        source: SourceRef,
        target: SourceRef,
        *,
        schemas: bool = False,
        quote_data: bool = True,
    ) -> list[ConfigFinding]:
        """Check a loaded configuration for what would stop a run.

        By default nothing connects and no rows are read, so the checks need
        only the configuration and the installed extras:

        - the pair is one an engine can compare: both local, or two tables on
          one warehouse connection;
        - every extra a side reads through, or a local run scores with, is
          installed;
        - a database `table` uses a URI scheme Veridelta can quote for;
        - each `regex_replace` pattern compiles in Polars;
        - a rule that names a column another rule governs, reported as a
          warning, since its settings do nothing for that column;
        - on a warehouse pair, settings the warehouse refuses for some stored
          names or types, reported as warnings.

        With `schemas`, and no errors so far, each side's columns are read too.
        A file whose values decide its columns, such as a CSV or JSON Lines
        file, is read through for them; no other side has a row read. Local
        sides are checked with `validate_rules`; a
        database `table` is read with a zero-row probe, and a `query` is not
        run at all. A warehouse pair runs the schema probes a run starts with,
        then compiles every comparison statement without executing it, which
        settles the warnings above one way or the other. Either way, a name in a
        rule's `column_names` that neither side has is a warning, since that rule
        does nothing, and so is a setting the column's types skip, such as a
        tolerance on dates, where the rule names the column.

        Args:
            diff (DiffConfig): Comparison settings and rules.
            source (SourceRef): Source configuration.
            target (SourceRef): Target configuration.
            schemas (bool): Whether to also connect and check the rules against
                the stored columns.
            quote_data (bool): Whether a finding may quote what Polars, a
                reader, or a driver said about a failed schema read, which can
                hold values from the data. When False, such a finding names the
                error's type and leaves its message out. The MCP server sets it
                from `--allow-row-values`.

        Returns:
            list[ConfigFinding]: Errors and warnings, empty when nothing is
                wrong. A configuration with no errors is expected to start.
        """
        findings: list[ConfigFinding] = []
        pair: WarehousePair | None = None
        try:
            pair = check_backend_pairing(source, target)
        except (ConfigError, ConnectorError) as exc:
            findings.append(error_from_exception(exc))
        findings += missing_extra_findings(source, target)
        findings += database_findings(source, target)
        findings += regex_findings(diff, pushdown=pair is not None)
        findings += shadowed_rule_findings(diff)
        if pair is None:
            findings += fuzzy_extra_findings(diff)
        if not schemas:
            return findings if pair is None else findings + pushdown_findings(diff, pair)
        if any(finding.severity == "error" for finding in findings):
            return [
                *findings,
                warning_finding("Schemas were not checked, because of the errors above."),
            ]
        if pair is None:
            return findings + DiffEngine._local_schema_findings(
                diff, source, target, quote_data=quote_data
            )
        return findings + pushdown_schema_findings(diff, pair, quote_data=quote_data)

    @staticmethod
    def check_config_file(
        path: str | Path,
        *,
        schemas: bool = False,
        allow_missing_env: bool = False,
        quote_data: bool = True,
    ) -> list[ConfigFinding]:
        """Load a configuration file and check it for what would stop a run.

        A file that does not load is one error finding, with the loader's
        message, so every problem is reported the same way. A file that loads
        gets the checks of `check_configs`. `veridelta validate` and the MCP
        server's `validate_config` tool both report through this method.

        Args:
            path (str | Path): The configuration file.
            schemas (bool): Whether to also connect and check the rules against
                the stored columns.
            allow_missing_env (bool): Whether to read an unset `${NAME}` as the
                text `NAME` and warn, instead of failing, so a file can be
                checked without its secrets.
            quote_data (bool): Whether a finding may quote what Polars, a
                reader, or a driver said about a failed schema read, as in
                `check_configs`.

        Returns:
            list[ConfigFinding]: A warning for each unset variable first, then
                the findings of `check_configs`, or the error that stopped the
                load.
        """
        unset: list[str] | None = [] if allow_missing_env else None
        try:
            diff, source, target = load_config(path, unset_env=unset)
            findings = DiffEngine.check_configs(
                diff, source, target, schemas=schemas, quote_data=quote_data
            )
        except ConfigError as exc:
            findings = [error_from_exception(exc)]
        return [*unset_variable_findings(unset or []), *findings]

    @staticmethod
    def read_schema(config: SourceRef) -> pl.Schema:
        """Read one side's columns and their types, and return none of its rows.

        Each side is read as a run reads it before its first row. A file is
        read by its loader, and a CSV file's types come from every value in it; a
        lakehouse table gives its schema; a database or DuckDB `table` is read
        with a probe that returns no rows. A warehouse table, or a table with
        `pushdown`, gets the probe a pushdown run starts with, in a session of
        its own that is closed after.

        Args:
            config (SourceRef): One side of a configuration.

        Returns:
            pl.Schema: The columns in their stored order and with their stored
                names, before `normalize_column_names` or a `rename_to`.

        Raises:
            ConfigError: If the side reads a database or DuckDB `query`, which a
                probe would have to run in full.
            ConnectorError: If the side cannot be reached or read.
        """
        if not is_warehouse(config):
            return schema_frame(config).collect_schema()
        with warehouse_session(config) as session:
            return probe_relation(session, table_name(config))[1]

    @classmethod
    def _local_schema_findings(
        cls, diff: DiffConfig, source: SourceRef, target: SourceRef, *, quote_data: bool
    ) -> list[ConfigFinding]:
        """Check the rules against two local sides' stored columns.

        Reading a schema can parse a whole file, such as a JSON one, so unless
        `quote_data`, a message that can quote a value gives way to a hint.
        """
        queries = [
            warning_finding(
                f"The {label} reads a query, which validate does not run, so the rules were "
                "not checked against stored columns."
            )
            for label, config in (("source", source), ("target", target))
            if isinstance(config, (DatabaseConfig, DuckDBConfig)) and config.query is not None
        ]
        if queries:
            return queries
        try:
            source_frame, target_frame = settle_csv_types(
                diff, source, target, (schema_frame(source), schema_frame(target))
            )
        except (VerideltaError, OSError, pl.exceptions.PolarsError) as exc:
            message = shown_message(exc, quote_data=quote_data)
            return [error_finding(f"Could not read the schemas: {message}")]
        engine = cls(diff, source_frame, target_frame)
        engine._sides = describe_sides(source, target)
        engine._why_text = partial(
            csv_text_reason, diff, (source, target), (source_frame, target_frame)
        )
        engine._why_dates = partial(
            csv_dates_reason, diff, (source, target), (source_frame, target_frame)
        )
        try:
            engine._plan()
        except ConfigError as exc:
            return [error_from_exception(exc)]
        return [
            *skipped_findings(engine._skipped_settings),
            *unknown_column_findings(
                diff, source_frame.collect_schema().names(), target_frame.collect_schema().names()
            ),
        ]

    @classmethod
    def propose_value_maps_from_configs(
        cls,
        diff: DiffConfig,
        source: SourceRef,
        target: SourceRef,
        *,
        min_confidence: float = DEFAULT_MIN_CONFIDENCE,
        min_support: int = DEFAULT_MIN_SUPPORT,
        sample_fraction: float = 1.0,
    ) -> list[ValueMapProposal]:
        """Propose `value_map` entries for a `SourceRef` pair, wherever it lives.

        File, lakehouse, and database pairs are loaded and proposed locally. A
        pair of tables on one warehouse connection is counted in the warehouse
        instead, in one statement, for columns stored as text on both sides;
        rows never leave it. A sampled warehouse run reads a different, though
        equally repeatable, set of keys than a local one.

        Args:
            diff (DiffConfig): Comparison settings and rules.
            source (SourceRef): Source configuration.
            target (SourceRef): Target configuration.
            min_confidence (float): Share of rows that must agree, above 0.5.
            min_support (int): Agreeing rows a proposal needs.
            sample_fraction (float): Share of source rows to read.

        Returns:
            list[ValueMapProposal]: One proposal per column with new entries.

        Raises:
            ConnectorError: If only one side is a warehouse table, the sides use
                different warehouses or connections, or a warehouse returns a
                malformed result.
            ConfigError: If a threshold is out of range, or the configuration
                fails as it would in a run.
            DataIntegrityError: If either dataset repeats a normalized primary key,
                or holds a value its `cast_to` cannot convert or its
                `datetime_format` does not fit.
        """
        # Bad thresholds fail before a session opens or a file is read.
        check_value_map_thresholds(min_confidence, min_support, sample_fraction)
        pair = check_backend_pairing(source, target)
        if pair is not None:
            return pair.with_session(
                lambda session, source_table, target_table: collect_value_map_proposals(
                    session,
                    source_table,
                    target_table,
                    diff,
                    min_confidence=min_confidence,
                    min_support=min_support,
                    sample_fraction=sample_fraction,
                )
            )
        engine = cls._on_sources(diff, source, target)
        return engine.propose_value_maps(
            min_confidence=min_confidence,
            min_support=min_support,
            sample_fraction=sample_fraction,
        )

    def propose_value_maps(
        self,
        *,
        min_confidence: float = DEFAULT_MIN_CONFIDENCE,
        min_support: int = DEFAULT_MIN_SUPPORT,
        sample_fraction: float = 1.0,
    ) -> list[ValueMapProposal]:
        """Propose `value_map` entries from how source and target values line up.

        Rows are aligned, normalized, and joined as `run()` does, on a copy, so this
        engine can still run afterward. For each compared text column that stage 4 can
        map, a source value is proposed for the target value it lines up with in at
        least `min_confidence` of its joined rows, provided at least `min_support` rows
        agree. Values are read as the `value_map` stage sees them, so a
        `case_insensitive` column gets lowercase keys. Rows a column's existing map
        already translates are left out, so a raw value equal to one of that map's
        outputs cannot receive an entry.

        Args:
            min_confidence (float): Share of rows that must agree, above 0.5.
            min_support (int): Agreeing rows a proposal needs.
            sample_fraction (float): Share of source rows to read, picked by a hash of
                the primary keys, so the same data samples the same rows under one
                Polars version.

        Returns:
            list[ValueMapProposal]: One proposal per column with new entries, in source
                column order.

        Raises:
            ConfigError: If a threshold is out of range, or the configuration fails as
                it would in a run.
            DataIntegrityError: If either dataset repeats a normalized primary key,
                or holds a value its `cast_to` cannot convert or its
                `datetime_format` does not fit.

        Examples:
            >>> import polars as pl
            >>> from veridelta.models import DiffConfig
            >>> source = pl.LazyFrame({"id": range(6), "sex": ["M"] * 6})
            >>> target = pl.LazyFrame({"id": range(6), "sex": ["Male"] * 6})
            >>> engine = DiffEngine(DiffConfig(primary_keys=["id"]), source, target)
            >>> proposals = engine.propose_value_maps()
            >>> proposals[0].to_rule().value_map
            {'M': 'Male'}
        """
        check_value_map_thresholds(min_confidence, min_support, sample_fraction)
        prepared = type(self)(self.config, self.source, self.target)
        prepared._sides = self._sides
        prepared._align_structure()
        prepared._validate_schema()
        stored = prepared.source.collect_schema()
        prepared._normalize_sides()
        with prepared._unconverted_values():
            prepared._check_uniqueness()

            columns = prepared._value_map_columns(stored)
            if not columns:
                return []
            joined = prepared._value_map_join(columns, sample_fraction)
            frames = pl.collect_all(
                value_map_query(
                    joined,
                    column,
                    mapped_values=list(
                        (prepared._get_effective_rule(column)["value_map"] or {}).values()
                    ),
                    min_confidence=min_confidence,
                    min_support=min_support,
                )
                for column in columns
            )
        proposals = (
            value_map_proposal(prepared.config, column, frame)
            for column, frame in zip(columns, frames, strict=True)
        )
        return [proposal for proposal in proposals if proposal is not None]

    @classmethod
    def suggest_rules_from_configs(
        cls,
        diff: DiffConfig,
        source: SourceRef,
        target: SourceRef,
        *,
        max_share: float = DEFAULT_MAX_SHARE,
    ) -> list[RuleSuggestion]:
        """Suggest rules for a `SourceRef` pair, read locally.

        Args:
            diff (DiffConfig): Comparison settings and rules.
            source (SourceRef): Source configuration.
            target (SourceRef): Target configuration.
            max_share (float): Largest gap a tolerance may explain, as a share of
                the larger of its two values, above 0 and at most 1.

        Returns:
            list[RuleSuggestion]: One suggestion per column it can explain.

        Raises:
            ConfigError: If `max_share` is out of range, the pair is compared where
                it is stored, or the configuration fails as it would in a run.
            DataIntegrityError: If either dataset repeats a normalized primary key,
                or holds a value its `cast_to` cannot convert or its
                `datetime_format` does not fit.
        """
        check_max_share(max_share)
        if check_backend_pairing(source, target) is not None:
            raise ConfigError(
                "veridelta suggest reads both sides locally, and this pair is compared "
                "where it is stored. Suggest rules on files exported from it, or on a "
                "database pair that does not set pushdown."
            )
        engine = cls._on_sources(diff, source, target)
        return engine.suggest_rules(max_share=max_share)

    def suggest_rules(self, *, max_share: float = DEFAULT_MAX_SHARE) -> list[RuleSuggestion]:
        """Suggest rules that would explain the differences in each compared column.

        The comparison runs as `run()` runs it, on a copy, without writing artifacts,
        so this engine can still run afterward. A numeric column gets a tolerance when
        every gap between its differing values is at most `max_share` of the larger
        of the two: an absolute tolerance when the gaps stay about one size, and a
        relative one when they grow with the values. Each tolerance is the round value
        just above the largest gap, and the comparison runs again with it to count
        the rows it explains. No model is called.

        Args:
            max_share (float): Largest gap a tolerance may explain, as a share of the
                larger of its two values, above 0 and at most 1.

        Returns:
            list[RuleSuggestion]: One suggestion per column it can explain, in
                compared column order.

        Raises:
            ConfigError: If `max_share` is out of range, or the configuration fails
                as it would in a run.
            DataIntegrityError: If either dataset repeats a normalized primary key,
                or holds a value its `cast_to` cannot convert or its
                `datetime_format` does not fit.

        Examples:
            >>> import polars as pl
            >>> from veridelta.models import DiffConfig
            >>> source = pl.LazyFrame({"id": [1, 2, 3], "fare": [10.0, 20.0, 30.0]})
            >>> target = pl.LazyFrame({"id": [1, 2, 3], "fare": [10.004, 20.004, 30.003]})
            >>> engine = DiffEngine(DiffConfig(primary_keys=["id"]), source, target)
            >>> [(s.column, s.settings) for s in engine.suggest_rules()]
            [('fare', {'absolute_tolerance': 0.005})]
        """
        check_max_share(max_share)
        result = self._run_copy(self.config)
        keys = list(result.primary_keys)
        suggestions: list[RuleSuggestion] = []
        for column in result.compared_columns:
            differing = result.summary.column_mismatches.get(column, 0)
            if differing == 0:
                continue
            proposal = column_proposal(result.changed, column, max_share)
            if proposal is None:
                continue
            governing = match_rule(self.config.rules, column)
            rule = suggested_rule(
                governing, column, proposal.settings, self.config.default_null_values
            )
            try:
                tried = self._run_copy(
                    self.config.model_copy(update={"rules": [rule, *self.config.rules]})
                )
            except (ConfigError, DataIntegrityError):
                # The configuration refuses the rule, such as a sentinel that neither
                # side's type can hold, or the rule stops the run, such as a date format
                # that some value does not fit, so it explains nothing.
                continue
            explained = differing_only_in(result.changed, tried.changed, keys, column)
            # A rule that makes a matching row differ, such as case folding ahead of a
            # `value_map` written in capitals, is no explanation.
            broken = differing_only_in(tried.changed, result.changed, keys, column)
            if explained.is_empty() or not broken.is_empty():
                continue
            suggestions.append(
                RuleSuggestion(
                    column=column,
                    settings=proposal.settings,
                    differing=differing,
                    explained=explained.height,
                    largest_gap=proposal.largest_gap,
                    examples=tuple(explained.head(SUGGESTED_EXAMPLES).to_dicts()),
                    rule=rule,
                    governing_rule_index=(
                        None if governing is None else self.config.rules.index(governing)
                    ),
                )
            )
        return suggestions

    def _run_copy(self, config: DiffConfig) -> DiffResult:
        """Run a comparison of this engine's data under `config`, writing no artifacts."""
        engine = type(self)(
            config.model_copy(update={"output_path": None}), self.source, self.target
        )
        engine._sides = self._sides
        return engine.run()

    def _value_map_columns(self, stored: pl.Schema) -> list[str]:
        """Pick the compared columns a `value_map` proposal can apply to."""
        keys = set(self.config.primary_keys)
        target_schema = self.target.collect_schema()
        columns: list[str] = []
        for column, dtype in stored.items():
            if column in keys or column not in target_schema:
                continue
            rule = self._get_effective_rule(column)
            if rule["ignore"] or not compares_mapped_text(rule, dtype):
                continue
            if self.config.strict_types and not isinstance(target_schema[column], pl.String):
                # Types that differ always mismatch under strict_types; no map helps.
                continue
            columns.append(column)
        return columns

    def _value_map_join(self, columns: list[str], sample_fraction: float) -> pl.LazyFrame:
        """Pair each candidate column's normalized values on the primary keys."""
        keys = self.config.primary_keys
        source = self.source.select(*keys, pl.col(columns).name.suffix("_source"))
        target = self.target.select(*keys, pl.col(columns).name.suffix("_target"))
        if sample_fraction < 1:
            cutoff = round(sample_fraction * SAMPLE_BUCKETS)
            source = source.filter(pl.struct(keys).hash(seed=0) % SAMPLE_BUCKETS < cutoff)
        return source.join(target, on=keys, how="inner", maintain_order="left")

    def _get_effective_rule(self, col_name: str) -> EffectiveRule:
        """Resolve all rules (Specific > Pattern > Global) into a unified dictionary."""
        return fold_rule_defaults(match_rule(self.config.rules, col_name), self.config)

    def _check_uniqueness(self) -> None:
        """Verify that primary keys are unique in both datasets."""
        pks = self.config.primary_keys
        for side, frame in (("SOURCE", self.source), ("TARGET", self.target)):
            keys = frame.select(pks).collect()
            duplicated = keys.is_duplicated()
            if duplicated.any():
                raise duplicate_keys_error(pks, side, keys.filter(duplicated).height)

    def _normalize_sides(self) -> None:
        """Normalize both frames, then check that their primary keys can pair rows."""
        self._parse_checks = {}
        self._cast_checks = {}
        source, target = self.source.collect_schema(), self.target.collect_schema()
        self.source = self._normalize_frame(self.source, target, is_source=True)
        self.target = self._normalize_frame(self.target, source, is_source=False)
        self._check_key_types()

    def _check_key_types(self) -> None:
        """Refuse a primary key whose two sides hold types a join cannot pair.

        A join pairs keys of one type, of two integer types, or of two float
        types, and fails on any other pair with an error that names no side.
        A rule with `cast_to` on the key brings both sides to one type before
        rows are paired.

        Raises:
            ConfigError: If a key holds two such types after normalization.
        """
        source = self.source.collect_schema()
        target = self.target.collect_schema()
        mixed = [
            (key, source[key], target[key])
            for key in self.config.primary_keys
            if not pairable(source[key], target[key])
        ]
        if mixed:
            raise mixed_key_types_error(mixed)

    def _normalize_frame(
        self, frame: pl.LazyFrame, other: pl.Schema, *, is_source: bool
    ) -> pl.LazyFrame:
        """Apply stages 1 through 7 of the canonical transform order to one dataset.

        `other` is the other side's schema before normalization, which decides
        whether an explicit sentinel list fits the column on either side.
        """
        schema = frame.collect_schema()
        rules = {
            column: rule
            for column in schema.names()
            if not column.endswith(_ORIGINAL_SUFFIX)
            and not (rule := self._get_effective_rule(column))["ignore"]
        }

        side = "source" if is_source else "target"
        value_exprs: list[pl.Expr] = []
        unparsed: list[pl.Expr] = []
        for column, rule in rules.items():
            expr, applied, is_text = self._normalize_value_expr(
                column, rule, schema[column], other.get(column, schema[column]), is_source=is_source
            )
            if rule["datetime_format"] and is_text:
                fmt = polars_datetime_format(rule["datetime_format"])
                # A value the format does not fit stops the run, as one a `cast_to`
                # cannot convert does. As a NULL, it would match every other such value.
                lenient = expr.str.strptime(pl.Datetime, format=fmt, strict=False)
                unparsed.append((expr.is_not_null() & lenient.is_null()).sum().alias(column))
                expr = expr.str.strptime(pl.Datetime, format=fmt)
                applied = True
            if applied:
                value_exprs.append(expr.alias(column))
        if unparsed:
            self._parse_checks[side] = frame.select(unparsed)
        if value_exprs:
            frame = frame.with_columns(value_exprs)

        temporal = [column for column, rule in rules.items() if rule["timezone"] or rule["cast_to"]]
        if not temporal:
            return frame
        # A second pass, since every expression in one `with_columns` reads the
        # input frame. Stage 6a can turn a String column into a Datetime, so the
        # timezone guard inspects the post-parse schema.
        parsed_schema = frame.collect_schema()
        normalized = frame.with_columns(
            self._normalize_temporal_expr(column, rules[column], parsed_schema[column])
            for column in temporal
        )
        cast = [column for column in temporal if rules[column]["cast_to"]]
        if cast:
            self._cast_checks[side] = frame.select(
                (
                    pl.col(column).is_not_null()
                    & self._normalize_temporal_expr(
                        column, rules[column], parsed_schema[column], strict=False
                    ).is_null()
                ).sum()
                for column in cast
            )
        return normalized

    @contextmanager
    def _unconverted_values(self) -> Generator[None]:
        """Turn a value a `datetime_format` or a `cast_to` cannot read into a `DataIntegrityError`.

        Polars' error quotes the values, and an error reaches logs, CI output, and
        an agent. The `DataIntegrityError` names the column, its format or target
        type, and how many values fail. The counting queries run only once a
        collect has failed, the formats first, since a cast reads what they parsed.

        Raises:
            DataIntegrityError: If a side holds a value its `datetime_format` does
                not fit or its `cast_to` cannot convert.
        """
        try:
            yield
        except pl.exceptions.InvalidOperationError:
            unparsed = {
                side: check.collect().row(0, named=True)
                for side, check in self._parse_checks.items()
            }
            for side, counts in unparsed.items():
                other = unparsed.get("target" if side == "source" else "source", {})
                for column, count in counts.items():
                    if count:
                        fmt = self._get_effective_rule(column)["datetime_format"]
                        # The other side's text all fits: the two sides write two forms.
                        two_forms = other.get(column) == 0
                        raise unparsed_values_error(
                            column, str(fmt), side, count, two_forms=two_forms
                        ) from None
            for side, check in self._cast_checks.items():
                for column, count in check.collect().row(0, named=True).items():
                    if count:
                        target = self._get_effective_rule(column)["cast_to"]
                        raise unconverted_values_error(column, str(target), side, count) from None
            raise

    def _normalize_value_expr(
        self,
        column: str,
        rule: EffectiveRule,
        dtype: pl.DataType,
        other: pl.DataType,
        *,
        is_source: bool,
    ) -> tuple[pl.Expr, bool, bool]:
        """Build stages 1 through 5 for one column: sentinels through zero padding.

        `other` is the type the other side stores the column as. An explicit
        sentinel list that fits neither type raises, and one that fits the other
        side alone is skipped here, as on a text column compared with dates.

        Returns:
            tuple[pl.Expr, bool, bool]: The expression, whether any stage applied,
                and whether the column holds text for `datetime_format` to parse.
        """
        expr = pl.col(column)
        applied = False
        # Deliberately narrower than `is_text_dtype`: `is_in` accepts Categorical
        # and Enum, but the `.str` namespace used below rejects both.
        is_text = isinstance(dtype, pl.String)

        sentinels = usable_sentinels(rule["null_values"], dtype)
        if sentinels:
            # Polars 2.0 no longer coerces `is_in` across numeric types, so a
            # number is compared as Float64, as Polars did before 2.0: a Float64
            # column meets -999, and 0.5 never meets an integer column's 0.
            if dtype.is_numeric():
                found = expr.cast(pl.Float64).is_in([float(value) for value in sentinels])
            else:
                found = expr.is_in(sentinels)
            expr = pl.when(found).then(None).otherwise(expr)
            applied = True
        # Only an explicit rule raises: a global default is expected to span a mixed schema.
        elif (
            rule["null_values"]
            and rule["null_values_explicit"]
            and not usable_sentinels(rule["null_values"], other)
        ):
            raise unusable_sentinel_error(column, dtype, rule["null_values"])

        if is_text:
            expr, text_applied = self._normalize_text_expr(expr, rule, is_source=is_source)
            applied = applied or text_applied

        if rule["pad_zeros"] is not None:
            # Stringify first so a numeric 123 and a text '00123' converge.
            expr = expr.cast(pl.String).str.zfill(rule["pad_zeros"])
            applied = True
            is_text = True

        return expr, applied, is_text

    @staticmethod
    def _normalize_text_expr(
        expr: pl.Expr, rule: EffectiveRule, *, is_source: bool
    ) -> tuple[pl.Expr, bool]:
        """Build stages 2 through 4 for a text column: regex, whitespace, case, value map."""
        applied = False
        if rule["regex_replace"]:
            for pattern, replacement in rule["regex_replace"].items():
                expr = expr.str.replace_all(pattern, replacement)
            applied = True

        mode = rule["whitespace"]
        if mode == "left":
            expr = expr.str.strip_chars_start()
            applied = True
        elif mode == "right":
            expr = expr.str.strip_chars_end()
            applied = True
        elif mode == "both":
            expr = expr.str.strip_chars()
            applied = True

        if rule["case_insensitive"]:
            expr = expr.str.to_lowercase()
            applied = True

        if is_source and rule["value_map"]:
            expr = expr.replace(rule["value_map"])
            applied = True

        return expr, applied

    def _normalize_temporal_expr(
        self, column: str, rule: EffectiveRule, dtype: pl.DataType, *, strict: bool = True
    ) -> pl.Expr:
        """Build stages 6b and 7 for one column: timezone conversion, then cast.

        With `strict` off, a value the cast cannot convert becomes null.
        """
        expr = pl.col(column)
        if rule["timezone"]:
            expr = self._convert_time_zone(column, expr, dtype, rule["timezone"])
        if rule["cast_to"]:
            target = rule["cast_to"]
            if target in UNCASTABLE.get(type(dtype), frozenset()):
                raise uncastable_error(column, target, dtype)
            expr = cast_expr(expr, dtype, CAST_TARGETS[target], strict=strict)
        return expr.alias(column)

    def _convert_time_zone(
        self, column: str, expr: pl.Expr, dtype: pl.DataType, zone: str
    ) -> pl.Expr:
        """Convert a timezone-aware column to `zone`, refusing to guess for naive data."""
        # `convert_time_zone` treats a naive timestamp as UTC instead of refusing it.
        reject_unzoned_timezone(column, dtype, zone)
        try:
            return expr.dt.convert_time_zone(zone)
        except pl.exceptions.ComputeError as exc:
            raise ConfigError(f"Column '{column}' sets an unusable timezone. {exc}") from exc

    @contextmanager
    def _unread_values(self) -> Generator[None]:
        """Turn a value a JSON Lines file's own types cannot hold into a `ConnectorError`.

        A JSON Lines scan parses a value only as the comparison collects it,
        where Polars' error quotes the value and names no file. The file is
        read through again only once a collect has failed.

        Raises:
            ConnectorError: If a side the run loaded is a JSON Lines file that
                does not read through.
        """
        try:
            yield
        except pl.exceptions.PolarsError:
            for config in self._loaded:
                failure = reread_failure(config)
                if failure is not None:
                    raise failure from None
            raise

    def _build_match_expr(self, col_name: str, rule: EffectiveRule, dtype: pl.DataType) -> pl.Expr:
        """Build stages 8 and 9 of the transform order: comparison and null equality.

        Two sides of different types match under `strict_types` only where both
        are NULL. Otherwise two numeric types compare by value, exactly, and any
        other pair through a soft cast: the target converts to the source's
        type, and a value counts only when it converts back to itself, so no
        conversion hides a difference. Text also matches a timestamp with no
        zone, or a time of day, as the text that writes it, which
        `written_match` defines, and bytes as its own bytes. A list, an
        array, or a struct follows the same rules value by value, through
        `nested_match`.

        Raises:
            ConfigError: If one side's timestamps carry a timezone and the other
                side's carry none, which a conversion would read as UTC.
        """
        src = pl.col(f"{col_name}_source")
        tgt = pl.col(f"{col_name}_target")
        tgt_dtype = self.target.collect_schema()[col_name]
        # The target as it is compared, and its type, once any soft cast below applies.
        compared = tgt
        compared_dtype = tgt_dtype
        lossless: pl.Expr | None = None

        numbers = dtype.is_numeric() and tgt_dtype.is_numeric()
        similar = similarity_test(rule) if isinstance(dtype, pl.String) else None
        if dtype != tgt_dtype:
            if self.config.strict_types:
                return null_equality(pl.lit(False), src, tgt, rule)
            # Numbers skip the cast, which would truncate a Float64 `10.7` to an Int64 `10`.
            if not numbers:
                reject_zone_guess(col_name, dtype, tgt_dtype)
                if dtype.is_nested() or tgt_dtype.is_nested():
                    inside = nested_match(src, tgt, dtype, tgt_dtype)
                    return null_equality(inside, src, tgt, rule)
                # Text compares with bytes as bytes, unless a similarity limit scores it as text.
                fixed = bytes_match(src, tgt, dtype, tgt_dtype) if similar is None else None
                cast = soft_cast(tgt, tgt_dtype, dtype)
                if fixed is not None or cast is None:
                    # With no conversion, only text that writes the other side's value matches.
                    written = written_match(src, tgt, dtype, tgt_dtype)
                    return null_equality(written if fixed is None else fixed, src, tgt, rule)
                compared, lossless = cast
                compared_dtype = dtype

        if dtype.is_numeric() and (rule["abs_tol"] != 0.0 or rule["rel_tol"] != 0.0):
            val_match = tolerance_match(src, compared, rule, dtype, compared_dtype)
        elif similar is not None:
            # Equal text matches outright, so only a differing pair is scored.
            val_match = (src == compared) | similarity_expr(src, compared, similar)
        elif numbers and dtype != tgt_dtype:
            val_match = exact_match(src, tgt, dtype, tgt_dtype)
        else:
            # Polars calls 0.0 and -0.0 equal, and a conversion tells the two apart.
            val_match = src == compared if lossless is None else same_value(src, compared, dtype)
        if lossless is not None:
            val_match = (val_match & lossless) | written_match(src, tgt, dtype, tgt_dtype)
        # The target as stored: a value the cast turned into null is not a NULL.
        return null_equality(val_match, src, tgt, rule)

    def _align_structure(self) -> None:
        """Perform structural normalization to reconcile asymmetrical schemas."""
        if self.config.normalize_column_names:
            self.source = normalize_header_names(self.source)
            self.target = normalize_header_names(self.target)
        self._scope = column_scope(
            self.config.rules,
            self.source.collect_schema().names(),
            self.target.collect_schema().names(),
        )
        self.source, self.target = drop_and_rename(self.config.rules, self.source, self.target)

    def _validate_schema(self) -> None:
        """Enforce the configured `SchemaMode` before comparison."""
        check_schema(self.config, self.source, self.target, self._sides)

    def run(self, *, baseline: Baseline | None = None) -> DiffResult:
        """Compare the two datasets and return the result.

        The comparison stays lazy until it collects the joins, which hold their rows
        in memory, so the memory a run needs grows with the rows on each side. A run
        takes these steps, in order:

        1. Align the columns: apply renames, drop ignored columns, and treat the
           target as the authoritative schema.
        2. Check that the primary keys exist and that `schema_mode` holds.
        3. Apply stages 1 to 7 of the `DiffRule` transform order to each side, and
           build each column's stage 8 and 9 comparison, so a rule the run cannot
           honor fails before any rows move.
        4. Check that the normalized primary keys are unique on each side.
        5. Find the added, removed, and changed rows, leave out the drift
           `baseline` accepts, and count the mismatches.
        6. Write the artifacts, when `output_path` is set.

        A rule that names a column another rule governs, and a setting the
        column's types skip, such as a tolerance on dates, do nothing. The run
        says so in a warning on the `veridelta.engine` logger, which
        `veridelta run` prints on stderr, as `check_configs` does in a finding.

        Args:
            baseline (Baseline | None): Drift to accept: rows by kind and key, and
                changed columns by row. The counts, the verdict, the artifacts,
                and the reports leave it out, and `accepted_count` counts it.

        Returns:
            DiffResult: Counts, column-level drift, and the differing rows.

        Raises:
            ConfigError: If a primary key is missing or holds two types a join
                cannot pair, `schema_mode` is violated, a similarity limit needs
                the missing `fuzzy` extra, or the artifact format has no writer.
            DataIntegrityError: If either dataset repeats a normalized primary key,
                or holds a value its `cast_to` cannot convert or its
                `datetime_format` does not fit.

        Examples:
            >>> import polars as pl
            >>> from veridelta.models import DiffConfig
            >>> source = pl.LazyFrame({"id": [1, 2, 3], "amount": [10.0, 20.0, 30.0]})
            >>> target = pl.LazyFrame({"id": [2, 3, 4], "amount": [20.0, 31.0, 40.0]})
            >>> result = DiffEngine(DiffConfig(primary_keys=["id"]), source, target).run()
            >>> result.summary.added_count, result.summary.removed_count
            (1, 1)
            >>> result.summary.column_mismatches
            {'amount': 1}
        """
        compared_columns, match_expressions = self._plan()
        # A run returns no findings, so a rule or a setting it skips goes to the log.
        for _path, message in (*shadowed_rules(self.config.rules), *self._skipped_settings):
            logger.warning("%s", message)

        with self._unread_values(), self._unconverted_values():
            # Runs after normalization: case folding or sentinel coercion on a key
            # column can collapse distinct rows into duplicates, and that must fail
            # here rather than silently exploding the joins below.
            self._check_uniqueness()

            # Each join keeps its left side's order, so the rows come back as their
            # side holds them on every Polars. Before 2.0 that order was incidental.
            keys = self.config.primary_keys
            added_df = self._without_originals(
                self.target.join(self.source, on=keys, how="anti", maintain_order="left").collect()
            )
            removed_df = self._without_originals(
                self.source.join(self.target, on=keys, how="anti", maintain_order="left").collect()
            )
            changed_df, self._forgiven_counts = self._collect_changed_rows(
                compared_columns, match_expressions
            )
            if baseline is None:
                return self._build_result(added_df, removed_df, changed_df, compared_columns)
            kept = accept_baseline(
                baseline, list(keys), (added_df, removed_df, changed_df), compared_columns
            )
            return self._build_result(
                kept.added, kept.removed, kept.changed, compared_columns, kept.rows, kept.accepted
            )

    def _plan(self) -> tuple[list[str], list[pl.Expr]]:
        """Align, validate, and normalize both frames, then build the comparisons."""
        refuse_unread_patterns(self.config)
        self._align_structure()
        self._refuse_reserved_names()
        self._validate_schema()
        source, target = self.source.collect_schema(), self.target.collect_schema()
        self._skipped_settings = skipped_settings(
            self.config,
            (
                (column, dtype, target[column])
                for column, dtype in source.items()
                if column in target
            ),
            why_text=self._why_text,
            why_dates=self._why_dates,
        )
        self._counted_columns = self._keep_original_values()
        self._normalize_sides()
        compared, expressions = self._match_expressions()
        refuse_nothing_compared(compared, self._scope, self._sides)
        return compared, expressions

    def _refuse_reserved_names(self) -> None:
        """Refuse a column whose name ends in the suffix of the columns this engine adds.

        `_keep_original_values` names each hash column with `_ORIGINAL_SUFFIX`,
        and the comparison leaves every such column out. A stored column of
        that name would be left out with it, and listed nowhere.

        Raises:
            ConfigError: If either side holds such a column that no rule ignores.
        """
        names = [*self.source.collect_schema().names(), *self.target.collect_schema().names()]
        reserved = list(dict.fromkeys(name for name in names if name.endswith(_ORIGINAL_SUFFIX)))
        if reserved:
            raise ConfigError(
                f"Column {quoted_list(reserved)} ends in '{_ORIGINAL_SUFFIX}', which names the "
                "columns the comparison adds for itself, so it would not be compared. Rename "
                "it where it is stored, or leave it out with a rule that sets ignore: true."
            )

    def _keep_original_values(self) -> list[str]:
        """Hash each original value a rule rewrites, when counts are asked for.

        A column whose rules only change the comparison, such as a tolerance,
        compares its originals already, so it needs nothing. A column whose
        rules rewrite values carries a 64-bit hash of each original under
        `_ORIGINAL_SUFFIX`, 8 bytes rather than the value, so a value the rules
        made match can be told from one that was equal all along. Measured on
        3 million rows, this cut the cost of counting from about 45% of a run to
        about 5% for tolerances, and to about 13 to 19% for case-insensitive text.

        Returns:
            list[str]: The columns whose forgiven values the run counts.
        """
        self._rewritten_columns = []
        if not self.config.count_forgiven_values:
            return []
        source_schema = self.source.collect_schema()
        target_schema = self.target.collect_schema()
        keys = set(self.config.primary_keys)
        candidates = [
            column
            for column in source_schema.names()
            if column in target_schema
            and column not in keys
            and not self._get_effective_rule(column)["ignore"]
        ]
        summaries = [rules for rules in rules_applied(self.config, candidates) if has_rule(rules)]
        self._rewritten_columns = [rules.column for rules in summaries if rewrites_values(rules)]
        hashes = [
            _original_hash(column, source_schema[column] != target_schema[column])
            for column in self._rewritten_columns
        ]
        if hashes:
            self.source = self.source.with_columns(hashes)
            self.target = self.target.with_columns(hashes)
        return [rules.column for rules in summaries]

    def _without_originals(self, frame: pl.DataFrame) -> pl.DataFrame:
        """Drop the copies `_keep_original_values` added, so no result frame shows them."""
        return frame.drop(
            [column + _ORIGINAL_SUFFIX for column in self._rewritten_columns], strict=False
        )

    def _match_expressions(self) -> tuple[list[str], list[pl.Expr]]:
        """Build one boolean match expression per compared column."""
        # Re-read the schema here: normalization may have retyped columns.
        source_schema = self.source.collect_schema()
        target_columns = set(self.target.collect_schema().names())
        keys = set(self.config.primary_keys)

        compared: list[str] = []
        expressions: list[pl.Expr] = []
        for column in source_schema.names():
            if column in keys or column not in target_columns or column.endswith(_ORIGINAL_SUFFIX):
                continue
            rule = self._get_effective_rule(column)
            if rule["ignore"]:
                continue
            expr = self._build_match_expr(column, rule, source_schema[column])
            compared.append(column)
            expressions.append(expr.alias(f"{column}_is_match"))
        return compared, expressions

    def _collect_changed_rows(
        self, compared_columns: list[str], match_expressions: list[pl.Expr]
    ) -> tuple[pl.DataFrame, dict[str, int]]:
        """Inner-join both sides, keep the rows where any compared column differs, and count.

        With `count_forgiven_values`, one more query over the same join counts,
        per ruled column, the matches whose original values differ. Both run in
        one `collect_all`, so Polars joins once.

        Returns:
            tuple[pl.DataFrame, dict[str, int]]: The changed rows, and the
                forgiven values by column, empty when nothing was counted.
        """
        if not match_expressions:
            return pl.DataFrame(), {}

        keys = self.config.primary_keys
        source = self.source.rename(lambda col: col if col in keys else f"{col}_source")
        target = self.target.rename(lambda col: col if col in keys else f"{col}_target")
        matched = source.join(target, on=keys, how="inner", maintain_order="left").with_columns(
            match_expressions
        )
        originals = [
            f"{column}{_ORIGINAL_SUFFIX}{side}"
            for column in self._rewritten_columns
            for side in ("_source", "_target")
        ]
        all_matched = pl.all_horizontal([f"{col}_is_match" for col in compared_columns])
        changed_lazy = matched.filter(~all_matched).drop(originals)
        counted = [column for column in self._counted_columns if column in compared_columns]
        if not counted:
            return changed_lazy.collect(), {}
        schema = matched.collect_schema()
        forgiven_lazy = matched.select(
            (
                pl.col(f"{column}_is_match")
                & _originals_differ(column, schema, hashed=column in self._rewritten_columns)
            )
            .sum()
            .alias(column)
            for column in counted
        )
        changed_df, forgiven_df = pl.collect_all([changed_lazy, forgiven_lazy])
        return changed_df, {column: int(forgiven_df[column][0]) for column in counted}

    def _build_result(
        self,
        added_df: pl.DataFrame,
        removed_df: pl.DataFrame,
        changed_df: pl.DataFrame,
        compared_columns: list[str],
        accepted_count: int = 0,
        accepted: Baseline | None = None,
    ) -> DiffResult:
        """Count totals, apply the threshold, export artifacts, and assemble the result."""
        column_mismatches = local_column_mismatches(changed_df, compared_columns)

        # Count rows, as the warehouse's COUNT(*) does. Counting a key column
        # would skip rows whose key is null, which still count as removed or
        # added and so belong in the threshold's denominator.
        src_total = self.source.select(pl.len()).collect().item()
        tgt_total = self.target.select(pl.len()).collect().item()

        artifacts_written = export_artifacts(
            {"added_rows": added_df, "removed_rows": removed_df, "changed_rows": changed_df},
            self.config.output_path,
            self.config.output_format,
        )
        return DiffResult(
            summary=build_summary(
                self.config,
                changed_df,
                added_df,
                removed_df,
                src_total,
                tgt_total,
                column_mismatches,
                artifacts_written,
                accepted_count,
                compared_columns=compared_columns,
                scope=self._scope,
            ),
            added=added_df,
            removed=removed_df,
            changed=changed_df,
            primary_keys=tuple(self.config.primary_keys),
            compared_columns=tuple(compared_columns),
            accepted=accepted,
            rules_applied=rules_applied(self.config, compared_columns, self._forgiven_counts),
        )
