# Copyright 2026 The Veridelta Contributors
# SPDX-License-Identifier: Apache-2.0

"""Live checks of Postgres pushdown that only a real server can answer.

The parity suite runs the compiled statements against Postgres through the
harness. These tests go through `DiffEngine.run_from_configs`, as `veridelta
run` does, so the routing that opens a pushdown session is exercised too. They
run under `make postgres`, which sets `VERIDELTA_PARITY_BACKEND=postgres`.
"""

import logging
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from decimal import Decimal
from urllib.parse import quote

import polars as pl
import psycopg
import pytest
from psycopg import sql

from tests.integration.duckdb_harness import PARITY_BACKEND
from tests.integration.postgres_harness import database_source, loaded_tables
from veridelta.engine import DiffEngine, LoaderFactory
from veridelta.exceptions import ConnectorError, DataIntegrityError
from veridelta.models import CastTarget, DatabaseConfig, DiffConfig, DiffResult, DiffRule

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        PARITY_BACKEND != "postgres", reason="Needs a live Postgres; run make postgres."
    ),
]


def _both_settings(
    config: DiffConfig, source: pl.DataFrame, target: pl.DataFrame
) -> tuple[DiffResult, DiffResult]:
    """Compare two loaded tables with `pushdown` on, then off.

    Returns:
        tuple[DiffResult, DiffResult]: The pushdown result, then the local one.
    """
    with loaded_tables(source, target) as (source_table, target_table):
        pushdown = DiffEngine.run_from_configs(
            config,
            database_source(source_table, pushdown=True),
            database_source(target_table, pushdown=True),
        )
        local = DiffEngine.run_from_configs(
            config, database_source(source_table), database_source(target_table)
        )
    return pushdown, local


_Table = tuple[str, str]
"""A table's column definitions and its rows, both written as Postgres SQL."""


@contextmanager
def _typed_tables(source: _Table, target: _Table) -> Iterator[tuple[str, str]]:
    """Create two tables of the column types given and drop them afterwards.

    The harness loads a frame into the nearest Postgres type, so a `citext`,
    a `character(n)`, or a collation needs its own definition.

    Args:
        source (_Table): The source table's columns and rows.
        target (_Table): The target table's columns and rows.

    Yields:
        tuple[str, str]: The source and target table names.
    """
    stem = f"vd_{uuid.uuid4().hex}"
    names = (f"{stem}_source", f"{stem}_target")
    uri = database_source(names[0]).uri
    with psycopg.connect(uri, autocommit=True) as connection:
        try:
            for name, (columns, rows) in zip(names, (source, target), strict=True):
                table = sql.Identifier(name)
                # The definitions are this module's own constants, never a value under test.
                connection.execute(sql.SQL("CREATE TABLE {} ({})").format(table, sql.SQL(columns)))
                connection.execute(sql.SQL("INSERT INTO {} VALUES {}").format(table, sql.SQL(rows)))
            yield names
        finally:
            for name in names:
                connection.execute(sql.SQL("DROP TABLE IF EXISTS {}").format(sql.Identifier(name)))


def _in_session(source: DatabaseConfig, options: str) -> DatabaseConfig:
    """Return a source whose every connection opens with the session settings given.

    A role or a database sets such a default for a whole server. The `options`
    parameter of the URI sets it for one connection, so no test changes the
    server the others share.
    """
    joiner = "&" if "?" in source.uri else "?"
    return source.model_copy(update={"uri": f"{source.uri}{joiner}options={quote(options)}"})


def _typed_settings(
    config: DiffConfig, source: _Table, target: _Table, *, options: str | None = None
) -> tuple[DiffResult, DiffResult]:
    """Compare two tables of the column types given with `pushdown` on, then off.

    Args:
        config (DiffConfig): The comparison.
        source (_Table): The source table's columns and rows.
        target (_Table): The target table's columns and rows.
        options (str | None): Session settings every connection opens with,
            as `-c name=value` pairs.

    Returns:
        tuple[DiffResult, DiffResult]: The pushdown result, then the local one.
    """
    with _typed_tables(source, target) as names:
        results: list[DiffResult] = []
        for pushdown in (True, False):
            sides = [database_source(name, pushdown=pushdown) for name in names]
            if options is not None:
                sides = [_in_session(side, options) for side in sides]
            results.append(DiffEngine.run_from_configs(config, sides[0], sides[1]))
    return results[0], results[1]


def _counts(result: DiffResult) -> tuple[int, int, int, dict[str, int]]:
    """Return a result's added, removed, and changed rows, and its mismatches by column."""
    summary = result.summary
    return (
        summary.added_count,
        summary.removed_count,
        summary.changed_count,
        dict(summary.column_mismatches),
    )


@pytest.fixture(scope="module")
def _text_types() -> None:
    """Create the `citext` extension and a collation that ignores case, or skip without them."""
    uri = database_source("unused").uri
    try:
        with psycopg.connect(uri, autocommit=True) as connection:
            connection.execute("CREATE EXTENSION IF NOT EXISTS citext")
            connection.execute(
                "CREATE COLLATION IF NOT EXISTS veridelta_ignores_case "
                "(provider = icu, locale = 'und-u-ks-level2', deterministic = false)"
            )
    except (
        psycopg.errors.FeatureNotSupported,
        psycopg.errors.InsufficientPrivilege,
        psycopg.errors.UndefinedFile,
    ) as exc:
        pytest.skip(f"This server has no citext or no ICU collation: {exc}")


@pytest.mark.usefixtures("_text_types")
class TestPostgresExactText:
    """Validate that text compares character for character, whatever its type or collation.

    Postgres compares a `citext` without case, a `character(n)` without its
    padding, a `jsonb` by its parsed value, and text under a nondeterministic
    collation by that collation's rules. A local run reads each as plain text.
    """

    @pytest.mark.parametrize(
        ("source", "target", "expected"),
        [
            pytest.param(
                ("id int, v citext", "(1, 'ABC')"),
                ("id int, v citext", "(1, 'abc')"),
                (0, 0, 1, {"v": 1}),
                id="citext-value",
            ),
            pytest.param(
                ("id citext, v int", "('A', 1)"),
                ("id citext, v int", "('a', 2)"),
                (1, 1, 0, {}),
                id="citext-key",
            ),
            pytest.param(
                ('id int, v text COLLATE "veridelta_ignores_case"', "(1, 'ABC')"),
                ('id int, v text COLLATE "veridelta_ignores_case"', "(1, 'abc')"),
                (0, 0, 1, {"v": 1}),
                id="collation-value",
            ),
            pytest.param(
                ('id text COLLATE "veridelta_ignores_case", v int', "('A', 1)"),
                ('id text COLLATE "veridelta_ignores_case", v int', "('a', 2)"),
                (1, 1, 0, {}),
                id="collation-key",
            ),
            pytest.param(
                ("id int, v jsonb", """(1, '{"a": 1.0}')"""),
                ("id int, v jsonb", """(1, '{"a": 1}')"""),
                (0, 0, 1, {"v": 1}),
                id="jsonb-number-written-two-ways",
            ),
            pytest.param(
                ("id int, v jsonb", """(1, '{"a": 1, "b": 2}')"""),
                ("id int, v jsonb", """(1, '{"b": 2, "a": 1}')"""),
                (0, 0, 0, {}),
                id="jsonb-keys-in-another-order",
            ),
            pytest.param(
                ("id int, v text", "(1, NULL), (2, NULL)"),
                ("id int, v text", "(1, ''), (2, NULL)"),
                (0, 0, 1, {"v": 1}),
                id="null-is-not-empty-text",
            ),
        ],
    )
    def test_it_reaches_the_local_verdict(
        self, source: _Table, target: _Table, expected: tuple[int, int, int, dict[str, int]]
    ) -> None:
        """Ensure each type's own equality gives way to the text a local run reads."""
        pushdown, local = _typed_settings(DiffConfig(primary_keys=["id"]), source, target)

        assert _counts(pushdown) == _counts(local) == expected

    @pytest.mark.parametrize(
        ("source", "target", "expected"),
        [
            pytest.param(
                ("id int, v char(5)", "(1, 'a')"),
                ("id int, v char(10)", "(1, 'a')"),
                (0, 0, 1, {"v": 1}),
                id="two-widths",
            ),
            pytest.param(
                ("id int, v char(5)", "(1, 'a')"),
                ("id int, v varchar(10)", "(1, 'a')"),
                (0, 0, 1, {"v": 1}),
                id="padded-against-unpadded",
            ),
            pytest.param(
                ("id int, v varchar(10)", "(1, 'a  ')"),
                ("id int, v char(5)", "(1, 'a')"),
                (0, 0, 1, {"v": 1}),
                id="trailing-spaces-against-padding",
            ),
            pytest.param(
                ("id int, v char(5)", "(1, 'a'), (2, NULL)"),
                ("id int, v char(5)", "(1, 'a'), (2, NULL)"),
                (0, 0, 0, {}),
                id="one-width",
            ),
            pytest.param(
                ("id char(5), v int", "('a', 1)"),
                ("id varchar(5), v int", "('a', 2)"),
                (1, 1, 0, {}),
                id="padded-key-against-unpadded-key",
            ),
        ],
    )
    def test_the_padding_of_a_character_column_counts(
        self, source: _Table, target: _Table, expected: tuple[int, int, int, dict[str, int]]
    ) -> None:
        """Ensure `character(n)` compares with its padding on both paths.

        ConnectorX reads `'a'` in a `character(5)` column as `'a    '`, and
        Postgres' own `=` ignores the padding. Both paths count it, so a
        `character(5)` against a `varchar` differs until a rule forgives it.
        """
        pushdown, local = _typed_settings(DiffConfig(primary_keys=["id"]), source, target)

        assert _counts(pushdown) == _counts(local) == expected

    def test_whitespace_mode_forgives_the_padding_on_both_paths(self) -> None:
        """Ensure `whitespace_mode: right` matches a padded value with an unpadded one."""
        config = DiffConfig(
            primary_keys=["id"], rules=[DiffRule(column_names=["v"], whitespace_mode="right")]
        )

        pushdown, local = _typed_settings(
            config,
            ("id int, v char(5)", "(1, 'a'), (2, 'b')"),
            ("id int, v varchar(10)", "(1, 'a'), (2, 'c')"),
        )

        assert _counts(pushdown) == _counts(local) == (0, 0, 1, {"v": 1})

    def test_repeated_keys_are_counted_exactly(self) -> None:
        """Ensure the keys `A` and `a` in one `citext` column are two keys, as locally."""
        pushdown, local = _typed_settings(
            DiffConfig(primary_keys=["id"]),
            ("id citext, v int", "('A', 1), ('a', 2)"),
            ("id citext, v int", "('A', 1), ('a', 3)"),
        )

        assert _counts(pushdown) == _counts(local) == (0, 0, 1, {"v": 1})

    def test_a_json_column_compares_as_its_stored_text(self) -> None:
        """Ensure pushdown reports the spacing and key order of a `json` document.

        ConnectorX parses a `json` value and writes it again, keys sorted and
        spaces dropped, so a local run forgives both. Pushdown compares what
        is stored, which the pushdown guide lists as a difference.
        """
        pushdown, local = _typed_settings(
            DiffConfig(primary_keys=["id"]),
            ("id int, v json", """(1, '{"a":1, "b":2}'), (2, '{"a":1}'), (3, '{"a":1}')"""),
            ("id int, v json", """(1, '{"b":2,"a":1}'), (2, '{"a": 1}'), (3, '{"a":1}')"""),
        )

        assert _counts(local) == (0, 0, 0, {})
        assert _counts(pushdown) == (0, 0, 2, {"v": 2})

    def test_text_rules_run_on_a_column_under_a_nondeterministic_collation(self) -> None:
        """Ensure a regular expression, which refuses such a collation, reads the column."""
        config = DiffConfig(
            primary_keys=["id"],
            rules=[
                DiffRule(
                    column_names=["v"],
                    regex_replace={"-": ""},
                    null_values=["n/a"],
                    case_insensitive=True,
                )
            ],
        )

        pushdown, local = _typed_settings(
            config,
            ('id int, v text COLLATE "veridelta_ignores_case"', "(1, 'A-B'), (2, 'N/A')"),
            ('id int, v text COLLATE "veridelta_ignores_case"', "(1, 'ab'), (2, NULL)"),
        )

        assert _counts(pushdown) == _counts(local) == (0, 0, 1, {"v": 1})


class TestPostgresTextCasts:
    """Validate the text Postgres holds not to convert, though a local cast reads it."""

    @pytest.mark.parametrize("value", ["2e308", "-1e999", "1e-320"])
    def test_a_float_beyond_what_postgres_reads_stops_the_run(self, value: str) -> None:
        """Ensure text past a float's range is counted, where Postgres' own cast would fail.

        Polars reads such text as infinity or as zero. Postgres refuses it, so
        the statement would fail with the value in its message. The pushdown
        guide lists the difference.
        """
        frame = pl.DataFrame({"id": [1, 2], "v": ["1.5", value]})
        config = DiffConfig(
            primary_keys=["id"], rules=[DiffRule(column_names=["v"], cast_to="Float64")]
        )

        with loaded_tables(frame, frame) as (source_table, target_table):
            local = DiffEngine.run_from_configs(
                config, database_source(source_table), database_source(target_table)
            )
            with pytest.raises(
                DataIntegrityError, match="1 value does not convert to it in the source"
            ):
                DiffEngine.run_from_configs(
                    config,
                    database_source(source_table, pushdown=True),
                    database_source(target_table, pushdown=True),
                )

        assert local.summary.is_match is True


_NEW_YORK = "-c TimeZone=America/New_York"


class TestPostgresSessionSettings:
    """Validate that a session default of the role or the database changes no verdict.

    Each statement opens its own connection, which takes the defaults a role
    or a database sets. Before the change, a time zone other than UTC moved the
    day a `timestamptz` falls on, so a pair matched in place that a local run
    reports, and `extra_float_digits` at 0 wrote `0.1 + 0.2` as `0.3`.
    """

    @pytest.mark.parametrize(
        ("source", "target", "cast_to", "expected"),
        [
            pytest.param(
                ("id int, v timestamptz", "(1, '2024-01-05 02:00:00+00')"),
                ("id int, v timestamptz", "(1, '2024-01-04 23:00:00+00')"),
                "Date",
                (0, 0, 1, {"v": 1}),
                id="two-days-in-utc-that-are-one-day-in-new-york",
            ),
            pytest.param(
                ("id int, v timestamptz", "(1, '2024-01-05 02:00:00+00')"),
                ("id int, v timestamp", "(1, '2024-01-05 02:00:00')"),
                "Datetime",
                (0, 0, 0, {}),
                id="a-zone-against-none",
            ),
            pytest.param(
                ("id int, v text", "(1, '2024-01-05T02:00:00')"),
                ("id int, v timestamptz", "(1, '2024-01-05 02:00:00+00')"),
                "Datetime",
                (0, 0, 0, {}),
                id="text-against-a-zone",
            ),
            pytest.param(
                ("id int, v timestamptz", "(1, '2024-11-03 05:30:00+00')"),
                ("id int, v timestamptz", "(1, '2024-11-03 06:30:00+00')"),
                "Datetime",
                (0, 0, 1, {"v": 1}),
                id="one-hour-that-new-york-repeats",
            ),
            pytest.param(
                ("id int, v timestamptz", "(1, '2024-11-03 05:30:00+00')"),
                ("id int, v timestamptz", "(1, '2024-11-03 06:30:00+00')"),
                "String",
                (0, 0, 1, {"v": 1}),
                id="that-hour-written-as-text",
            ),
            pytest.param(
                ("id int, v timestamptz", "(1, '2024-01-05 02:00:00+00')"),
                ("id int, v timestamptz", "(1, '2024-01-04 21:00:00-05')"),
                "String",
                (0, 0, 0, {}),
                id="one-moment-written-as-text",
            ),
        ],
    )
    def test_a_time_zone_other_than_utc_reaches_the_local_verdict(
        self, source: _Table, target: _Table, cast_to: CastTarget, expected: object
    ) -> None:
        """Ensure a cast of a `timestamptz` reads UTC whatever zone the session is in."""
        config = DiffConfig(
            primary_keys=["id"], rules=[DiffRule(column_names=["v"], cast_to=cast_to)]
        )

        pushdown, local = _typed_settings(config, source, target, options=_NEW_YORK)

        assert _counts(local) == expected
        assert _counts(pushdown) == expected

    @pytest.mark.parametrize(
        "rule",
        [
            pytest.param(DiffRule(column_names=["v"], cast_to="String"), id="cast-to-text"),
            pytest.param(DiffRule(column_names=["v"], pad_zeros=3), id="padded"),
            pytest.param(DiffRule(column_names=["v"]), id="no-rule-that-writes-text"),
        ],
    )
    def test_a_session_that_rounds_floats_as_text_is_refused(self, rule: DiffRule) -> None:
        """Ensure `0.1 + 0.2` never matches `0.3` because the session wrote both as `0.3`."""
        config = DiffConfig(primary_keys=["id"], rules=[rule])
        table = ("id int, v float8", "(1, 0.1::float8 + 0.2::float8)")

        with (
            _typed_tables(table, ("id int, v float8", "(1, 0.3)")) as names,
            pytest.raises(ConnectorError, match="extra_float_digits is 0 on Postgres"),
        ):
            DiffEngine.run_from_configs(
                config,
                *(
                    _in_session(database_source(name, pushdown=True), "-c extra_float_digits=0")
                    for name in names
                ),
            )

    def test_a_session_that_writes_dates_in_another_style_is_refused(self) -> None:
        """Ensure a date cast to text never reads `05.01.2024` beside a local `2024-01-05`."""
        config = DiffConfig(
            primary_keys=["id"], rules=[DiffRule(column_names=["v"], cast_to="String")]
        )
        source = ("id int, v date", "(1, '2024-01-05')")

        with (
            _typed_tables(source, ("id int, v text", "(1, '2024-01-05')")) as names,
            pytest.raises(ConnectorError, match="DateStyle is not ISO on Postgres"),
        ):
            DiffEngine.run_from_configs(
                config,
                *(
                    _in_session(database_source(name, pushdown=True), "-c DateStyle=German")
                    for name in names
                ),
            )


class TestPostgresErrors:
    """Validate what a run reports when Postgres or ConnectorX stops it."""

    def test_a_failed_statement_quotes_no_cell(self, caplog: pytest.LogCaptureFixture) -> None:
        """Ensure a cell Postgres quotes in its own error reaches no error and no shared log.

        The cast sits in a view, where no rule can count its values first.
        Postgres names the value, as in `invalid input syntax for type bigint`,
        and the error passed it on to stderr and to the `--json` error.
        """
        raw = ("id int, ssn text", "(1, 'cell-078-05-1120')")
        with _typed_tables(raw, ("id int, ssn bigint", "(1, 78051120)")) as (source, target):
            view = f"{source}_view"
            uri = database_source(source).uri
            with psycopg.connect(uri, autocommit=True) as connection:
                connection.execute(
                    sql.SQL("CREATE VIEW {} AS SELECT id, ssn::bigint AS ssn FROM {}").format(
                        sql.Identifier(view), sql.Identifier(source)
                    )
                )
                try:
                    with (
                        caplog.at_level(logging.DEBUG, logger="veridelta"),
                        pytest.raises(ConnectorError) as stopped,
                    ):
                        DiffEngine.run_from_configs(
                            DiffConfig(primary_keys=["id"]),
                            database_source(view, pushdown=True),
                            database_source(target, pushdown=True),
                        )
                finally:
                    connection.execute(
                        sql.SQL("DROP VIEW IF EXISTS {}").format(sql.Identifier(view))
                    )

        message = str(stopped.value)
        assert message.startswith("Postgres ")
        assert "so this error leaves it out" in message
        assert "cell-078-05-1120" not in message
        shared = [r.getMessage() for r in caplog.records if r.levelno > logging.DEBUG]
        assert not any("cell-078-05-1120" in line for line in shared)
        debug = [r.getMessage() for r in caplog.records if r.levelno == logging.DEBUG]
        assert any("cell-078-05-1120" in line for line in debug)

    @pytest.mark.parametrize("pushdown", [True, False], ids=["pushdown", "local"])
    @pytest.mark.parametrize("column", ["span interval", "price money"], ids=["interval", "money"])
    def test_a_column_type_connectorx_stops_on_is_a_connector_error(
        self, column: str, pushdown: bool
    ) -> None:
        """Ensure a panic in ConnectorX ends as a connector error on either path.

        A panic is no `Exception`, so `veridelta run` ended with a traceback
        and exit code 1, the code for drift.
        """
        table = (f"id int, {column}", "(1, NULL)")

        with (
            _typed_tables(table, table) as names,
            pytest.raises(ConnectorError, match="ConnectorX stops this way on a column type"),
        ):
            DiffEngine.run_from_configs(
                DiffConfig(primary_keys=["id"]),
                *(database_source(name, pushdown=pushdown) for name in names),
            )


class TestPostgresPushdownRouting:
    """Validate that two opted-in Postgres tables are compared inside Postgres."""

    def test_it_agrees_with_reading_the_same_tables(self, caplog: pytest.LogCaptureFixture) -> None:
        """Ensure `pushdown: true` runs in Postgres and reaches the local verdict."""
        source = pl.DataFrame({"id": [1, 2, 3], "amount": [10.0, 20.0, 30.0]})
        target = pl.DataFrame({"id": [2, 3, 4], "amount": [20.0, 31.0, 40.0]})

        with caplog.at_level(logging.INFO, logger="veridelta.connectors.database"):
            pushdown, local = _both_settings(DiffConfig(primary_keys=["id"]), source, target)

        assert "Ran Postgres mismatch statement" in caplog.text
        assert (pushdown.summary.added_count, local.summary.added_count) == (1, 1)
        assert (pushdown.summary.removed_count, local.summary.removed_count) == (1, 1)
        assert (pushdown.summary.changed_count, local.summary.changed_count) == (1, 1)
        assert pushdown.summary.column_mismatches == local.summary.column_mismatches
        assert pushdown.summary.column_mismatches == {"amount": 1}

    def test_it_tells_numerics_apart_by_declared_scale(self) -> None:
        """Ensure `strict_types` sees `numeric(10, 2)` and `numeric(12, 4)` as two types.

        Both settings read the declared precision and scale from the catalog, so
        every row of the column fails, as it would for two decimal files.
        """
        source = pl.DataFrame(
            {"id": [1, 2], "val": [Decimal("1.50"), Decimal("2.00")]},
            schema={"id": pl.Int64(), "val": pl.Decimal(10, 2)},
        )
        target = pl.DataFrame(
            {"id": [1, 2], "val": [Decimal("1.5000"), Decimal("2.0001")]},
            schema={"id": pl.Int64(), "val": pl.Decimal(12, 4)},
        )

        pushdown, local = _both_settings(
            DiffConfig(primary_keys=["id"], strict_types=True), source, target
        )

        assert pushdown.summary.changed_count == local.summary.changed_count == 2
        assert pushdown.summary.column_mismatches == local.summary.column_mismatches

    def test_it_writes_a_numeric_as_text_at_its_declared_scale(self) -> None:
        """Ensure both settings write `numeric(20, 0)` seven as `7`, so padding gives `007`."""
        source = pl.DataFrame(
            {"id": [1], "val": [7]}, schema={"id": pl.Int64(), "val": pl.UInt64()}
        )
        target = pl.DataFrame({"id": [1], "val": ["007"]})
        config = DiffConfig(
            primary_keys=["id"], rules=[DiffRule(column_names=["val"], pad_zeros=3)]
        )

        pushdown, local = _both_settings(config, source, target)

        assert pushdown.summary.changed_count == local.summary.changed_count == 0

    def test_it_reads_a_numeric_with_more_than_18_integer_digits(self) -> None:
        """Ensure a wide value reads locally, where ConnectorX alone fails the whole read."""
        wide = Decimal("123456789012345678901234.5")
        source = pl.DataFrame(
            {"id": [1, 2], "val": [wide, Decimal("1.5")]},
            schema={"id": pl.Int64(), "val": pl.Decimal(30, 1)},
        )
        target = source.with_columns(pl.Series("val", [wide, Decimal("2.5")], pl.Decimal(30, 1)))

        pushdown, local = _both_settings(DiffConfig(primary_keys=["id"]), source, target)

        assert pushdown.summary.changed_count == local.summary.changed_count == 1
        assert local.changed["val_source"].to_list() == [Decimal("1.5")]

    def test_it_names_a_nan_a_local_read_cannot_hold(self) -> None:
        """Ensure a stored NaN fails a local read with its column named."""
        frame = pl.DataFrame(
            {"id": [1], "val": [Decimal("1.50")]},
            schema={"id": pl.Int64(), "val": pl.Decimal(10, 2)},
        )

        with loaded_tables(frame, frame) as (source_table, target_table):
            source = database_source(source_table)
            with psycopg.connect(source.uri, autocommit=True) as connection:
                update = sql.SQL("UPDATE {} SET val = 'NaN'").format(sql.Identifier(source_table))
                connection.execute(update)
            with pytest.raises(ConnectorError, match=r"Column 'val' of table .+ no decimal form"):
                DiffEngine.run_from_configs(
                    DiffConfig(primary_keys=["id"]), source, database_source(target_table)
                )

    def test_pushdown_compares_a_nan_a_local_read_cannot_hold(self) -> None:
        """Pin the documented difference: only pushdown reads a `numeric` NaN.

        Postgres counts one NaN as equal to another and as different from
        every number, where a local read stops on the first one.
        """
        frame = pl.DataFrame(
            {"id": [1, 2], "val": [Decimal("1.50"), Decimal("2.50")]},
            schema={"id": pl.Int64(), "val": pl.Decimal(10, 2)},
        )

        with loaded_tables(frame, frame) as (source_table, target_table):
            source = database_source(source_table, pushdown=True)
            with psycopg.connect(source.uri, autocommit=True) as connection:
                for table, keys in ((source_table, "(1, 2)"), (target_table, "(1)")):
                    update = sql.SQL("UPDATE {} SET val = 'NaN' WHERE id IN " + keys)
                    connection.execute(update.format(sql.Identifier(table)))
            result = DiffEngine.run_from_configs(
                DiffConfig(primary_keys=["id"]),
                source,
                database_source(target_table, pushdown=True),
            )

        assert result.summary.changed_count == 1
        assert result.summary.column_mismatches == {"val": 1}


class TestPostgresPartitionedReads:
    """Validate a partitioned `table` read against a live Postgres."""

    def test_it_splits_the_read_that_keeps_declared_scale(self) -> None:
        """Ensure every range reads `numeric(10, 2)` as text and casts it back at that scale."""
        frame = pl.DataFrame(
            {"id": list(range(1, 11)), "val": [Decimal(f"{index}.25") for index in range(1, 11)]},
            schema={"id": pl.Int64(), "val": pl.Decimal(10, 2)},
        )

        with loaded_tables(frame, frame) as (table, _):
            whole = database_source(table)
            split = DatabaseConfig.model_validate(
                whole.model_dump() | {"partition_on": "id", "partitions": 3}
            )
            read_whole = LoaderFactory.load(whole).collect()
            read_split = LoaderFactory.load(split).collect()

        assert read_split.schema == pl.Schema({"id": pl.Int64(), "val": pl.Decimal(10, 2)})
        assert read_split.sort("id").equals(read_whole.sort("id"))
        assert read_split.sort("id").equals(frame)
