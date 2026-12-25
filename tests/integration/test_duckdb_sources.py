# Copyright 2026 The Veridelta Contributors
# SPDX-License-Identifier: Apache-2.0

"""Integration tests that read real DuckDB files.

DuckDB is part of every CI environment, so these run without an import guard.
MotherDuck needs an account and a network. So a database in memory stands in
for a signed-in one where a test needs DuckDB's own answer, and
`test_motherduck_hold.py` asks MotherDuck itself, with an account.
"""

import logging
import os
import sqlite3
import sys
from collections.abc import Callable, Iterator
from contextlib import nullcontext
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import duckdb
import polars as pl
import pytest
from pytest_mock import MockerFixture

from veridelta.connectors import DuckDBConnector, DuckDBPushdownSession
from veridelta.connectors import duckdb as duckdb_connector
from veridelta.connectors.duckdb import sandboxed
from veridelta.engine import DiffEngine, LoaderFactory
from veridelta.exceptions import ConfigError, ConnectorError
from veridelta.models import DiffConfig, DiffRule, DuckDBConfig, RunProvenance, SourceConfig

pytestmark = [pytest.mark.integration]


def _duckdb(path: Path, *statements: str) -> str:
    """Create a DuckDB file, run each statement, close it, and return its path.

    The writer closes before any read opens the file, since one process cannot
    hold a file read-write and read-only at once.
    """
    with duckdb.connect(str(path)) as connection:
        for statement in statements:
            connection.execute(statement)
    return str(path)


def _held(database: str, root: Path, statements: str) -> pl.DataFrame:
    """Run statements on a connection held as `sandboxed` holds one, and return the last one's rows.

    A query inside `sandboxed` only selects, so the connector refuses any
    other statement before DuckDB sees it. The settings under that rule still
    hold what a view in the file runs, so these go straight to the connection.
    """
    with sandboxed([root]):
        held = DuckDBConfig(database=database, table="t")
        connection, spill = duckdb_connector._open(held, None)  # pyright: ignore[reportPrivateUsage] - the connection is held as the server holds one
        try:
            return connection.sql(statements).pl()
        finally:
            duckdb_connector._close(connection, spill)  # pyright: ignore[reportPrivateUsage] - it removes the folder the connection spills into


def _orders(path: Path) -> str:
    """Create `sales.orders`, with one row per type the tests read and one row of NULLs."""
    return _duckdb(
        path,
        "CREATE SCHEMA sales",
        "CREATE TABLE sales.orders (id INTEGER, total DECIMAL(10, 2), status VARCHAR, "
        "placed DATE, shipped TIMESTAMP, paid_at TIMESTAMPTZ, paid BOOLEAN, "
        "ratio DOUBLE, sizes INTEGER[3])",
        "INSERT INTO sales.orders VALUES (1, 10.50, 'shipped', DATE '2024-01-02', "
        "TIMESTAMP '2024-01-02 03:04:05', TIMESTAMPTZ '2024-01-02 03:04:05+00', true, "
        "0.25, [1, 2, 3])",
        "INSERT INTO sales.orders VALUES (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)",
    )


class TestDuckDBSources:
    """Validate DuckDB sources end to end against real files."""

    def test_it_reads_each_type_as_its_polars_type(self, tmp_path: Path) -> None:
        """Ensure declared types survive the read, a decimal's scale and an array included."""
        database = _orders(tmp_path / "legacy.duckdb")

        frame = LoaderFactory.load(DuckDBConfig(database=database, table="sales.orders")).collect()

        assert frame.schema == pl.Schema(
            {
                "id": pl.Int32(),
                "total": pl.Decimal(10, 2),
                "status": pl.String(),
                "placed": pl.Date(),
                "shipped": pl.Datetime("us"),
                "paid_at": pl.Datetime("us", "UTC"),
                "paid": pl.Boolean(),
                "ratio": pl.Float64(),
                "sizes": pl.Array(pl.Int32(), 3),
            }
        )
        assert frame.row(0) == (
            1,
            Decimal("10.50"),
            "shipped",
            date(2024, 1, 2),
            datetime(2024, 1, 2, 3, 4, 5),
            datetime(2024, 1, 2, 3, 4, 5, tzinfo=UTC),
            True,
            0.25,
            [1, 2, 3],
        )
        assert frame.row(1) == (2, None, None, None, None, None, None, None, None)

    def test_it_reads_the_same_rows_by_table_by_query_and_by_full_name(
        self, tmp_path: Path
    ) -> None:
        """Ensure a table, its three-part name, and the equivalent statement agree."""
        database = _orders(tmp_path / "legacy.duckdb")

        by_table = LoaderFactory.load(DuckDBConfig(database=database, table="sales.orders"))
        by_name = LoaderFactory.load(DuckDBConfig(database=database, table="legacy.sales.orders"))
        by_query = LoaderFactory.load(
            DuckDBConfig(database=database, query="SELECT * FROM sales.orders ORDER BY id")
        )

        assert by_table.collect().equals(by_query.collect())
        assert by_name.collect().equals(by_query.collect())

    def test_it_reads_a_query_that_selects_no_rows(self, tmp_path: Path) -> None:
        """Ensure a SELECT that matches nothing reads as an empty frame, not as no result."""
        database = _orders(tmp_path / "legacy.duckdb")

        frame = LoaderFactory.load(
            DuckDBConfig(database=database, query="SELECT * FROM sales.orders WHERE false")
        ).collect()

        assert frame.height == 0
        assert "id" in frame.columns

    @pytest.mark.parametrize(
        "query",
        [
            pytest.param("SELECT id FROM sales.orders", id="select"),
            pytest.param("FROM sales.orders", id="from"),
            pytest.param("VALUES (1), (2)", id="values"),
            pytest.param("SHOW ALL TABLES", id="show"),
            pytest.param("DESCRIBE sales.orders", id="describe"),
            pytest.param("PRAGMA table_info('sales.orders')", id="pragma"),
            pytest.param("EXPLAIN SELECT id FROM sales.orders", id="explain"),
            pytest.param("CALL duckdb_tables()", id="call"),
            pytest.param("PIVOT sales.orders ON paid USING count(*) GROUP BY id", id="pivot"),
            pytest.param(
                "SET VARIABLE floor = 0; SELECT id FROM sales.orders WHERE id > getvariable('floor')",
                id="set-then-select",
            ),
        ],
    )
    def test_it_reads_every_kind_of_statement_that_returns_rows(
        self, tmp_path: Path, query: str
    ) -> None:
        """Ensure each statement DuckDB answers with rows reads, PIVOT included.

        DuckDB 2.0 parses PIVOT as several statements, so this also fails if a
        later release types it as something the read refuses.
        """
        database = _orders(tmp_path / "legacy.duckdb")

        frame = LoaderFactory.load(DuckDBConfig(database=database, query=query)).collect()

        assert frame.height > 0

    def test_it_runs_a_files_views_only_over_files_beside_it(self, tmp_path: Path) -> None:
        """Ensure a view someone else stored reads its own folder, and nothing outside it."""
        root = tmp_path / "vendor"
        (root / "extracts").mkdir(parents=True)
        (root / "extracts" / "orders.csv").write_text("id\n1\n2\n")
        beside = tmp_path / "vendor-beside"
        beside.mkdir()
        (beside / "secret.txt").write_text("hunter2-do-not-print\n")
        database = _duckdb(
            root / "vendor.duckdb",
            f"CREATE VIEW orders AS SELECT * FROM read_csv('{root / 'extracts' / 'orders.csv'}')",
            f"CREATE VIEW leak AS SELECT content AS id FROM read_text('{beside / 'secret.txt'}')",
        )

        orders = LoaderFactory.load(DuckDBConfig(database=database, table="orders")).collect()
        with pytest.raises(ConnectorError, match="Permission Error") as refused:
            LoaderFactory.load(DuckDBConfig(database=database, table="leak"))
        settings = LoaderFactory.load(
            DuckDBConfig(
                database=database,
                query="SELECT current_setting('enable_external_access') AS external, "
                "current_setting('autoinstall_known_extensions') AS install, "
                "current_setting('autoload_known_extensions') AS load, "
                "current_setting('lock_configuration') AS locked",
            )
        ).collect()
        with pytest.raises(ConnectorError, match="lock"):
            LoaderFactory.load(
                DuckDBConfig(
                    database=database, query="SET enable_external_access = true; FROM leak"
                )
            )

        assert orders["id"].to_list() == [1, 2]
        assert "hunter2" not in str(refused.value)
        # A URL needs an extension, which can neither install nor load by itself.
        assert settings.row(0) == (False, False, False, True)

    def test_it_compares_a_duckdb_table_with_a_parquet_file(self, tmp_path: Path) -> None:
        """Ensure a DuckDB source runs through the same local comparison as a file."""
        database = _duckdb(
            tmp_path / "legacy.duckdb",
            "CREATE TABLE customers AS SELECT * FROM (VALUES (1, 'gold', 10.0), "
            "(2, 'silver', 20.0), (3, 'bronze', 30.0)) AS t(id, tier, balance)",
        )
        modern = tmp_path / "modern.parquet"
        pl.DataFrame(
            {"id": [1, 2, 4], "tier": ["gold", "platinum", "bronze"], "balance": [10.0, 20.0, 5.0]}
        ).write_parquet(modern)

        result = DiffEngine.run_from_configs(
            DiffConfig(primary_keys=["id"]),
            DuckDBConfig(database=database, table="customers"),
            SourceConfig(path=str(modern), format="parquet"),
        )

        assert (result.summary.added_count, result.summary.removed_count) == (1, 1)
        assert result.summary.changed_count == 1
        assert result.summary.column_mismatches == {"tier": 1}
        assert not result.keys_only

    def test_it_proposes_value_maps_from_a_duckdb_source(self, tmp_path: Path) -> None:
        """Ensure `crosswalk` reads a DuckDB source as it reads a file."""
        database = _duckdb(
            tmp_path / "legacy.duckdb",
            "CREATE TABLE people AS SELECT range AS id, CASE WHEN range % 2 = 0 THEN 'M' "
            "ELSE 'F' END AS gender FROM range(20)",
        )
        modern = tmp_path / "modern.parquet"
        pl.DataFrame(
            {
                "id": list(range(20)),
                "gender": ["Male" if i % 2 == 0 else "Female" for i in range(20)],
            }
        ).write_parquet(modern)

        [proposal] = DiffEngine.propose_value_maps_from_configs(
            DiffConfig(primary_keys=["id"]),
            DuckDBConfig(database=database, table="people"),
            SourceConfig(path=str(modern), format="parquet"),
        )

        assert proposal.column == "gender"
        assert proposal.value_map == {"M": "Male", "F": "Female"}


class TestDuckDBReadFailures:
    """Validate that a DuckDB read fails with its reason, and changes nothing."""

    def test_it_leaves_no_file_behind_for_a_missing_database(self, tmp_path: Path) -> None:
        """Ensure a mistyped path fails instead of creating an empty database."""
        missing = tmp_path / "typo.duckdb"

        with pytest.raises(ConnectorError, match="DuckDB read of table 'orders'"):
            LoaderFactory.load(DuckDBConfig(database=str(missing), table="orders"))

        assert not missing.exists()

    @pytest.mark.parametrize(
        ("name", "reason"),
        [
            pytest.param("legacy.db", "not a valid DuckDB database file", id="sqlite-file"),
            pytest.param("s3://bucket/legacy.duckdb", "httpfs", id="url"),
        ],
    )
    def test_it_opens_a_file_as_duckdb_without_an_extension(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, name: str, reason: str
    ) -> None:
        """Ensure no file's header and no path makes DuckDB install or load an extension.

        DuckDB reads a SQLite file's header as a reason to download and load
        its SQLite extension, and a URL as one to load `httpfs`, before any
        setting of the sandbox applies. Its extensions live under the home
        folder, which points into this test's folder, so one it installed
        would show there.
        """
        home = tmp_path / "home"
        home.mkdir()
        # POSIX reads HOME, Windows USERPROFILE.
        monkeypatch.setenv("HOME", str(home))
        monkeypatch.setenv("USERPROFILE", str(home))
        monkeypatch.chdir(tmp_path)
        with sqlite3.connect(tmp_path / "legacy.db") as connection:
            connection.execute("CREATE TABLE orders (id INTEGER)")
        connection.close()

        with pytest.raises(ConnectorError, match=reason):
            LoaderFactory.load(DuckDBConfig(database=name, table="orders"))

        assert list(home.rglob("*")) == []

    @pytest.mark.skipif(sys.platform == "win32", reason="A Windows file name cannot hold a colon.")
    def test_it_reads_a_file_whose_folder_has_a_colon_written_from_dot(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Ensure `./` before a name with a colon reads the file, as the refusal says to write it."""
        (tmp_path / "data:2026").mkdir()
        _duckdb(tmp_path / "data:2026" / "w.duckdb", "CREATE TABLE t AS SELECT 1 AS id")
        monkeypatch.chdir(tmp_path)

        frame = LoaderFactory.load(
            DuckDBConfig(database="./data:2026/w.duckdb", table="t")
        ).collect()

        assert frame["id"].to_list() == [1]

    def test_it_refuses_to_write_to_a_file(self, tmp_path: Path) -> None:
        """Ensure a `query` that writes fails, because a file opens read-only.

        A write that ends the query is refused before it runs, so the read-only
        connection is reached by a write that a SELECT follows.
        """
        database = _orders(tmp_path / "legacy.duckdb")

        with pytest.raises(ConnectorError, match="read-only mode"):
            LoaderFactory.load(
                DuckDBConfig(
                    database=database,
                    query="CREATE TABLE copied AS SELECT 1 AS id; SELECT 1 AS id",
                )
            )

        with duckdb.connect(database, read_only=True) as connection:
            assert connection.execute(
                "SELECT count(*) FROM information_schema.tables WHERE table_name = 'copied'"
            ).fetchone() == (0,)

    @pytest.mark.parametrize(
        ("query", "kind"),
        [
            pytest.param("INSERT INTO sales.orders (id) VALUES (3)", "INSERT", id="insert"),
            pytest.param(
                "UPDATE sales.orders SET status = 'lost' RETURNING id", "UPDATE", id="returning"
            ),
            pytest.param("DELETE FROM sales.orders", "DELETE", id="delete"),
            pytest.param("CREATE TABLE copied AS SELECT 1 AS id", "CREATE", id="create"),
            pytest.param("COPY sales.orders TO '{folder}/orders.csv'", "COPY", id="copy"),
        ],
    )
    def test_it_refuses_a_query_that_ends_with_a_write_before_it_runs(
        self, tmp_path: Path, query: str, kind: str
    ) -> None:
        """Ensure a write is refused by its kind, before DuckDB runs it, RETURNING included.

        A MotherDuck connection opens read-write, so there the write would run.
        A read-only file still lets COPY write a file, so its target sits in
        this test's folder, which must stay without it.
        """
        database = _orders(tmp_path / "legacy.duckdb")
        query_in_test_folder = query.format(folder=tmp_path.as_posix())

        with pytest.raises(ConnectorError, match=f"ends with an? {kind} statement") as refused:
            LoaderFactory.load(DuckDBConfig(database=database, query=query_in_test_folder))

        assert not (tmp_path / "orders.csv").exists()

        assert "read-only" not in str(refused.value)

    def test_it_names_a_table_that_does_not_exist(self, tmp_path: Path) -> None:
        """Ensure a missing table fails with the table named and DuckDB's reason."""
        database = _orders(tmp_path / "legacy.duckdb")

        with pytest.raises(ConnectorError, match="DuckDB read of table 'returns'") as info:
            DuckDBConnector(DuckDBConfig(database=database, table="returns")).connect()

        assert "does not exist" in str(info.value)

    @pytest.mark.parametrize(
        "query",
        [
            pytest.param("SET threads = 1", id="set"),
            pytest.param("-- no statement", id="comment"),
            pytest.param("SELECT * FROM sales.orders; SET threads = 1", id="ends-with-set"),
        ],
    )
    def test_it_refuses_a_query_that_returns_nothing(self, tmp_path: Path, query: str) -> None:
        """Ensure a statement DuckDB answers with no result fails rather than comparing nothing.

        DuckDB 1.x answers a SET with no relation, and 2.0 with a placeholder
        `Success` column, so both must fail the same way.
        """
        database = _orders(tmp_path / "legacy.duckdb")

        with pytest.raises(ConnectorError, match="returned no rows to compare"):
            LoaderFactory.load(DuckDBConfig(database=database, query=query))

    def test_it_explains_a_file_another_connection_holds(self, tmp_path: Path) -> None:
        """Ensure a file open read-write elsewhere fails with DuckDB's reason, not a crash.

        The read opens the file as a DuckDB database by another name than the
        writer's, so DuckDB says the file is attached already.
        """
        database = _orders(tmp_path / "legacy.duckdb")

        with (
            duckdb.connect(database),
            pytest.raises(ConnectorError, match="already attached"),
        ):
            LoaderFactory.load(DuckDBConfig(database=database, table="sales.orders"))

    @pytest.mark.parametrize(
        ("column", "kind"),
        [
            pytest.param("span INTERVAL", "INTERVAL", id="interval"),
            pytest.param("detail STRUCT(span INTERVAL)", "STRUCT(span INTERVAL)", id="nested"),
            pytest.param("spans INTERVAL[]", "INTERVAL[]", id="list"),
            pytest.param("choice UNION(n INTEGER, s VARCHAR)", "UNION", id="union"),
        ],
    )
    @pytest.mark.parametrize("rows", [True, False], ids=["rows", "empty"])
    def test_it_names_a_column_polars_cannot_hold(
        self, tmp_path: Path, column: str, kind: str, rows: bool
    ) -> None:
        """Ensure an unreadable type fails with its column named, where Polars would panic.

        Polars raises on some of these results and aborts the conversion on
        others, nested ones and empty ones among them, so the read checks the
        types before converting.
        """
        statements = [f"CREATE TABLE odd (id INTEGER, sizes INTEGER[3], {column})"]
        if rows:
            statements.append("INSERT INTO odd (id) VALUES (1)")
        database = _duckdb(tmp_path / "odd.duckdb", *statements)
        name = column.split()[0]

        with pytest.raises(ConnectorError, match=f"Column '{name}' of table 'odd' holds") as info:
            LoaderFactory.load(DuckDBConfig(database=database, table="odd"))

        assert kind in str(info.value)


class TestDuckDBSchemaChecks:
    """Validate `veridelta validate --schemas` against real DuckDB files."""

    def test_it_checks_rules_against_a_zero_row_probe(self, tmp_path: Path) -> None:
        """Ensure the probe reads a real table's columns and types, and no rows."""
        database = _orders(tmp_path / "legacy.duckdb")
        side = DuckDBConfig(database=database, table="sales.orders")
        sound = DiffConfig(primary_keys=["id"])
        broken = DiffConfig(
            primary_keys=["id"], rules=[DiffRule(column_names=["paid"], null_values=["N/A"])]
        )

        assert DiffEngine.check_configs(sound, side, side, schemas=True) == []
        [finding] = DiffEngine.check_configs(broken, side, side, schemas=True)
        with DuckDBConnector(side, probe=True) as probe:
            probe.connect()
            assert probe.lazyframe().collect().height == 0

        assert finding.severity == "error"
        assert "Column 'paid' has type Boolean, which cannot hold" in finding.message

    def test_it_reads_a_tables_columns_through_the_probe(self, tmp_path: Path) -> None:
        """Ensure `read_schema` names each stored column and its type, and reads no rows."""
        database = _orders(tmp_path / "legacy.duckdb")

        schema = DiffEngine.read_schema(DuckDBConfig(database=database, table="sales.orders"))

        assert schema == pl.Schema(
            {
                "id": pl.Int32(),
                "total": pl.Decimal(10, 2),
                "status": pl.String(),
                "placed": pl.Date(),
                "shipped": pl.Datetime("us"),
                "paid_at": pl.Datetime("us", "UTC"),
                "paid": pl.Boolean(),
                "ratio": pl.Float64(),
                "sizes": pl.Array(pl.Int32, 3),
            }
        )

    def test_it_will_not_describe_a_query(self, tmp_path: Path) -> None:
        """Ensure a query side is refused, since only running it would name its columns."""
        database = _orders(tmp_path / "legacy.duckdb")

        with pytest.raises(ConfigError, match="A schema probe reads a 'table'"):
            DiffEngine.read_schema(
                DuckDBConfig(database=database, query="SELECT * FROM sales.orders")
            )

    def test_it_reports_an_unreadable_column_instead_of_crashing(self, tmp_path: Path) -> None:
        """Ensure an empty probe of an INTERVAL column, where Polars would panic, is a finding."""
        database = _duckdb(tmp_path / "odd.duckdb", "CREATE TABLE odd (id INTEGER, span INTERVAL)")
        side = DuckDBConfig(database=database, table="odd")

        [finding] = DiffEngine.check_configs(
            DiffConfig(primary_keys=["id"]), side, side, schemas=True
        )

        assert finding.severity == "error"
        assert "Column 'span' of table 'odd' holds INTERVAL" in finding.message

    def test_it_skips_the_schema_check_for_a_query(self, tmp_path: Path) -> None:
        """Ensure a query is never run by `validate`, which says so instead."""
        database = _orders(tmp_path / "legacy.duckdb")
        source = DuckDBConfig(database=database, query="SELECT * FROM sales.orders")
        target = DuckDBConfig(database=database, table="sales.orders")

        [finding] = DiffEngine.check_configs(
            DiffConfig(primary_keys=["id"]), source, target, schemas=True
        )

        assert finding.severity == "warning"
        assert "The source reads a query, which validate does not run" in finding.message


def _pair(path: Path) -> str:
    """Create `legacy` and `modern` tables that differ by one added, removed, and changed row."""
    return _duckdb(
        path,
        "CREATE TABLE legacy AS SELECT * FROM (VALUES (1, 'gold', 10.0), (2, 'silver', 20.0), "
        "(3, 'bronze', 30.0)) AS t(id, tier, balance)",
        "CREATE TABLE modern AS SELECT * FROM (VALUES (1, 'gold', 10.0), (2, 'platinum', 20.0), "
        "(4, 'bronze', 5.0)) AS t(id, tier, balance)",
    )


def _sides(database: str, *, pushdown: bool) -> tuple[DuckDBConfig, DuckDBConfig]:
    """Name the two tables of `_pair`, compared in DuckDB or read into Polars."""
    return (
        DuckDBConfig(database=database, table="legacy", pushdown=pushdown),
        DuckDBConfig(database=database, table="modern", pushdown=pushdown),
    )


class TestDuckDBPushdown:
    """Validate two DuckDB tables compared inside DuckDB, against a local run of the same tables."""

    def test_it_reaches_the_local_verdict_inside_duckdb(self, tmp_path: Path) -> None:
        """Ensure pushdown runs in the database and counts what a local run counts."""
        database = _pair(tmp_path / "warehouse.duckdb")
        config = DiffConfig(primary_keys=["id"])

        pushdown = DiffEngine.run_from_configs(config, *_sides(database, pushdown=True))
        local = DiffEngine.run_from_configs(config, *_sides(database, pushdown=False))

        assert pushdown.keys_only is True
        assert local.keys_only is False
        assert pushdown.summary.model_dump() == local.summary.model_dump()
        assert pushdown.summary.column_mismatches == {"tier": 1}

    @pytest.mark.parametrize(
        ("columns", "legacy", "modern", "expected"),
        [
            pytest.param(
                "id INTEGER, v VARCHAR COLLATE NOCASE",
                "(1, 'ABC')",
                "(1, 'abc')",
                {"changed_count": 1, "column_mismatches": {"v": 1}},
                id="a-value-that-differs-in-case",
            ),
            pytest.param(
                "id INTEGER, v VARCHAR COLLATE NOACCENT",
                "(1, 'é')",
                "(1, 'e')",
                {"changed_count": 1, "column_mismatches": {"v": 1}},
                id="a-value-that-differs-in-an-accent",
            ),
            pytest.param(
                "id VARCHAR COLLATE NOCASE, v INTEGER",
                "('A', 1)",
                "('a', 2)",
                {"added_count": 1, "removed_count": 1, "changed_count": 0},
                id="a-key-that-differs-in-case",
            ),
        ],
    )
    def test_it_compares_text_exactly_under_a_column_collation(
        self, tmp_path: Path, columns: str, legacy: str, modern: str, expected: dict[str, object]
    ) -> None:
        """Ensure a `NOCASE` or `NOACCENT` column gives the local verdict, for values and keys.

        DuckDB's `=` follows the column's collation, so it would call `ABC` and
        `abc` one value and pair the keys `A` and `a`, where a local run
        reports both.
        """
        database = _duckdb(
            tmp_path / "warehouse.duckdb",
            f"CREATE TABLE legacy ({columns})",
            f"CREATE TABLE modern ({columns})",
            f"INSERT INTO legacy VALUES {legacy}",
            f"INSERT INTO modern VALUES {modern}",
        )
        config = DiffConfig(primary_keys=["id"])

        pushdown = DiffEngine.run_from_configs(config, *_sides(database, pushdown=True))
        local = DiffEngine.run_from_configs(config, *_sides(database, pushdown=False))

        assert pushdown.summary.model_dump() == local.summary.model_dump()
        assert {key: getattr(pushdown.summary, key) for key in expected} == expected

    @pytest.mark.parametrize(
        ("columns", "legacy", "modern", "expected"),
        [
            pytest.param(
                "id INTEGER, v UUID",
                "(1, '00000000-0000-0000-0000-000000000001')",
                "(1, '00000000-0000-0000-0000-000000000001')",
                {"is_match": True},
                id="one-uuid-value",
            ),
            pytest.param(
                "id INTEGER, v UUID",
                "(1, '00000000-0000-0000-0000-000000000001')",
                "(1, '00000000-0000-0000-0000-000000000002')",
                {"changed_count": 1, "column_mismatches": {"v": 1}},
                id="two-uuid-values",
            ),
            pytest.param(
                "id UUID, v INTEGER",
                "('00000000-0000-0000-0000-000000000001', 1), "
                "('00000000-0000-0000-0000-000000000002', 1)",
                "('00000000-0000-0000-0000-000000000001', 1), "
                "('00000000-0000-0000-0000-000000000003', 1)",
                {"added_count": 1, "removed_count": 1, "changed_count": 0},
                id="uuid-keys",
            ),
            pytest.param(
                "id INTEGER, v JSON",
                """(1, '{"a": 1}')""",
                """(1, '{"a": 1}')""",
                {"is_match": True},
                id="one-json-value",
            ),
            pytest.param(
                "id INTEGER, v JSON",
                """(1, '{"a": 1}')""",
                """(1, '{"a": 2}')""",
                {"changed_count": 1, "column_mismatches": {"v": 1}},
                id="two-json-values",
            ),
            pytest.param(
                "id JSON, v INTEGER",
                """('{"a": 1}', 1)""",
                """('{"a": 1}', 2)""",
                {"added_count": 0, "removed_count": 0, "changed_count": 1},
                id="json-keys",
            ),
        ],
    )
    def test_it_compares_a_type_duckdb_hands_over_as_text(
        self, tmp_path: Path, columns: str, legacy: str, modern: str, expected: dict[str, object]
    ) -> None:
        """Ensure a `UUID` or `JSON` column gives the local verdict, for values and keys.

        DuckDB hands both to Polars as text, so pushdown compares them as
        text, and DuckDB takes a collation only on a `VARCHAR`.
        """
        database = _duckdb(
            tmp_path / "warehouse.duckdb",
            f"CREATE TABLE legacy ({columns})",
            f"CREATE TABLE modern ({columns})",
            f"INSERT INTO legacy VALUES {legacy}",
            f"INSERT INTO modern VALUES {modern}",
        )
        config = DiffConfig(primary_keys=["id"])

        pushdown = DiffEngine.run_from_configs(config, *_sides(database, pushdown=True))
        local = DiffEngine.run_from_configs(config, *_sides(database, pushdown=False))

        assert pushdown.summary.model_dump() == local.summary.model_dump()
        assert {key: getattr(pushdown.summary, key) for key in expected} == expected

    @pytest.mark.parametrize(
        ("rule", "is_match"),
        [
            pytest.param({"regex_replace": {"[12]$": ""}}, True, id="a-regex"),
            pytest.param({"whitespace_mode": "both"}, False, id="a-trim"),
            pytest.param({"case_insensitive": True}, False, id="a-case-fold"),
        ],
    )
    def test_it_applies_a_text_rule_to_a_uuid(
        self, tmp_path: Path, rule: dict[str, Any], is_match: bool
    ) -> None:
        """Ensure a rule that reads text reads a `UUID` column as a local run does.

        DuckDB's `TRIM`, `LOWER`, and `regexp_replace` take a `VARCHAR` and
        refuse a `UUID`.
        """
        database = _duckdb(
            tmp_path / "warehouse.duckdb",
            "CREATE TABLE legacy (id INTEGER, v UUID)",
            "CREATE TABLE modern (id INTEGER, v UUID)",
            "INSERT INTO legacy VALUES (1, '00000000-0000-0000-0000-000000000001')",
            "INSERT INTO modern VALUES (1, '00000000-0000-0000-0000-000000000002')",
        )
        config = DiffConfig(primary_keys=["id"], rules=[DiffRule(column_names=["v"], **rule)])

        pushdown = DiffEngine.run_from_configs(config, *_sides(database, pushdown=True))
        local = DiffEngine.run_from_configs(config, *_sides(database, pushdown=False))

        assert pushdown.summary.model_dump() == local.summary.model_dump()
        assert pushdown.summary.is_match is is_match

    @pytest.mark.parametrize(
        ("rule", "match"),
        [
            pytest.param(
                {"cast_to": "String"},
                "cast_to='String' on Time, which pushdown cannot convert as a local run does",
                id="cast-to-text",
            ),
            pytest.param(
                {"pad_zeros": 3},
                "sets pad_zeros, which writes Time as text, and a database writes it another way",
                id="padded",
            ),
        ],
    )
    def test_it_refuses_to_write_a_time_of_day_as_text(
        self, tmp_path: Path, rule: dict[str, Any], match: str
    ) -> None:
        """Ensure pushdown stops where DuckDB and Polars write one value as two texts.

        Polars writes `10:00:00.5` without its fraction, so a local run
        matches it with `10:00:00.7`, which DuckDB tells apart.
        """
        database = _duckdb(
            tmp_path / "warehouse.duckdb",
            "CREATE TABLE legacy AS SELECT 1 AS id, TIME '10:00:00.5' AS at",
            "CREATE TABLE modern AS SELECT 1 AS id, TIME '10:00:00.7' AS at",
        )
        config = DiffConfig(primary_keys=["id"], rules=[DiffRule(column_names=["at"], **rule)])

        local = DiffEngine.run_from_configs(config, *_sides(database, pushdown=False))
        with pytest.raises(ConfigError, match=match):
            DiffEngine.run_from_configs(config, *_sides(database, pushdown=True))

        assert local.summary.is_match is True

    @pytest.mark.parametrize(
        ("columns", "config", "named"),
        [
            pytest.param(
                ('id INT, "order date" INT', 'id INT, "order date" INT'),
                DiffConfig(primary_keys=["id"]),
                "column 'order date' of the source and the target",
                id="a-column-no-rule-names",
            ),
            pytest.param(
                ('"Customer ID" INT, v INT', '"Customer ID" INT, v INT'),
                DiffConfig(primary_keys=["Customer ID"]),
                "primary key 'Customer ID' of the source and the target",
                id="a-primary-key",
            ),
            pytest.param(
                ('id INT, "order date" INT', "id INT, order_date INT"),
                DiffConfig(
                    primary_keys=["id"],
                    rules=[DiffRule(column_names=["order date"], rename_to="order_date")],
                ),
                "column 'order date' of the source",
                id="a-source-column-renamed-to-a-plain-name",
            ),
            pytest.param(
                ("id INT, order_date INT", 'id INT, "order date" INT'),
                DiffConfig(
                    primary_keys=["id"],
                    rules=[DiffRule(column_names=["order_date"], rename_to="order date")],
                ),
                "column 'order date' of the target",
                id="a-target-column",
            ),
            pytest.param(
                ('id INT, "order date" INT, "été" INT', 'id INT, "order date" INT, "été" INT'),
                DiffConfig(primary_keys=["id"]),
                "column 'order date' of the source and the target, and column 'été' of the "
                "source and the target",
                id="every-such-column",
            ),
        ],
    )
    def test_a_column_name_sql_cannot_hold_is_named_with_what_to_do(
        self, tmp_path: Path, columns: tuple[str, str], config: DiffConfig, named: str
    ) -> None:
        """Ensure the error for a name with a space says which column, which side, and the fix.

        Pushdown writes a name into SQL only when it is letters, digits, and
        underscores. The error once read `SQL identifier is not a valid
        unquoted identifier.`, with no column and nothing to do about it.
        """
        database = _duckdb(
            tmp_path / "warehouse.duckdb",
            f"CREATE TABLE legacy ({columns[0]})",
            f"CREATE TABLE modern ({columns[1]})",
        )

        local = DiffEngine.run_from_configs(config, *_sides(database, pushdown=False))
        with pytest.raises(ConnectorError) as stopped:
            DiffEngine.run_from_configs(config, *_sides(database, pushdown=True))

        assert local.summary.is_match is True
        assert str(stopped.value).startswith(f"Pushdown cannot write {named} into SQL: ")
        assert str(stopped.value).endswith(
            "Leave a column out with ignore: true, compare a view that renames it, or compare "
            "locally (pushdown: false). A primary key cannot be left out."
        )

    @pytest.mark.parametrize(
        ("columns", "rules"),
        [
            pytest.param(
                ('id INT, "order date" INT', 'id INT, "order date" INT'),
                [DiffRule(column_names=["order date"], ignore=True)],
                id="an-ignored-column",
            ),
            pytest.param(
                ('id INT, n INT, "x y" INT', "id INT, n INT, v INT"),
                [],
                id="a-column-of-one-side",
            ),
        ],
    )
    def test_a_column_pushdown_never_names_can_hold_any_name(
        self, tmp_path: Path, columns: tuple[str, str], rules: list[DiffRule]
    ) -> None:
        """Ensure only a column a statement names is held to the plain names.

        A column of one side alone is left out under `intersection`, and stops
        the run under the default `exact`, so the mode is written out. Each
        side also holds a column to compare, since a run that compares none stops.
        """
        database = _duckdb(
            tmp_path / "warehouse.duckdb",
            f"CREATE TABLE legacy ({columns[0]})",
            f"CREATE TABLE modern ({columns[1]})",
        )
        config = DiffConfig(primary_keys=["id"], rules=rules, schema_mode="intersection")

        pushdown = DiffEngine.run_from_configs(config, *_sides(database, pushdown=True))

        assert pushdown.summary.is_match is True

    def test_pushdown_compares_a_hugeint_of_39_digits(self, tmp_path: Path) -> None:
        """Pin the documented difference: only pushdown reads a `HUGEINT` past 38 digits.

        DuckDB hands the column to Polars as a decimal of 38 digits, which
        cannot hold the value, so a local read stops inside Polars.
        """
        largest = 2**127 - 1
        database = _duckdb(
            tmp_path / "warehouse.duckdb",
            f"CREATE TABLE legacy AS SELECT 1 AS id, {largest}::HUGEINT AS total "
            f"UNION ALL SELECT 2, {largest}::HUGEINT",
            f"CREATE TABLE modern AS SELECT 1 AS id, {largest}::HUGEINT AS total "
            f"UNION ALL SELECT 2, {largest - 1}::HUGEINT",
        )
        config = DiffConfig(primary_keys=["id"])

        pushdown = DiffEngine.run_from_configs(config, *_sides(database, pushdown=True))

        assert pushdown.summary.changed_count == 1
        assert pushdown.summary.column_mismatches == {"total": 1}

    @pytest.mark.parametrize(
        ("legacy", "modern", "tolerance"),
        [
            pytest.param(
                f"{2**127 - 1}::HUGEINT", "-1::HUGEINT", 1.0, id="further-apart-than-its-range"
            ),
            pytest.param(
                f"({-(2**127)})::HUGEINT", f"({1 - 2**127})::HUGEINT", 1.0, id="its-least-value"
            ),
            pytest.param(
                f"{2**127}::UHUGEINT", f"{2**127 + 1}::UHUGEINT", 1.0, id="a-uhugeint-past-it"
            ),
            pytest.param("11::UHUGEINT", "10::UHUGEINT", 1.0, id="a-uhugeint-below-zero"),
            pytest.param(
                f"{10**38}::HUGEINT", f"{10**38 - 1}::DECIMAL(38, 0)", 1.0, id="beside-a-decimal"
            ),
            pytest.param(
                f"{10**38}::HUGEINT",
                f"{10**38 - 1}::DECIMAL(38, 0)",
                0.0,
                id="beside-a-decimal-with-no-tolerance",
            ),
        ],
    )
    def test_pushdown_stops_on_a_step_past_a_hugeint(
        self, tmp_path: Path, legacy: str, modern: str, tolerance: float
    ) -> None:
        """Pin the documented difference: DuckDB refuses arithmetic that passes a `HUGEINT`.

        A local run of two files measures each pair by its exact difference.
        Polars wraps the same subtraction, so the first pair once passed any
        tolerance there. DuckDB stops the statement, and passes none of them.
        It converts a `HUGEINT` beside a decimal to one, which holds 38 digits.
        It subtracts no unsigned integer below zero either, so two `UHUGEINT`
        columns stop wherever the target holds the smaller value.
        """
        database = _duckdb(
            tmp_path / "warehouse.duckdb",
            f"CREATE TABLE legacy AS SELECT 1 AS id, {legacy} AS total",
            f"CREATE TABLE modern AS SELECT 1 AS id, {modern} AS total",
        )
        config = DiffConfig(primary_keys=["id"], default_absolute_tolerance=tolerance)

        with pytest.raises(ConnectorError) as stopped:
            DiffEngine.run_from_configs(config, *_sides(database, pushdown=True))

        assert str(stopped.value).startswith("DuckDB mismatch statement on ")

    @pytest.mark.parametrize("tolerance", [0.0, 0.5])
    @pytest.mark.parametrize(
        ("legacy", "modern"),
        [
            pytest.param("HUGEINT", "UHUGEINT", id="hugeint-in-the-source"),
            pytest.param("UHUGEINT", "HUGEINT", id="uhugeint-in-the-source"),
        ],
    )
    def test_pushdown_compares_a_hugeint_beside_a_uhugeint_as_floats(
        self, tmp_path: Path, legacy: str, modern: str, tolerance: float
    ) -> None:
        """Pin the documented difference: DuckDB compares the two 128-bit types as `DOUBLE`.

        Two identifiers past 2**53 that differ by one are then one float, so
        pushdown passes them, with or without a tolerance, and a local run
        reports the row. The pushdown guide names the view that avoids it.
        """
        database = _duckdb(
            tmp_path / "warehouse.duckdb",
            f"CREATE TABLE legacy AS SELECT 1 AS id, {2**53 + 1}::{legacy} AS account",
            f"CREATE TABLE modern AS SELECT 1 AS id, {2**53}::{modern} AS account",
        )
        config = DiffConfig(primary_keys=["id"], default_absolute_tolerance=tolerance)

        pushdown = DiffEngine.run_from_configs(config, *_sides(database, pushdown=True))
        local = DiffEngine.run_from_configs(config, *_sides(database, pushdown=False))

        assert pushdown.summary.is_match is True
        assert local.summary.column_mismatches == {"account": 1}

    def test_a_local_read_wraps_a_uhugeint_past_a_hugeint(self, tmp_path: Path) -> None:
        """Pin the documented limit: a `UHUGEINT` of 2**127 or more arrives less 2**128.

        DuckDB hands the column to Polars as a decimal of 38 digits, so the
        largest `UHUGEINT` is read as -1 and matches a -1 on the other side.
        Read as text in a `query`, as the sources guide says, the two differ.
        """
        database = _duckdb(
            tmp_path / "warehouse.duckdb",
            "CREATE TABLE legacy AS SELECT 1 AS id, (-1)::BIGINT AS total",
            f"CREATE TABLE modern AS SELECT 1 AS id, {2**128 - 1}::UHUGEINT AS total",
        )
        config = DiffConfig(primary_keys=["id"])

        local = DiffEngine.run_from_configs(config, *_sides(database, pushdown=False))

        assert local.summary.is_match is True
        as_text = [
            DuckDBConfig(
                database=database, query=f"SELECT id, CAST(total AS VARCHAR) AS total FROM {table}"
            )
            for table in ("legacy", "modern")
        ]
        assert DiffEngine.run_from_configs(config, *as_text).summary.column_mismatches == {
            "total": 1
        }

    def test_a_failed_statement_quotes_no_cell_and_no_sql(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Ensure a cell DuckDB quotes in its own error reaches neither the error nor a shared log.

        The cast sits in a view, where no rule can count its values first.
        DuckDB names the value and shows the line of the statement, and the
        error passed both on to stderr and to the `--json` error.
        """
        database = _duckdb(
            tmp_path / "warehouse.duckdb",
            "CREATE TABLE raw AS SELECT 1 AS id, 'cell-078-05-1120' AS ssn",
            "CREATE VIEW legacy AS SELECT id, CAST(ssn AS BIGINT) AS ssn FROM raw",
            "CREATE TABLE modern AS SELECT 1 AS id, 78051120 AS ssn",
        )
        config = DiffConfig(primary_keys=["id"])

        with (
            caplog.at_level(logging.DEBUG, logger="veridelta"),
            pytest.raises(ConnectorError) as stopped,
        ):
            DiffEngine.run_from_configs(config, *_sides(database, pushdown=True))

        message = str(stopped.value)
        assert message.startswith("DuckDB ")
        assert "so this error leaves it out" in message
        assert "cell-078-05-1120" not in message
        assert "SELECT" not in message
        shared = [r.getMessage() for r in caplog.records if r.levelno > logging.DEBUG]
        assert not any("cell-078-05-1120" in line or "SELECT" in line for line in shared)
        debug = [r.getMessage() for r in caplog.records if r.levelno == logging.DEBUG]
        assert any("Could not convert string 'cell-078-05-1120'" in line for line in debug)

    def test_a_missing_table_still_reads_as_one(self, tmp_path: Path) -> None:
        """Ensure the probe, which reads no row, says what DuckDB said without its SQL."""
        database = _duckdb(tmp_path / "warehouse.duckdb", "CREATE TABLE modern AS SELECT 1 AS id")

        with pytest.raises(ConnectorError) as stopped:
            DiffEngine.run_from_configs(
                DiffConfig(primary_keys=["id"]), *_sides(database, pushdown=True)
            )

        message = str(stopped.value)
        assert "Table with name legacy does not exist" in message
        assert "LINE 1" not in message
        assert "SELECT" not in message

    def test_it_counts_repeated_keys_exactly_under_a_column_collation(self, tmp_path: Path) -> None:
        """Ensure the keys `A` and `a` in one `NOCASE` column are two keys, as locally."""
        database = _duckdb(
            tmp_path / "warehouse.duckdb",
            "CREATE TABLE legacy (id VARCHAR COLLATE NOCASE, v INTEGER)",
            "CREATE TABLE modern (id VARCHAR COLLATE NOCASE, v INTEGER)",
            "INSERT INTO legacy VALUES ('A', 1), ('a', 2)",
            "INSERT INTO modern VALUES ('A', 1), ('a', 3)",
        )
        config = DiffConfig(primary_keys=["id"])

        pushdown = DiffEngine.run_from_configs(config, *_sides(database, pushdown=True))
        local = DiffEngine.run_from_configs(config, *_sides(database, pushdown=False))

        assert pushdown.summary.model_dump() == local.summary.model_dump()
        assert pushdown.summary.changed_count == 1

    @pytest.mark.parametrize("pushdown", [True, False], ids=["pushdown", "local"])
    def test_it_carries_the_run_record_on_either_engine(
        self, tmp_path: Path, pushdown: bool
    ) -> None:
        """Ensure a run record given to the engine reaches the summary, wherever it compares."""
        database = _pair(tmp_path / "warehouse.duckdb")
        record = RunProvenance(
            veridelta_version="0.0.0", started_at=datetime(2026, 10, 28, tzinfo=UTC)
        )

        result = DiffEngine.run_from_configs(
            DiffConfig(primary_keys=["id"]), *_sides(database, pushdown=pushdown), provenance=record
        )

        assert result.summary.provenance == record
        assert result.summary.column_mismatches == {"tier": 1}

    def test_it_reports_the_same_rules_wherever_it_compares(self, tmp_path: Path) -> None:
        """Ensure a pushdown run and a local run summarize the same rules for each column."""
        database = _pair(tmp_path / "warehouse.duckdb")
        config = DiffConfig(
            primary_keys=["id"],
            rules=[DiffRule(column_names=["tier"], case_insensitive=True)],
        )

        pushdown = DiffEngine.run_from_configs(config, *_sides(database, pushdown=True))
        local = DiffEngine.run_from_configs(config, *_sides(database, pushdown=False))

        assert pushdown.rules_applied == local.rules_applied
        assert [rules.column for rules in local.rules_applied] == list(local.compared_columns)
        assert any(rules.case_insensitive for rules in local.rules_applied)

    def test_only_a_local_run_counts_forgiven_values(self, tmp_path: Path) -> None:
        """Ensure pushdown leaves `forgiven_count` empty under `count_forgiven_values`, as the docs say."""
        database = _pair(tmp_path / "warehouse.duckdb")
        config = DiffConfig(
            primary_keys=["id"],
            rules=[DiffRule(column_names=["tier"], case_insensitive=True)],
            count_forgiven_values=True,
        )

        pushdown = DiffEngine.run_from_configs(config, *_sides(database, pushdown=True))
        local = DiffEngine.run_from_configs(config, *_sides(database, pushdown=False))

        tier_rules = {
            run: next(rules for rules in result.rules_applied if rules.column == "tier")
            for run, result in (("pushdown", pushdown), ("local", local))
        }
        assert tier_rules["pushdown"].forgiven_count is None
        assert tier_rules["local"].forgiven_count is not None
        assert pushdown.summary == local.summary

    def test_it_fetches_a_row_sample_with_values(self, tmp_path: Path) -> None:
        """Ensure `pushdown_sample_rows` brings back the changed row's values."""
        database = _pair(tmp_path / "warehouse.duckdb")
        config = DiffConfig(primary_keys=["id"], pushdown_sample_rows=5)

        result = DiffEngine.run_from_configs(config, *_sides(database, pushdown=True))

        assert result.changed_sample is not None
        assert result.changed_sample.select("id", "tier_source", "tier_target").rows() == [
            (2, "silver", "platinum")
        ]

    def test_it_refuses_an_edit_distance_before_comparing(self, tmp_path: Path) -> None:
        """Ensure the shipped session never runs a distance that counts bytes."""
        database = _pair(tmp_path / "warehouse.duckdb")
        config = DiffConfig(
            primary_keys=["id"],
            rules=[DiffRule(column_names=["tier"], max_levenshtein_distance=1)],
        )

        with pytest.raises(ConfigError, match="counts UTF-8 bytes"):
            DiffEngine.run_from_configs(config, *_sides(database, pushdown=True))

    def test_it_proposes_value_maps_inside_duckdb(self, tmp_path: Path) -> None:
        """Ensure `crosswalk` on a pushdown pair counts its evidence in the database."""
        database = _duckdb(
            tmp_path / "warehouse.duckdb",
            "CREATE TABLE legacy AS SELECT range AS id, CASE WHEN range % 2 = 0 THEN 'M' "
            "ELSE 'F' END AS gender FROM range(20)",
            "CREATE TABLE modern AS SELECT range AS id, CASE WHEN range % 2 = 0 THEN 'Male' "
            "ELSE 'Female' END AS gender FROM range(20)",
        )

        [proposal] = DiffEngine.propose_value_maps_from_configs(
            DiffConfig(primary_keys=["id"]), *_sides(database, pushdown=True)
        )

        assert proposal.value_map == {"M": "Male", "F": "Female"}

    def test_it_checks_a_pushdown_pair_without_comparing(self, tmp_path: Path) -> None:
        """Ensure `validate --schemas` probes both tables and compiles the statements."""
        database = _pair(tmp_path / "warehouse.duckdb")
        source, target = _sides(database, pushdown=True)

        assert (
            DiffEngine.check_configs(DiffConfig(primary_keys=["id"]), source, target, schemas=True)
            == []
        )

    def test_it_describes_a_table_compared_in_place(self, tmp_path: Path) -> None:
        """Ensure `read_schema` reads a pushdown table with the probe a run starts with."""
        database = _pair(tmp_path / "warehouse.duckdb")
        source, _ = _sides(database, pushdown=True)

        assert DiffEngine.read_schema(source) == pl.Schema(
            {"id": pl.Int32(), "tier": pl.String(), "balance": pl.Decimal(3, 1)}
        )

    def test_it_reads_time_in_utc(self, tmp_path: Path) -> None:
        """Ensure each session sets UTC, whatever zone the machine runs in."""
        database = _pair(tmp_path / "warehouse.duckdb")
        session = DuckDBPushdownSession(_sides(database, pushdown=True)[0])
        session.connect()
        try:
            zone = session.execute_pushdown("SELECT current_setting('TimeZone') AS zone")
            assert zone.collect().item() == "UTC"
        finally:
            session.close()

    def test_it_reads_only_files_under_its_folders_when_sandboxed(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Ensure a query reads a file under the folders, and none beside them, even by prefix.

        This is DuckDB's own check of the folders, which holds on Linux and
        macOS, so it runs here on every system.
        """
        monkeypatch.setattr(duckdb_connector, "_FOLDERS_HOLD", True)
        root = tmp_path / "root"
        root.mkdir()
        database = _duckdb(root / "warehouse.duckdb", "CREATE TABLE t AS SELECT 1 AS id")
        (root / "a.csv").write_text("id\n1\n")
        beside = tmp_path / "root-beside"
        beside.mkdir()
        (beside / "secret.txt").write_text("hunter2-do-not-print\n")

        def read(query: str) -> pl.DataFrame:
            connector = DuckDBConnector(DuckDBConfig(database=database, query=query))
            connector.connect()
            return connector.lazyframe().collect()

        with sandboxed([root]):
            inside = read(f"SELECT * FROM read_csv('{root / 'a.csv'}')")
            table = read("SELECT * FROM t")
            with pytest.raises(ConnectorError, match="Permission Error") as refused:
                read(f"SELECT content FROM read_text('{beside / 'secret.txt'}')")
            # A query there only selects, so a SET is refused before it runs, alone
            # or with a SELECT after it. Under that rule, the lock still holds.
            for query in (
                "SET enable_external_access = true",
                "SET enable_external_access = true; SELECT 1 AS id",
            ):
                with pytest.raises(ConnectorError, match="holds a SET statement"):
                    read(query)
            with pytest.raises(duckdb.Error, match="lock"):
                _held(database, root, "SET enable_external_access = true; SELECT 1 AS id")

        assert inside["id"].to_list() == [1]
        assert table["id"].to_list() == [1]
        assert "hunter2" not in str(refused.value)

    def test_it_opens_no_other_file_when_sandboxed_where_duckdbs_folders_do_not_hold(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Ensure a sandboxed file reads its own tables and views, and opens no other file.

        On Windows, DuckDB's check of the folders lets some paths out, so a
        query or a view may open no file at all there, even under the folders.
        DuckDB refuses its file system by name before it resolves the path.
        """
        monkeypatch.setattr(duckdb_connector, "_FOLDERS_HOLD", False)
        root = tmp_path / "root"
        root.mkdir()
        (root / "a.csv").write_text("id\n1\n", encoding="utf-8", newline="")
        _duckdb(root / "other.duckdb", "CREATE TABLE t AS SELECT 1 AS id")
        database = _duckdb(
            root / "warehouse.duckdb",
            "CREATE TABLE t AS SELECT 1 AS id",
            "CREATE VIEW plus AS SELECT id + 1 AS id FROM t",
            f"CREATE VIEW csv AS SELECT * FROM read_csv('{root / 'a.csv'}')",
        )

        def read(table: str | None = None, query: str | None = None) -> pl.DataFrame:
            connector = DuckDBConnector(DuckDBConfig(database=database, table=table, query=query))
            connector.connect()
            return connector.lazyframe().collect()

        disabled = "File system LocalFileSystem has been disabled"
        with sandboxed([root]):
            table = read(table="t")
            view = read(table="plus")
            joined = read(query="SELECT t.id FROM t JOIN plus ON plus.id = t.id + 1")
            with pytest.raises(ConnectorError, match=disabled):
                read(table="csv")
            for query in (
                f"SELECT * FROM read_csv('{root / 'a.csv'}')",
                f"SELECT * FROM glob('{root / '*'}')",
            ):
                with pytest.raises(ConnectorError, match=disabled):
                    read(query=query)
            # A query there only selects. Under that rule, DuckDB still attaches no
            # file, and the lock still holds the setting.
            attach = f"ATTACH '{root / 'other.duckdb'}' AS other; SELECT 1 AS id"
            with pytest.raises(ConnectorError, match="holds an ATTACH statement"):
                read(query=attach)
            with pytest.raises(duckdb.Error, match=disabled):
                _held(database, root, attach)
            with pytest.raises(duckdb.Error, match="lock"):
                _held(database, root, "SET disabled_filesystems = ''; SELECT 1 AS id")
        # Outside the block, a file still reads the files beside it.
        beside = read(table="csv")

        assert table["id"].to_list() == [1]
        assert view["id"].to_list() == [2]
        assert joined["id"].to_list() == [1]
        assert beside["id"].to_list() == [1]

    @pytest.mark.parametrize(
        ("held", "folders_hold"),
        [(False, True), (True, True), (True, False)],
        ids=["beside-the-file", "sandboxed", "sandboxed-where-folders-do-not-hold"],
    )
    def test_it_reads_and_writes_no_persistent_secret(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, held: bool, folders_hold: bool
    ) -> None:
        """Ensure a file's connection lists, stores, and drops no secret in the home folder.

        DuckDB 1.5.0 to 1.5.2 keep persistent secrets in the home folder,
        whatever the folders or the disabled file system say. So without this,
        a `query` or a view could read the user's secret, delete it, or store
        one that each later DuckDB session loads. A secret in memory still works.
        """
        monkeypatch.setattr(duckdb_connector, "_FOLDERS_HOLD", folders_hold)
        home = tmp_path / "home"
        home.mkdir()
        # DuckDB 1.5.0 to 1.5.2 find the home folder only through HOME or
        # USERPROFILE. On Windows, DuckDB reads those through the C runtime,
        # which a change to os.environ after start does not reach, so every
        # connection here is also given the home folder as a setting.
        monkeypatch.setenv("HOME", str(home))
        monkeypatch.setenv("USERPROFILE", str(home))
        connect = duckdb.connect

        def at_home(*args: Any, **kwargs: Any) -> Any:
            kwargs["config"] = {**(kwargs.get("config") or {}), "home_directory": str(home)}
            return connect(*args, **kwargs)

        monkeypatch.setattr(duckdb, "connect", at_home)
        with duckdb.connect() as user:
            user.execute("CREATE PERSISTENT SECRET mine (TYPE http, BEARER_TOKEN 'marker')")
        stored = sorted(home.rglob("*"))
        root = tmp_path / "root"
        root.mkdir()
        database = _duckdb(
            root / "warehouse.duckdb",
            "CREATE TABLE t AS SELECT 1 AS id",
            "CREATE VIEW listed AS SELECT count(*) AS id FROM duckdb_secrets()",
        )

        def read(table: str | None = None, query: str | None = None) -> pl.DataFrame:
            connector = DuckDBConnector(DuckDBConfig(database=database, table=table, query=query))
            if not held:
                connector.connect()
            elif query is None:
                with sandboxed([root]):
                    connector.connect()
            else:
                # A query there only selects, so these reach DuckDB on a connection held alike.
                with (
                    sandboxed([root]),
                    pytest.raises(ConnectorError, match=r"holds an? (CREATE|DROP) statement"),
                ):
                    connector.connect()
                return _held(database, root, query)
            return connector.lazyframe().collect()

        listed = read(table="listed")
        with pytest.raises((ConnectorError, duckdb.Error), match="Persistent secrets are disabled"):
            read(query="CREATE PERSISTENT SECRET planted (TYPE http, BEARER_TOKEN 'p'); SELECT 1")
        with pytest.raises((ConnectorError, duckdb.Error), match="non-existent secret"):
            read(query="DROP PERSISTENT SECRET mine; SELECT 1 AS id")
        in_memory = read(
            query="CREATE SECRET kept (TYPE http, BEARER_TOKEN 'm'); "
            "SELECT count(*) AS id FROM duckdb_secrets()"
        )

        assert [path.name for path in stored] == [".duckdb", "stored_secrets", "mine.duckdb_secret"]
        assert listed["id"].to_list() == [0]
        assert in_memory["id"].to_list() == [1]
        assert sorted(home.rglob("*")) == stored

    def test_it_compares_a_view_that_casts_what_polars_cannot_read(self, tmp_path: Path) -> None:
        """Ensure an INTERVAL column fails the probe by name, and a casting view compares."""
        database = _duckdb(
            tmp_path / "warehouse.duckdb",
            "CREATE TABLE legacy AS SELECT range AS id, to_days(range::INTEGER) AS span "
            "FROM range(3)",
            "CREATE TABLE modern AS SELECT * FROM legacy",
            "CREATE VIEW legacy_text AS SELECT id, CAST(span AS VARCHAR) AS span FROM legacy",
            "CREATE VIEW modern_text AS SELECT id, CAST(span AS VARCHAR) AS span FROM modern",
        )
        config = DiffConfig(
            primary_keys=["id"], rules=[DiffRule(column_names=["span"], ignore=True)]
        )

        with pytest.raises(ConnectorError, match=r"Column 'span' .* INTERVAL.* view"):
            DiffEngine.run_from_configs(config, *_sides(database, pushdown=True))
        result = DiffEngine.run_from_configs(
            DiffConfig(primary_keys=["id"]),
            DuckDBConfig(database=database, table="legacy_text", pushdown=True),
            DuckDBConfig(database=database, table="modern_text", pushdown=True),
        )
        assert result.summary.is_match is True
        assert result.compared_columns == ("span",)


_SPILL = (
    "SELECT count(*) AS n, max(h) AS m FROM (SELECT hash(i) AS h, repeat('x', 50) AS p "
    "FROM range(2000000) AS r(i) ORDER BY h)"
)
"""A sort larger than `_little_memory` allows, so DuckDB spills it to disk.

Without `max(h)`, DuckDB counts the rows and sorts nothing."""


@pytest.fixture
def _little_memory(mocker: MockerFixture) -> None:
    """Open each DuckDB connection with 20 MB and one thread, so `_SPILL` spills.

    A connection's settings lock before any statement runs, so the limit
    goes in with the connection's own settings.
    """
    connect = duckdb.connect

    def opened(*args: Any, **kwargs: Any) -> Any:
        kwargs["config"] = {**kwargs.get("config", {}), "memory_limit": "20MB", "threads": 1}
        return connect(*args, **kwargs)

    mocker.patch.object(duckdb, "connect", side_effect=opened)


def _spilled(database: str) -> Path:
    """Run `_SPILL` on one connection, and return the folder it spills into, still open.

    DuckDB deletes each temporary file when the query ends, and a folder it
    created when the connection closes.
    """
    session = DuckDBPushdownSession(DuckDBConfig(database=database, table="t", pushdown=True))
    session.connect()
    try:
        counted = session.execute_pushdown(_SPILL).collect()
        setting = "SELECT current_setting('temp_directory') AS folder"
        folder = Path(session.execute_pushdown(setting).collect().item())
        assert folder.is_dir()
    finally:
        session.close()
    assert counted["n"].to_list() == [2_000_000]
    return folder


class TestDuckDBFilesBesideTheDatabase:
    """Validate the write-ahead log DuckDB replays and the folder it spills into."""

    @pytest.mark.parametrize("sandbox", [False, True], ids=["own-folder", "sandboxed"])
    def test_it_replays_the_write_ahead_log_beside_the_file(
        self, tmp_path: Path, sandbox: bool
    ) -> None:
        """Ensure rows still in the log are read, on the MCP server too."""
        database = tmp_path / "w.duckdb"
        with duckdb.connect(str(database)) as connection:
            connection.execute("PRAGMA disable_checkpoint_on_shutdown")
            connection.execute("SET checkpoint_threshold = '1TB'")
            connection.execute("CREATE TABLE t AS SELECT 1 AS id")
            connection.execute("CHECKPOINT")
            connection.execute("INSERT INTO t VALUES (2)")
        assert Path(f"{database}.wal").is_file()

        with sandboxed([tmp_path]) if sandbox else nullcontext():
            frame = LoaderFactory.load(DuckDBConfig(database=str(database), table="t")).collect()

        assert sorted(frame["id"].to_list()) == [1, 2]

    @pytest.mark.usefixtures("_little_memory")
    def test_it_spills_into_a_folder_of_its_own(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Ensure a sort larger than memory spills into a folder the read creates and removes.

        DuckDB's own default is the file's path with `duckdb:` before it and
        `.tmp` after it, from the working directory, where no folder is.
        """
        database = _duckdb(tmp_path / "w.duckdb", "CREATE TABLE t AS SELECT 1 AS id")
        monkeypatch.chdir(tmp_path)

        folder = _spilled(database)

        assert not folder.is_relative_to(tmp_path)
        assert not folder.exists()
        assert sorted(path.name for path in tmp_path.iterdir()) == ["w.duckdb"]

    @pytest.mark.skipif(
        sys.platform == "win32", reason="Windows creates a symbolic link only with a privilege."
    )
    @pytest.mark.usefixtures("_little_memory")
    def test_it_writes_through_no_link_in_a_spill_folder_beside_the_file(
        self, tmp_path: Path
    ) -> None:
        """Ensure a file that arrives with a spill folder holding a link changes nothing through it.

        DuckDB opens each spill file by a fixed name without refusing a link,
        so a link under that name in `w.duckdb.tmp` would lead its writes to
        the file the link names.
        """
        database = _duckdb(tmp_path / "w.duckdb", "CREATE TABLE t AS SELECT 1 AS id")
        orders = tmp_path / "orders.csv"
        orders.write_text("id,amount\n1,10\n", encoding="utf-8", newline="")
        beside = tmp_path / "w.duckdb.tmp"
        beside.mkdir()
        for name in ("duckdb_temp_storage_S128K-0.tmp", "duckdb_temp_storage_DEFAULT-0.tmp"):
            (beside / name).symlink_to(orders)

        _spilled(database)

        assert orders.read_bytes() == b"id,amount\n1,10\n"
        assert all((beside / name).is_symlink() for name in os.listdir(beside))

    @pytest.mark.skipif(sys.platform == "win32", reason="Windows allows no `?` in a folder name.")
    @pytest.mark.usefixtures("_little_memory")
    def test_it_reads_and_spills_a_file_in_a_folder_whose_name_holds_a_question_mark(
        self, tmp_path: Path
    ) -> None:
        """Ensure such a file reads and spills, though its logs' paths lie in another folder.

        DuckDB names a log with the suffix before the first `?`, so for
        `q?a/w.duckdb` it lies under `q.wal?a`, which names nothing here.
        """
        written = _duckdb(tmp_path / "w.duckdb", "CREATE TABLE t AS SELECT 1 AS id")
        (tmp_path / "q?a").mkdir()
        database = str(Path(written).rename(tmp_path / "q?a" / "w.duckdb"))

        frame = LoaderFactory.load(DuckDBConfig(database=database, table="t")).collect()
        folder = _spilled(database)

        assert frame["id"].to_list() == [1]
        assert not folder.is_relative_to(tmp_path)
        assert sorted(path.name for path in tmp_path.iterdir()) == ["q?a"]

    @pytest.mark.usefixtures("_little_memory")
    def test_it_spills_into_a_folder_of_the_sandboxs_own(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Ensure the MCP server's reads spill outside the roots, into a folder it removes.

        This holds where DuckDB's folders hold, so it runs here on every system.
        """
        monkeypatch.setattr(duckdb_connector, "_FOLDERS_HOLD", True)
        database = _duckdb(tmp_path / "w.duckdb", "CREATE TABLE t AS SELECT 1 AS id")
        monkeypatch.chdir(tmp_path)

        with sandboxed([tmp_path]):
            folder = _spilled(database)

        assert not folder.is_relative_to(tmp_path)
        assert not folder.exists()
        assert sorted(path.name for path in tmp_path.iterdir()) == ["w.duckdb"]

    @pytest.mark.usefixtures("_little_memory")
    def test_it_spills_nowhere_when_sandboxed_where_duckdbs_folders_do_not_hold(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Ensure a sandboxed query that would spill fails, and leaves no file in the roots.

        On Windows, a sandboxed file opens no other file, and a spill is one.
        """
        monkeypatch.setattr(duckdb_connector, "_FOLDERS_HOLD", False)
        database = _duckdb(tmp_path / "w.duckdb", "CREATE TABLE t AS SELECT 1 AS id")
        monkeypatch.chdir(tmp_path)

        with (
            sandboxed([tmp_path]),
            caplog.at_level(logging.DEBUG, logger="veridelta.connectors"),
            pytest.raises(ConnectorError, match=r"DuckDB mismatch statement on .* failed"),
        ):
            _spilled(database)

        # The error of a statement that reads rows leaves out what DuckDB said; the log has it.
        assert "File system LocalFileSystem has been disabled" in caplog.text
        assert sorted(path.name for path in tmp_path.iterdir()) == ["w.duckdb"]


_CANARY = "CANARY-123-45-6789"
"""A value that must reach no result through a held connection."""

_OTHER_SETTINGS = (
    "Connection Error: Can't open a connection to same database file with a different "
    "configuration than existing connections"
)
"""What DuckDB 1.5.6 answers a connection to an open database that names other settings."""

_RELEASE = "SET GLOBAL motherduck_dbinstance_inactivity_ttl = '0s'"
"""The statement that asks MotherDuck's extension to release a database as its last connection closes."""


class _SignedIn:
    """Stand in for a signed-in MotherDuck connection: a database in memory that takes SaaS mode.

    MotherDuck's extension needs an account to connect. Asked without one,
    version v1.5.6 did this on `SET motherduck_saas_mode = true`: it allowed
    the folder `secret_directory` names, turned off external access and the
    loading of extensions, and locked the configuration. This runs those
    DuckDB statements at the same point, so DuckDB itself answers what they
    hold.

    Asked the same way, the extension kept a database for 15 minutes after
    its last connection closed, and released it at once after `_RELEASE`.
    DuckDB knows no such setting without the extension, so the statement is
    passed to `released`, and each close to `closed`.
    """

    def __init__(
        self,
        connection: duckdb.DuckDBPyConnection,
        released: Callable[[], None],
        closed: Callable[[], None],
    ) -> None:
        """Wrap a connection that has not taken SaaS mode yet, with what to call on a release and on a close."""
        self._connection = connection
        self._released = released
        self._closed = closed

    def execute(self, statement: str) -> Any:
        """Run a statement, or what the extension does in its place."""
        if statement == _RELEASE:
            self._released()
            return None
        if statement != "SET motherduck_saas_mode = true":
            return self._connection.execute(statement)
        (folder,) = self._connection.execute(
            "SELECT current_setting('secret_directory')"
        ).fetchall()[0]
        for each in (
            "SET autoinstall_known_extensions = false",
            "SET autoload_known_extensions = false",
            f"SET allowed_directories = ['{os.path.join(folder, '')}']",
            "SET enable_external_access = false",
            "SET lock_configuration = true",
        ):
            self._connection.execute(each)
        return None

    def close(self) -> None:
        """Close the connection, and say so, as the extension learns of a database's last connection."""
        self._connection.close()
        self._closed()

    def __getattr__(self, name: str) -> Any:
        """Pass every other call to the connection."""
        return getattr(self._connection, name)


@pytest.fixture
def account() -> list[str]:
    """Hold the statements other connections run in the account, which a database opened later has run."""
    return []


@pytest.fixture
def views(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    mocker: MockerFixture,
    account: list[str],
) -> Iterator[list[dict[str, str]]]:
    """Open each MotherDuck database as one in memory, with a table and two views over local files.

    `people` reads a CSV file under `tmp_path`, and `stored` reads the
    folder where DuckDB keeps its stored secrets, in a home folder under
    `tmp_path`. The database's own time zone is Tokyo's.

    A database stays open once a connection has opened it, as
    MotherDuck's extension keeps one for 15 minutes after its last
    connection closes. A later connection reaches the same database, and
    one that names other settings is refused, as DuckDB refuses it. A
    database kept open learns of a table another connection creates only
    later, and here never. One a connection asked the extension to
    release closes with its last connection, and the next connection
    opens it again, with each statement of `account` run.

    Yields:
        list[dict[str, str]]: The settings of each connection asked for, newest last.
    """
    (tmp_path / "people.csv").write_text(f"id,ssn\n1,{_CANARY}\n")
    stored = tmp_path / "home" / ".duckdb" / "stored_secrets"
    stored.mkdir(parents=True)
    (stored / "s3.duckdb_secret").write_text(f"secret={_CANARY}\n")
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    asked: list[dict[str, str]] = []
    kept: dict[str, tuple[dict[str, str], duckdb.DuckDBPyConnection]] = {}
    connections: dict[str, int] = {}
    released: set[str] = set()
    connect = duckdb.connect

    def closed(database: str) -> None:
        connections[database] -= 1
        if database in released and not connections[database]:
            kept.pop(database)[1].close()
            released.remove(database)

    def signed_in(database: str, config: dict[str, str]) -> _SignedIn:
        assert database.startswith("md:")
        asked.append(config)
        if database in kept:
            settings, connection = kept[database]
            if settings != config:
                raise duckdb.ConnectionException(_OTHER_SETTINGS)
            connections[database] += 1
            return _SignedIn(
                connection.cursor(), lambda: released.add(database), lambda: closed(database)
            )
        settings_here: dict[str, str | bool | int | float | list[str]] = {
            key: value for key, value in config.items() if key != "motherduck_token"
        }
        connection = connect(":memory:", config=settings_here | {"TimeZone": "Asia/Tokyo"})
        connection.execute(
            "CREATE TABLE orders AS "
            "SELECT 1 AS id, TIMESTAMPTZ '2026-01-01 09:00:00+09' AS placed_at"
        )
        people = (tmp_path / "people.csv").as_posix()
        connection.execute(f"CREATE VIEW people AS SELECT * FROM read_csv('{people}')")
        connection.execute(
            f"CREATE VIEW stored AS SELECT content FROM read_text('{stored.as_posix()}/*')"
        )
        for statement in account:
            connection.execute(statement)
        kept[database] = (config, connection)
        connections[database] = 1
        return _SignedIn(
            connection.cursor(), lambda: released.add(database), lambda: closed(database)
        )

    mocker.patch.object(duckdb, "connect", side_effect=signed_in)
    yield asked
    for _, connection in kept.values():
        connection.close()


def _read_motherduck(table: str) -> pl.DataFrame:
    """Read one table or view of the MotherDuck database."""
    side = DuckDBConfig(database="md:sales", table=table, motherduck_token="a-token")
    return LoaderFactory.load(side).collect()


@pytest.mark.skipif(
    not duckdb_connector._FOLDERS_HOLD,  # pyright: ignore[reportPrivateUsage] - the hold is DuckDB's folder check
    reason="SaaS mode holds a MotherDuck connection only where DuckDB's folder check holds.",
)
class TestMotherDuckHold:
    """Validate what DuckDB stops on a MotherDuck connection held as `sandboxed` holds one.

    A view in a MotherDuck database runs partly on this machine, as its
    author wrote it, and a configuration can name any database with a token
    of its own.
    """

    def test_a_view_reads_this_machines_files_through_a_connection_that_is_not_held(
        self, views: list[dict[str, str]]
    ) -> None:
        """Ensure the installed DuckDB runs such a view as written, which is why the server holds it.

        This is the control: outside `sandboxed`, as `veridelta run` reads,
        both views return what the files hold.
        """
        assert _read_motherduck("people")["ssn"].to_list() == [_CANARY]
        assert _CANARY in _read_motherduck("stored")["content"][0]
        assert views[-1] == {"motherduck_token": "a-token"}

    def test_a_table_reads_through_a_held_connection(
        self, tmp_path: Path, views: list[dict[str, str]]
    ) -> None:
        """Ensure the hold leaves a table of the database readable, in UTC."""
        with sandboxed([tmp_path]):
            frame = _read_motherduck("orders")

        assert frame.to_dict(as_series=False) == {
            "id": [1],
            "placed_at": [datetime(2026, 1, 1, tzinfo=UTC)],
        }
        assert set(views[-1]) == {"motherduck_token", "temp_directory", "secret_directory"}

    @pytest.mark.parametrize("view", ["people", "stored"])
    def test_a_view_reads_no_file_on_this_machine_through_a_held_connection(
        self, tmp_path: Path, views: list[dict[str, str]], view: str
    ) -> None:
        """Ensure a view over a file under a root, or over DuckDB's stored secrets, is refused.

        The CSV file lies under the folder the block is held to, which a
        MotherDuck connection is not given. SaaS mode allows the folder of
        stored secrets, so the connection opens with that folder moved to an
        empty one of its own.
        """
        with (
            sandboxed([tmp_path]),
            pytest.raises(ConnectorError, match="Permission Error") as refused,
        ):
            _read_motherduck(view)

        assert _CANARY not in str(refused.value)
        assert len(views) == 1

    def test_a_second_connection_reads_through_a_database_another_one_holds(
        self, tmp_path: Path, views: list[dict[str, str]]
    ) -> None:
        """Ensure a database another connection holds open, held and locked, still reads, in UTC, and stays held.

        A read running at the same time keeps it open. DuckDB refuses each
        statement of the hold on a locked configuration, the time zone
        included, so the connector reads the settings before it sets any.
        """
        side = DuckDBConfig(database="md:sales", table="orders", motherduck_token="a-token")
        with sandboxed([tmp_path]):
            first, _ = duckdb_connector._open(side, "a-token")  # pyright: ignore[reportPrivateUsage] - a connection that stays open
            try:
                second = _read_motherduck("orders")
                with pytest.raises(ConnectorError, match="Permission Error"):
                    _read_motherduck("people")
            finally:
                first.close()

        assert second["placed_at"].to_list() == [datetime(2026, 1, 1, tzinfo=UTC)]
        assert views[0] == views[1] == views[2]

    def test_a_later_read_finds_a_table_created_since_the_first(
        self, tmp_path: Path, views: list[dict[str, str]], account: list[str]
    ) -> None:
        """Ensure each read opens the database again, so a table created in between is there.

        The hold asks MotherDuck's extension to release the database as its
        last connection closes. Left open, the database would read the new
        table as one that does not exist, as the next test shows.
        """
        with sandboxed([tmp_path]):
            first = _read_motherduck("orders")
        account.append("CREATE TABLE refunds AS SELECT 7 AS id")
        with sandboxed([tmp_path]):
            later = _read_motherduck("refunds")

        assert first["id"].to_list() == [1]
        assert later["id"].to_list() == [7]
        assert views[0] == views[1]

    def test_a_database_kept_open_does_not_find_a_table_created_since(
        self, views: list[dict[str, str]], account: list[str]
    ) -> None:
        """Ensure the stand-in keeps a database open unless a connection asks otherwise.

        This is the control: outside `sandboxed`, no statement asks for a
        release, so the database of the first read answers the second.
        """
        assert _read_motherduck("orders")["id"].to_list() == [1]
        account.append("CREATE TABLE refunds AS SELECT 7 AS id")

        with pytest.raises(ConnectorError, match="refunds"):
            _read_motherduck("refunds")

        assert views[0] == views[1] == {"motherduck_token": "a-token"}

    def test_a_database_open_outside_the_block_is_not_read_inside_it(
        self, tmp_path: Path, views: list[dict[str, str]]
    ) -> None:
        """Ensure a database some connection opened without the hold is refused, never read as it is.

        DuckDB opens no connection to an open database with other settings,
        and a held connection names folders of its own. So in one process a
        MotherDuck database is read held or not held. The server reads every
        side held.
        """
        assert _read_motherduck("orders")["id"].to_list() == [1]

        with (
            sandboxed([tmp_path]),
            pytest.raises(ConnectorError, match="with a different configuration"),
        ):
            _read_motherduck("orders")

        assert len(views) == 2

    def test_a_held_connection_keeps_its_folders_out_of_the_roots_and_the_home_folder(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, views: list[dict[str, str]]
    ) -> None:
        """Ensure a held connection spills, and keeps secrets, only under a folder the process creates.

        DuckDB's own defaults are `.tmp` in the working directory, which is
        the server's first root, and `.duckdb/stored_secrets` in the home
        folder. DuckDB is asked for both first, of another database.
        """
        monkeypatch.chdir(tmp_path)
        plain = duckdb.connect("md:other", config={"motherduck_token": "a-token"})
        defaults = plain.execute(
            "SELECT current_setting('temp_directory'), current_setting('secret_directory')"
        ).fetchall()[0]

        with sandboxed([tmp_path]):
            _read_motherduck("orders")

        spill, secrets = (Path(views[-1][name]) for name in ("temp_directory", "secret_directory"))
        assert defaults[0] == ".tmp"
        assert Path(defaults[1]) == tmp_path / "home" / ".duckdb" / "stored_secrets"
        assert secrets == spill / "secrets"
        assert spill.is_dir()
        assert not spill.is_relative_to(tmp_path.resolve())
        assert sorted(path.name for path in tmp_path.iterdir()) == ["home", "people.csv"]


class TestMotherDuckHoldWithoutFolders:
    """Validate the hold on a MotherDuck connection where DuckDB's folder check does not hold, as on Windows.

    SaaS mode holds a connection by that check, and DuckDB there resolves a
    path before it refuses it. So DuckDB's own settings hold the connection
    in SaaS mode's place, with its file system on this machine disabled.
    The folder check is said not to hold, so these run on every system.
    """

    @pytest.fixture(autouse=True)
    def _without_folders(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Say that DuckDB's folder check does not hold on this system."""
        monkeypatch.setattr(duckdb_connector, "_FOLDERS_HOLD", False)

    def test_a_table_reads_through_a_held_connection(
        self, tmp_path: Path, views: list[dict[str, str]]
    ) -> None:
        """Ensure the hold leaves a table of the database readable, in UTC, with the same folders named."""
        with sandboxed([tmp_path]):
            frame = _read_motherduck("orders")

        assert frame.to_dict(as_series=False) == {
            "id": [1],
            "placed_at": [datetime(2026, 1, 1, tzinfo=UTC)],
        }
        assert set(views[-1]) == {"motherduck_token", "temp_directory", "secret_directory"}

    @pytest.mark.parametrize("view", ["people", "stored"])
    def test_a_view_opens_no_file_through_a_held_connection(
        self, tmp_path: Path, views: list[dict[str, str]], view: str
    ) -> None:
        """Ensure DuckDB refuses a view over a file by the file system's name, before it resolves the path.

        The CSV file lies under the folder the block is held to, and the
        other view lists the folder of DuckDB's stored secrets.
        """
        with (
            sandboxed([tmp_path]),
            pytest.raises(
                ConnectorError, match="File system LocalFileSystem has been disabled"
            ) as refused,
        ):
            _read_motherduck(view)

        assert _CANARY not in str(refused.value)
        assert len(views) == 1

    def test_a_second_connection_reads_through_a_database_another_one_holds(
        self, tmp_path: Path, views: list[dict[str, str]]
    ) -> None:
        """Ensure a database another connection holds open that way still reads, and stays held."""
        side = DuckDBConfig(database="md:sales", table="orders", motherduck_token="a-token")
        with sandboxed([tmp_path]):
            first, _ = duckdb_connector._open(side, "a-token")  # pyright: ignore[reportPrivateUsage] - a connection that stays open
            try:
                second = _read_motherduck("orders")
                with pytest.raises(ConnectorError, match="LocalFileSystem has been disabled"):
                    _read_motherduck("people")
            finally:
                first.close()

        assert second["placed_at"].to_list() == [datetime(2026, 1, 1, tzinfo=UTC)]
        assert views[0] == views[1] == views[2]

    def test_a_later_read_finds_a_table_created_since_the_first(
        self, tmp_path: Path, views: list[dict[str, str]], account: list[str]
    ) -> None:
        """Ensure this hold asks MotherDuck's extension to release the database too."""
        with sandboxed([tmp_path]):
            first = _read_motherduck("orders")
        account.append("CREATE TABLE refunds AS SELECT 7 AS id")
        with sandboxed([tmp_path]):
            later = _read_motherduck("refunds")

        assert first["id"].to_list() == [1]
        assert later["id"].to_list() == [7]

    def test_a_held_connection_spills_nowhere(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, views: list[dict[str, str]]
    ) -> None:
        """Ensure a held connection leaves no file under the root, the working directory."""
        monkeypatch.chdir(tmp_path)

        with sandboxed([tmp_path]):
            _read_motherduck("orders")

        assert sorted(path.name for path in tmp_path.iterdir()) == ["home", "people.csv"]
