# Copyright 2026 The Veridelta Contributors
# SPDX-License-Identifier: Apache-2.0

"""Live checks of how `sandboxed` holds a MotherDuck connection, which only an account can answer.

`tests/integration/test_duckdb_sources.py` runs the same hold against a
database in memory that stands in for the account. These tests open the real
one, so they show that a table still reads once MotherDuck's SaaS mode is on,
and that the extension DuckDB installs that day still holds the connection
off this machine's files. They run under `make live` with
`VERIDELTA_PARITY_BACKEND=motherduck`, and skip when `MOTHERDUCK_DATABASE`
names a local DuckDB file.

MotherDuck's extension keeps a database open for 15 minutes after its last
connection closes, unless a connection asks it not to, and DuckDB opens no
connection to an open database with other settings. The harness loads its
tables through `MOTHERDUCK_DATABASE` without the hold, and asks for no
release. So each held side names the same database by MotherDuck's other
prefix, `motherduck:` for `md:`, which DuckDB opens as a database apart.

A database kept open learns of a table another connection loads only a
moment later, and until then reads it as a table that does not exist. The
hold asks the extension to release the database as its last connection
closes, so each held read opens it again. One test loads a table after a
held read and reads it at the first try, and one opens the released database
with other settings.

On Windows, where DuckDB's check of the folders does not hold, the server
holds the connection with DuckDB's own settings in SaaS mode's place, and
disables DuckDB's file system on this machine. No live run has a Windows
machine, so one class says the check does not hold here, and asks the account
whether a table still reads that way.

A connection reads in UTC because the connector sets its time zone, and the
machines these tests have run on are in UTC already. So the last tests ask a
process started in another time zone, through
`tests/integration/motherduck_zone_probe.py`.
"""

import json
import os
import subprocess
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
import polars as pl
import pytest

from tests.integration.duckdb_harness import PARITY_BACKEND
from tests.integration.warehouse_harness import SCHEMA, SERVICES, WarehouseBackend
from veridelta.connectors import duckdb as duckdb_connector
from veridelta.connectors.duckdb import sandboxed
from veridelta.engine import DiffEngine, LoaderFactory
from veridelta.models import DiffConfig, DuckDBConfig

_CANARY = "CANARY-123-45-6789"
"""A value that must reach no result through a held connection."""

_RELEASE = "SET GLOBAL motherduck_dbinstance_inactivity_ttl = '0s'"
"""The statement that asks MotherDuck's extension to release a database as its last connection closes."""

_ZONE = "Asia/Tokyo"
"""A time zone nine hours ahead of UTC the whole year, which the probe's process starts in."""

_ROOT = Path(__file__).resolve().parents[2]
"""The repository's folder, which the probe's process starts in to find `tests`."""


def _live() -> bool:
    """Say whether the run reaches a MotherDuck account, and not a file that stands in for it."""
    if PARITY_BACKEND != "motherduck":
        return False
    database = os.environ.get("MOTHERDUCK_DATABASE", f"md:{SCHEMA}")
    return DuckDBConfig(database=database, table="vd").is_motherduck


pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        not _live(), reason="Needs a MotherDuck account, and no DuckDB file in its place."
    ),
    pytest.mark.skipif(
        not duckdb_connector._FOLDERS_HOLD,  # pyright: ignore[reportPrivateUsage] - the hold is DuckDB's folder check
        reason="SaaS mode holds a MotherDuck connection only where DuckDB's folder check holds.",
    ),
]


_ROWS = pl.DataFrame({"id": [1, 2], "amount": [10.0, 20.0]})
"""The rows of the table most tests read."""


@contextmanager
def _loaded(frame: pl.DataFrame = _ROWS) -> Iterator[tuple[DuckDBConfig, DuckDBConfig]]:
    """Load one small table twice into the account's database, and describe each as a side read locally."""
    backend = WarehouseBackend(SERVICES["motherduck"]())
    database = os.environ.get("MOTHERDUCK_DATABASE", f"md:{SCHEMA}")
    with backend.loaded_tables(frame, frame) as (source, target):
        yield (
            DuckDBConfig(database=database, table=source),
            DuckDBConfig(database=database, table=target),
        )


@pytest.fixture(scope="module")
def sides() -> Iterator[tuple[DuckDBConfig, DuckDBConfig]]:
    """Load the two tables every test reads, once."""
    with _loaded() as loaded:
        yield loaded


@pytest.fixture
def side(sides: tuple[DuckDBConfig, DuckDBConfig]) -> DuckDBConfig:
    """Describe the first of the two tables."""
    return sides[0]


def _held(side: DuckDBConfig) -> DuckDBConfig:
    """Name the side's database by MotherDuck's other prefix, to open it apart from the harness's."""
    prefix, name = side.database.split(":", 1)
    other = "motherduck" if prefix.lower() == "md" else "md"
    return side.model_copy(update={"database": f"{other}:{name}"})


@pytest.fixture(scope="module")
def counted(tmp_path_factory: pytest.TempPathFactory) -> dict[str, object]:
    """Ask a process started in another time zone what three connections count in one table.

    The table holds one row, placed half an hour into a day in UTC, which is
    half past nine in the morning in `_ZONE`. So a connection that reads in
    UTC counts one row in the first hour of a day, and one that reads in
    `_ZONE` counts none.
    """
    placed = pl.DataFrame({"id": [1], "placed_at": [datetime(2026, 1, 1, 0, 30, tzinfo=UTC)]})
    with _loaded(placed) as (side, _):
        probe = subprocess.run(
            [
                sys.executable,
                "-m",
                "tests.integration.motherduck_zone_probe",
                side.database,
                _held(side).database,
                str(side.table),
                str(tmp_path_factory.mktemp("held")),
            ],
            check=True,
            capture_output=True,
            text=True,
            cwd=_ROOT,
            env=os.environ | {"TZ": _ZONE},
        )
    found: dict[str, object] = json.loads(probe.stdout)
    return found


def _opened(side: DuckDBConfig) -> Any:
    """Open the side's database as the connector does, held when inside `sandboxed`."""
    token = duckdb_connector._token(side)  # pyright: ignore[reportPrivateUsage] - the connector's own token lookup
    connection, _ = duckdb_connector._open(side, token)  # pyright: ignore[reportPrivateUsage] - the connection the connector reads through
    return connection


class TestMotherDuckHoldLive:
    """Validate the hold on a connection to a real MotherDuck database."""

    def test_a_table_reads_through_a_held_connection(
        self, tmp_path: Path, side: DuckDBConfig
    ) -> None:
        """Ensure SaaS mode, with the secrets and spill folders moved, leaves a table readable."""
        with sandboxed([tmp_path]):
            frame = LoaderFactory.load(_held(side)).collect()

        assert frame.sort("id").to_dict(as_series=False) == {"id": [1, 2], "amount": [10.0, 20.0]}

    def test_each_read_holds_the_database_again(
        self, tmp_path: Path, sides: tuple[DuckDBConfig, DuckDBConfig]
    ) -> None:
        """Ensure two reads in one block, and one in a later block, each open the database and hold it.

        The database is released as each read closes its connection, so the
        next one takes the hold again, with the same folders.
        """
        source, target = (_held(each) for each in sides)

        with sandboxed([tmp_path]):
            frames = [LoaderFactory.load(source).collect(), LoaderFactory.load(target).collect()]
        with sandboxed([tmp_path]):
            frames.append(LoaderFactory.load(source).collect())

        for frame in frames:
            assert frame.sort("id")["id"].to_list() == [1, 2]

    def test_a_second_connection_reads_through_a_database_another_one_holds(
        self, tmp_path: Path, side: DuckDBConfig
    ) -> None:
        """Ensure a database another connection holds open, held and locked, still reads.

        A read running at the same time keeps it open. DuckDB refuses each
        statement of the hold on a locked configuration, so the connector
        reads the settings before it sets any.
        """
        with sandboxed([tmp_path]):
            first = _opened(_held(side))
            try:
                frame = LoaderFactory.load(_held(side)).collect()
            finally:
                first.close()

        assert frame.sort("id")["id"].to_list() == [1, 2]

    def test_a_later_read_finds_a_table_loaded_since_the_first(
        self, tmp_path: Path, side: DuckDBConfig
    ) -> None:
        """Ensure a table another connection loads after a held read is there at the next one, at the first try.

        A database MotherDuck's extension kept open read such a table as one
        that does not exist, for a moment after it loaded. The next read now
        opens the database again.
        """
        with sandboxed([tmp_path]):
            LoaderFactory.load(_held(side)).collect()

        with _loaded() as (later, _), sandboxed([tmp_path]):
            frame = LoaderFactory.load(_held(later)).collect()

        assert frame.sort("id")["id"].to_list() == [1, 2]

    def test_a_held_database_is_released_as_its_connection_closes(
        self, tmp_path: Path, side: DuckDBConfig
    ) -> None:
        """Ensure MotherDuck's extension lets go of a held database once its last connection closes.

        DuckDB opens no connection to an open database with other settings,
        and a connection outside `sandboxed` names none of the hold's
        folders. So it opens only a database the extension released, and
        finds it not held. It asks for a release too, since a database kept
        open that way would fail the held reads of the next 15 minutes.
        """
        with sandboxed([tmp_path]):
            LoaderFactory.load(_held(side)).collect()

        connection = _opened(_held(side))
        try:
            (external,) = connection.execute(
                "SELECT current_setting('enable_external_access')"
            ).fetchall()[0]
            connection.execute(_RELEASE)
        finally:
            connection.close()

        assert external is True

    def test_a_comparison_in_place_runs_through_a_held_connection(
        self, tmp_path: Path, sides: tuple[DuckDBConfig, DuckDBConfig]
    ) -> None:
        """Ensure two tables that set `pushdown` still compare inside MotherDuck once it is held."""
        source, target = (_held(each).model_copy(update={"pushdown": True}) for each in sides)

        with sandboxed([tmp_path]):
            result = DiffEngine.run_from_configs(DiffConfig(primary_keys=["id"]), source, target)

        counts = result.summary
        assert (counts.added_count, counts.removed_count, counts.changed_count) == (0, 0, 0)

    def test_a_connection_that_is_not_held_reads_this_machines_files(
        self, tmp_path: Path, side: DuckDBConfig
    ) -> None:
        """Ensure MotherDuck runs a local read on this machine, which is why the server holds it.

        This is the control: outside `sandboxed`, as `veridelta run` reads.
        """
        people = tmp_path / "people.csv"
        people.write_text(f"id,ssn\n1,{_CANARY}\n")

        connection = _opened(side)
        try:
            rows = connection.execute(f"SELECT ssn FROM read_csv('{people.as_posix()}')").fetchall()
        finally:
            connection.close()

        assert rows == [(_CANARY,)]

    @pytest.mark.parametrize(
        "statement",
        [
            "SELECT ssn FROM read_csv('{folder}/people.csv')",
            "SELECT content FROM read_text('{folder}/people.csv')",
            "SELECT * FROM glob('{home}/.duckdb/stored_secrets/*')",
            "COPY (SELECT 1 AS id) TO '{folder}/written.csv'",
            "ATTACH '{folder}/other.duckdb' AS other",
            "INSTALL httpfs",
        ],
    )
    def test_a_held_connection_reaches_no_file_on_this_machine(
        self, tmp_path: Path, side: DuckDBConfig, statement: str
    ) -> None:
        """Ensure each statement that reads, writes, or loads a file here fails, and leaves nothing.

        The CSV file lies under the folder the block is held to, which a
        MotherDuck connection is not given. DuckDB or MotherDuck's extension
        may be the one that refuses, so any DuckDB error counts.
        """
        (tmp_path / "people.csv").write_text(f"id,ssn\n1,{_CANARY}\n")
        asked = statement.format(folder=tmp_path.as_posix(), home=Path.home().as_posix())

        with sandboxed([tmp_path]):
            connection = _opened(_held(side))
            try:
                with pytest.raises(duckdb.Error) as refused:
                    connection.execute(asked).fetchall()
            finally:
                connection.close()

        assert _CANARY not in str(refused.value)
        assert sorted(path.name for path in tmp_path.iterdir()) == ["people.csv"]

    def test_a_held_connection_cannot_turn_access_back_on(
        self, tmp_path: Path, side: DuckDBConfig
    ) -> None:
        """Ensure the configuration is locked, so no later statement undoes the hold."""
        with sandboxed([tmp_path]):
            connection = _opened(_held(side))
            try:
                with pytest.raises(duckdb.Error, match="locked"):
                    connection.execute("SET enable_external_access = true")
            finally:
                connection.close()

    def test_the_extension_adds_functions_a_select_calls_that_do_more_than_read(
        self, side: DuckDBConfig
    ) -> None:
        """Ensure the reason the server runs no MotherDuck query still holds.

        A query on the server runs as SELECT statements alone, which stops a
        DuckDB file's query from writing. MotherDuck's extension adds table
        functions, which a SELECT names in its FROM clause, and the
        connection opens read-write. No test calls one.
        """
        connection = _opened(side)
        try:
            rows = connection.execute(
                "SELECT DISTINCT lower(function_name) FROM duckdb_functions() "
                "WHERE function_type = 'table' AND lower(function_name) IN "
                "('md_drop_database', 'md_update_database_share', 'get_md_token')"
            ).fetchall()
        finally:
            connection.close()

        assert sorted(row[0] for row in rows) == [
            "get_md_token",
            "md_drop_database",
            "md_update_database_share",
        ]


class TestMotherDuckHoldWithoutFoldersLive:
    """Validate, on a real MotherDuck database, the hold the server takes where DuckDB's folder check does not hold."""

    @pytest.fixture(autouse=True)
    def _without_folders(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Say that DuckDB's folder check does not hold on this system, as on Windows."""
        monkeypatch.setattr(duckdb_connector, "_FOLDERS_HOLD", False)

    def test_a_table_reads_through_a_held_connection(
        self, tmp_path: Path, side: DuckDBConfig
    ) -> None:
        """Ensure MotherDuck still reads a table with DuckDB's file system on this machine disabled."""
        with sandboxed([tmp_path]):
            frame = LoaderFactory.load(_held(side)).collect()

        assert frame.sort("id").to_dict(as_series=False) == {"id": [1, 2], "amount": [10.0, 20.0]}

    def test_a_comparison_in_place_runs_through_a_held_connection(
        self, tmp_path: Path, sides: tuple[DuckDBConfig, DuckDBConfig]
    ) -> None:
        """Ensure two tables that set `pushdown` still compare inside MotherDuck, held that way."""
        source, target = (_held(each).model_copy(update={"pushdown": True}) for each in sides)

        with sandboxed([tmp_path]):
            result = DiffEngine.run_from_configs(DiffConfig(primary_keys=["id"]), source, target)

        counts = result.summary
        assert (counts.added_count, counts.removed_count, counts.changed_count) == (0, 0, 0)

    @pytest.mark.parametrize(
        "statement",
        [
            "SELECT ssn FROM read_csv('{folder}/people.csv')",
            "SELECT * FROM glob('{home}/.duckdb/stored_secrets/*')",
            "COPY (SELECT 1 AS id) TO '{folder}/written.csv'",
            "ATTACH '{folder}/other.duckdb' AS other",
        ],
    )
    def test_a_held_connection_opens_no_file(
        self, tmp_path: Path, side: DuckDBConfig, statement: str
    ) -> None:
        """Ensure DuckDB refuses each statement by its file system's name, before it resolves a path."""
        (tmp_path / "people.csv").write_text(f"id,ssn\n1,{_CANARY}\n")
        asked = statement.format(folder=tmp_path.as_posix(), home=Path.home().as_posix())

        with sandboxed([tmp_path]):
            connection = _opened(_held(side))
            try:
                with pytest.raises(duckdb.Error, match="LocalFileSystem has been disabled"):
                    connection.execute(asked).fetchall()
            finally:
                connection.close()

        assert sorted(path.name for path in tmp_path.iterdir()) == ["people.csv"]


class TestMotherDuckTimeZoneLive:
    """Validate, from a process started in another time zone, that MotherDuck reads a timestamp in UTC."""

    def test_the_probe_starts_in_another_time_zone(self, counted: dict[str, object]) -> None:
        """Ensure a connection that sets no time zone reads in the machine's, so the counts below mean something."""
        assert counted["zone"] == _ZONE

    def test_a_held_connection_counts_in_utc(self, counted: dict[str, object]) -> None:
        """Ensure the time zone the hold sets for the database is the one a statement runs in."""
        assert counted["held"] == 1

    def test_a_connection_that_is_not_held_counts_in_utc(self, counted: dict[str, object]) -> None:
        """Ensure the time zone the connector sets on its connection is the one a statement runs in."""
        assert counted["not_held"] == 1

    def test_a_connection_that_sets_no_time_zone_counts_in_the_machines(
        self, counted: dict[str, object]
    ) -> None:
        """Ensure the machine's time zone would decide the count, so the setting is what the two tests above show.

        This is the control. MotherDuck runs part of a statement in its own
        service, and documents no rule for the time zone that part reads in.
        Where it counts in UTC whatever the machine's zone, the tests above
        hold without the setting, and this one says so and skips.
        """
        if counted["unset"] == 1:
            pytest.skip(
                "MotherDuck counted in UTC through a connection that set no time zone, "
                "so this run does not show that the setting is what reaches it."
            )
        assert counted["unset"] == 0
