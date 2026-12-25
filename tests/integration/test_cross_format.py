# Copyright 2026 The Veridelta Contributors
# SPDX-License-Identifier: Apache-2.0

"""Hold one table to itself across every format a side reads, with no rule.

Two CSV files settle a column's type together. Any other pair does not: a CSV
file against a Parquet file, a workbook against a JSON Lines file, a file
against a table. There each side keeps the types its own format gives it, and
the engine's rule for two types decides. So one table is written once in each
file format and into a DuckDB and a SQLite table, and every side is compared
with every other, in both directions: first as it is, where the pair must
match, then against a copy with one cell changed in each column, where the
pair must report those cells and no other.
"""

from __future__ import annotations

import contextlib
import sqlite3
from datetime import date, datetime
from itertools import product
from typing import TYPE_CHECKING, Final, get_args
from urllib.parse import quote

import duckdb
import polars as pl
import pytest

from tests.integration.seeded_drift import (
    A_JSON_FILE_HOLDS_NO_DATE,
    FILE_SUFFIXES,
    FILE_WRITERS,
    JSON_READS_A_DATE,
)
from veridelta.engine import DiffEngine
from veridelta.models import (
    DatabaseConfig,
    DiffConfig,
    DuckDBConfig,
    SourceConfig,
    SourceRef,
    SourceType,
)

if TYPE_CHECKING:
    from pathlib import Path

    from _pytest.mark import ParameterSet

pytestmark = [
    pytest.mark.integration,
    pytest.mark.only_on("duckdb", reason="Each side is read by the local engine, on any backend."),
]

_ROWS: Final = 12
_CHANGED: Final = 1
"""The key of the row whose every column the changed copy changes."""

_SCHEMA: Final = {
    "id": pl.Int64(),
    "quantity": pl.Int64(),
    "amount": pl.Float64(),
    "code": pl.String(),
    "day": pl.Date(),
    "stamp": pl.Datetime("us"),
    "flag": pl.Boolean(),
    "note": pl.String(),
}
"""A key, an integer, an amount with two decimals, a zero-padded code, a date, a timestamp,
a boolean, and text."""

_COLUMNS: Final = tuple(name for name in _SCHEMA if name != "id")

_DDL: Final = {
    "duckdb": "id BIGINT, quantity BIGINT, amount DOUBLE, code VARCHAR, day DATE, "
    "stamp TIMESTAMP, flag BOOLEAN, note VARCHAR",
    "sqlite": "id INTEGER, quantity INTEGER, amount REAL, code TEXT, day DATE, "
    "stamp DATETIME, flag BOOLEAN, note TEXT",
}
"""The column types of each table, which are the ones a migration would declare."""

FILES: Final = tuple(sorted(get_args(SourceType)))
SIDES: Final = (*FILES, *_DDL)
"""Every kind of side: each file format, a DuckDB table, and a SQLite table."""

_UNTYPED: Final = frozenset({"csv", "json", "ndjson"})
"""The formats that hold a date and a timestamp as text, with no type."""


def _table(*, changed: bool) -> pl.DataFrame:
    """Build the table, with one NULL in each column, and one changed cell in each when asked.

    The changed row loses the zeros of its code, moves its date and its
    timestamp, flips its flag, and loses its note.
    """
    rows = range(_ROWS)
    frame = pl.DataFrame(
        {
            "id": list(rows),
            "quantity": [None if row == 3 else row * 7 for row in rows],
            "amount": [None if row == 4 else round(10.5 + row * 1.1, 2) for row in rows],
            "code": [None if row == 5 else f"{row:05d}" for row in rows],
            "day": [None if row == 6 else date(2026, 1, 1 + row) for row in rows],
            "stamp": [
                None if row == 7 else datetime(2026, 1, 1 + row, 10, 30, row) for row in rows
            ],
            "flag": [None if row == 8 else row % 2 == 0 for row in rows],
            "note": [None if row == 9 else f"order {row}" for row in rows],
        },
        schema=_SCHEMA,
    )
    if not changed:
        return frame
    seeds: dict[str, pl.Expr] = {
        "quantity": pl.lit(8, dtype=pl.Int64()),
        "amount": pl.lit(11.61),
        "code": pl.lit("1"),
        "day": pl.lit(date(2026, 2, 2)),
        "stamp": pl.lit(datetime(2026, 1, 2, 10, 30, 2)),
        "flag": pl.lit(value=True),
        "note": pl.lit(None, dtype=pl.String()),
    }
    return frame.with_columns(
        pl.when(pl.col("id") == _CHANGED).then(value).otherwise(pl.col(name)).alias(name)
        for name, value in seeds.items()
    )


def _stored(frame: pl.DataFrame) -> list[tuple[object, ...]]:
    """Return a frame's rows as SQLite stores them: a date and a timestamp as ISO text."""
    return frame.with_columns(
        pl.col("day").dt.to_string("%Y-%m-%d"),
        pl.col("stamp").dt.to_string("%Y-%m-%d %H:%M:%S"),
    ).rows()


def _write(kind: str, frame: pl.DataFrame, folder: Path, name: str) -> SourceRef:
    """Write the table as one kind of side, and return the side that reads it."""
    marks = ", ".join("?" * len(_SCHEMA))
    if kind == "duckdb":
        path = folder / f"{name}.duckdb"
        with duckdb.connect(str(path)) as table:
            table.execute(f"CREATE TABLE orders ({_DDL[kind]})")
            table.executemany(f"INSERT INTO orders VALUES ({marks})", frame.rows())
        return DuckDBConfig(database=str(path), table="orders")
    if kind == "sqlite":
        path = folder / f"{name}.db"
        with contextlib.closing(sqlite3.connect(path)) as connection, connection:
            connection.execute(f"CREATE TABLE orders ({_DDL[kind]})")
            connection.executemany(f"INSERT INTO orders VALUES ({marks})", _stored(frame))
        return DatabaseConfig(uri="sqlite://" + quote(str(path)), table="orders")
    path = folder / f"{name}.{FILE_SUFFIXES.get(kind, kind)}"
    FILE_WRITERS[kind](frame, path)
    return SourceConfig(path=str(path))


def _declared(side: SourceRef) -> SourceRef:
    """Name the date and the timestamp of a side whose format holds each as text."""
    if isinstance(side, SourceConfig) and side.format in _UNTYPED:
        types = {"day": "Date", "stamp": "Datetime"}
        return side.model_copy(update={"options": {"schema_overrides": types}})
    return side


class _Sides:
    """Writes each kind of side once, as it is and with its changed cells."""

    def __init__(self, folder: Path) -> None:
        self._folder = folder
        self._written: dict[tuple[str, bool], SourceRef] = {}

    def get(self, kind: str, *, changed: bool = False) -> SourceRef:
        """Return the side of one kind, written on first use."""
        if kind == "excel":
            pytest.importorskip("fastexcel")
            pytest.importorskip("xlsxwriter")
        if (kind, changed) not in self._written:
            name = f"{kind}-changed" if changed else kind
            self._written[kind, changed] = _write(kind, _table(changed=changed), self._folder, name)
        return self._written[kind, changed]


@pytest.fixture(scope="module")
def sides(tmp_path_factory: pytest.TempPathFactory) -> _Sides:
    """Return the sides of this module, each written once."""
    return _Sides(tmp_path_factory.mktemp("sides"))


def _text_written_two_ways(source: str, target: str) -> bool:
    """Whether two sides both hold the timestamp as text, and write it two ways.

    Polars writes a timestamp to a CSV file as `2026-01-02T10:30:01.000000`
    and to a JSON file as `2026-01-02 10:30:01`. Neither file holds a type,
    so the comparison has two texts, which differ.
    """
    return {source, target} <= _UNTYPED and (source == "csv") != (target == "csv")


def _differing(source: SourceRef, target: SourceRef) -> dict[str, list[int]]:
    """Compare two sides on `id` with no rule, and return the differing keys of each column."""
    result = DiffEngine.run_from_configs(DiffConfig(primary_keys=["id"]), source, target)
    assert (result.summary.added_count, result.summary.removed_count) == (0, 0)
    assert set(result.compared_columns) == set(_COLUMNS)
    keys = {name: sorted(result.get_mismatches(name)["id"].to_list()) for name in _COLUMNS}
    return {name: differing for name, differing in keys.items() if differing}


_EVERY_STAMP: Final = [row for row in range(_ROWS) if row != 7]
"""The keys of the rows that hold a timestamp."""


def test_every_kind_of_file_is_a_side_here() -> None:
    """Ensure a format added to the loaders joins the pairs below."""
    assert set(FILES) == set(FILE_WRITERS)


@pytest.mark.parametrize(("source", "target"), list(product(SIDES, SIDES)))
class TestOneTableInTwoFormats:
    """Every pair of sides, in both directions, with the types each format gives."""

    def test_the_table_matches_itself(self, sides: _Sides, source: str, target: str) -> None:
        """Ensure no pair of formats reports a difference the table does not hold.

        One pair of formats does, and is pinned here as a known limit: a
        timestamp that both files hold as text, written two ways. Naming the
        column's type on both sides compares the timestamps, as
        `TestOneTableWithItsTypesNamed` shows.
        """
        differing = _differing(sides.get(source), sides.get(target))

        if _text_written_two_ways(source, target):
            assert differing == {"stamp": _EVERY_STAMP}
        else:
            assert differing == {}

    def test_a_changed_cell_in_each_column_is_reported(
        self, sides: _Sides, source: str, target: str
    ) -> None:
        """Ensure every pair of formats reports the one changed cell of each column."""
        differing = _differing(sides.get(source), sides.get(target, changed=True))

        expected = {name: [_CHANGED] for name in _COLUMNS}
        if _text_written_two_ways(source, target):
            expected["stamp"] = _EVERY_STAMP
        assert differing == expected


def _named(source: str, target: str) -> ParameterSet:
    """Return a pair for the class below, skipped where a JSON file cannot name its date."""
    without = "json" in (source, target) and not JSON_READS_A_DATE
    return pytest.param(
        source, target, marks=pytest.mark.skipif(without, reason=A_JSON_FILE_HOLDS_NO_DATE)
    )


@pytest.mark.parametrize(
    ("source", "target"),
    [_named(*pair) for pair in product(SIDES, SIDES) if _UNTYPED.intersection(pair)],
)
class TestOneTableWithItsTypesNamed:
    """Every pair with a text format in it, once that side names its date and timestamp."""

    def test_the_table_matches_itself(self, sides: _Sides, source: str, target: str) -> None:
        """Ensure a side that names its types matches every other side, text formats included."""
        differing = _differing(_declared(sides.get(source)), _declared(sides.get(target)))

        assert differing == {}

    def test_a_changed_cell_in_each_column_is_reported(
        self, sides: _Sides, source: str, target: str
    ) -> None:
        """Ensure naming the types hides no changed cell."""
        differing = _differing(
            _declared(sides.get(source)), _declared(sides.get(target, changed=True))
        )

        assert differing == {name: [_CHANGED] for name in _COLUMNS}
