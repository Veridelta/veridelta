# Copyright 2026 The Veridelta Contributors
# SPDX-License-Identifier: Apache-2.0

"""Hold one table to itself across every format a side reads, with no rule.

A CSV file reads a column as text where the other side holds text there. Any
other pair of types stays: a CSV file's numbers against a Parquet file's, a
workbook against a JSON Lines file, a file against a table. There each side
keeps the types its own format gives it, and the engine's rule for two types
decides. So one table is written once in each
file format and into a DuckDB and a SQLite table, and every side is compared
with every other, in both directions: first as it is, where the pair must
match, then against a copy with one cell changed in each column, where the
pair must report those cells and no other.
"""

from __future__ import annotations

import contextlib
import sqlite3
from datetime import date, datetime, time
from decimal import Decimal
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


def _write(
    kind: str, frame: pl.DataFrame, folder: Path, name: str, ddl: str | None = None
) -> SourceRef:
    """Write a table as one kind of side, and return the side that reads it.

    `ddl` gives the column types of a table other than the one `_table` builds.
    """
    marks = ", ".join("?" * frame.width)
    if kind == "duckdb":
        path = folder / f"{name}.duckdb"
        with duckdb.connect(str(path)) as table:
            table.execute(f"CREATE TABLE orders ({ddl or _DDL[kind]})")
            table.executemany(f"INSERT INTO orders VALUES ({marks})", frame.rows())
        return DuckDBConfig(database=str(path), table="orders")
    if kind == "sqlite":
        path = folder / f"{name}.db"
        rows = frame.rows() if ddl else _stored(frame)
        with contextlib.closing(sqlite3.connect(path)) as connection, connection:
            connection.execute(f"CREATE TABLE orders ({ddl or _DDL[kind]})")
            connection.executemany(f"INSERT INTO orders VALUES ({marks})", rows)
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


_TEXT_DDL: Final = {
    "duckdb": "id BIGINT, code VARCHAR, flag VARCHAR",
    "sqlite": "id INTEGER, code TEXT, flag TEXT",
}
"""The column types of a table of codes, each of which is text."""


def _codes(first: str = "250.00") -> pl.DataFrame:
    """Build a table whose text reads as numbers and as booleans: diagnosis codes, and flags."""
    return pl.DataFrame(
        {
            "id": [1, 2, 3],
            "code": [first, "401.9", "530.81"],
            "flag": ["true", "false", "true"],
        }
    )


def _code_side(kind: str, folder: Path, name: str, first: str = "250.00") -> SourceRef:
    """Write the table of codes as one kind of side, with text columns where the format has types."""
    if kind == "excel":
        pytest.importorskip("fastexcel")
        pytest.importorskip("xlsxwriter")
    return _write(kind, _codes(first), folder, name, _TEXT_DDL.get(kind))


def _differing_codes(source: SourceRef, target: SourceRef) -> dict[str, list[int]]:
    """Compare two sides of codes on `id` with no rule, and return each column's differing keys."""
    result = DiffEngine.run_from_configs(DiffConfig(primary_keys=["id"]), source, target)
    assert (result.summary.added_count, result.summary.removed_count) == (0, 0)
    keys = {
        name: sorted(result.get_mismatches(name)["id"].to_list())
        for name in result.compared_columns
    }
    return {name: differing for name, differing in keys.items() if differing}


@pytest.mark.parametrize("kind", [kind for kind in SIDES if kind != "csv"])
@pytest.mark.parametrize("csv_is_source", [True, False], ids=["csv-first", "csv-second"])
class TestTextThatACsvFileWouldReadAsNumbers:
    """A column of text against its CSV export, whose values alone would make it numbers."""

    def test_text_matches_its_own_csv_export(
        self, tmp_path: Path, kind: str, csv_is_source: bool
    ) -> None:
        """Ensure `250.00` and `true`, held as text, match the CSV file written from them.

        The CSV file alone would read `250.00` as the number 250.0 and `true`
        as a boolean, which are written back as other text.
        """
        pair = [_code_side("csv", tmp_path, "export"), _code_side(kind, tmp_path, "held")]

        differing = _differing_codes(*(pair if csv_is_source else pair[::-1]))

        assert differing == {}

    def test_text_that_differs_in_a_zero_is_reported(
        self, tmp_path: Path, kind: str, csv_is_source: bool
    ) -> None:
        """Ensure the text `250.0` differs from `250.00` in a CSV file, which are one number."""
        pair = [
            _code_side("csv", tmp_path, "export"),
            _code_side(kind, tmp_path, "held", first="250.0"),
        ]

        differing = _differing_codes(*(pair if csv_is_source else pair[::-1]))

        assert differing == {"code": [1]}


def _nested(*, changed: bool) -> pl.DataFrame:
    """Build a table of lists and structs of typed values, with one changed value in each when asked.

    The second row changes a day, a second of a timestamp, a minute of a
    time, a cent of an amount, and a date inside a struct inside a list.
    """
    other = 6 if changed else 5
    return pl.DataFrame(
        {
            "id": [1, 2, 3],
            "days": [[date(2026, 1, 5)], [date(2026, 1, other), None], []],
            "stamps": [[datetime(2026, 1, 5, 10, 30)], [datetime(2026, 1, 5, 10, 30, other)], None],
            "times": [[time(10, 30)], [time(10, other)], [None]],
            "amounts": [[Decimal("1.10")], [Decimal(f"2.0{other}")], []],
            "flags": [[True], [False, True], []],
            "event": [
                {"on": date(2026, 1, 5), "n": 1},
                {"on": date(2026, 1, other), "n": 2},
                {"on": None, "n": 3},
            ],
            "visits": [[{"at": [date(2026, 1, 5)]}], [{"at": [date(2026, 1, other)]}], []],
        },
        schema_overrides={"amounts": pl.List(pl.Decimal(10, 2))},
    )


@pytest.mark.parametrize("typed_is_source", [True, False], ids=["typed-first", "typed-second"])
class TestNestedValuesAgainstTheirJsonLinesExport:
    """A Parquet file of lists and structs against the JSON Lines file written from it.

    The export holds each date, timestamp, time of day, and decimal as text,
    so every such column is a list or a struct of two types.
    """

    def _pair(self, folder: Path, *, changed: bool) -> list[SourceRef]:
        _nested(changed=False).write_parquet(folder / "typed.parquet")
        _nested(changed=changed).write_ndjson(folder / "export.ndjson")
        return [
            SourceConfig(path=str(folder / "typed.parquet")),
            SourceConfig(path=str(folder / "export.ndjson")),
        ]

    def test_the_export_matches(self, tmp_path: Path, typed_is_source: bool) -> None:
        """Ensure each list and struct matches the text its values are written as."""
        pair = self._pair(tmp_path, changed=False)

        differing = _differing_codes(*(pair if typed_is_source else pair[::-1]))

        assert differing == {}

    def test_a_changed_value_inside_is_reported(
        self, tmp_path: Path, typed_is_source: bool
    ) -> None:
        """Ensure one changed value inside each list and struct reports its row, and no other."""
        pair = self._pair(tmp_path, changed=True)

        differing = _differing_codes(*(pair if typed_is_source else pair[::-1]))

        changed = ("days", "stamps", "times", "amounts", "event", "visits")
        assert differing == {name: [2] for name in changed}


_MAP_VALUES: Final[dict[str, tuple[object, object, object]]] = {
    "int32": (1, 2, 3),
    "int64": (1, 2, 3),
    "float64": (1.0, 2.0, 3.0),
    "date32": (date(1970, 1, 2), date(1970, 1, 3), date(1970, 1, 4)),
    "string": ("1970-01-02", "1970-01-03", "1970-01-04"),
}
"""Three values of each Arrow type a map holds here. The numbers are one number in each
type, and each text is the date beside it in ISO 8601 form."""


def _map_file(folder: Path, held: str, *, last: object = None) -> SourceRef:
    """Write a Parquet file of a map from text to `held`, with another last value when given."""
    arrow = pytest.importorskip("pyarrow")
    parquet = pytest.importorskip("pyarrow.parquet")
    first, second, third = _MAP_VALUES[held]
    entries = [[("a", first)], [("b", second), ("c", third if last is None else last)], None, []]
    path = folder / f"{held}-{'same' if last is None else 'changed'}.parquet"
    table = arrow.table(
        {
            "id": arrow.array([1, 2, 3, 4]),
            "attrs": arrow.array(entries, arrow.map_(arrow.string(), getattr(arrow, held)())),
        }
    )
    parquet.write_table(table, path)
    return SourceConfig(path=str(path))


@pytest.mark.parametrize(
    ("held", "other", "changed"),
    [
        ("int32", "int64", 4),
        ("int64", "int32", 4),
        ("int64", "float64", 3.5),
        ("float64", "int32", 4),
        ("date32", "string", "1970-01-05"),
        ("string", "date32", date(1970, 1, 5)),
    ],
)
class TestAMapOfTwoValueTypes:
    """A Parquet file's map against the same entries held as another type.

    Polars 2 reads the column as a map, and an older Polars as a list of key
    and value structs. Either way the entries compare one by one.
    """

    def test_the_same_entries_match(
        self, tmp_path: Path, held: str, other: str, changed: object
    ) -> None:
        """Ensure two maps of the same entries match, whatever type holds the values."""
        differing = _differing_codes(_map_file(tmp_path, held), _map_file(tmp_path, other))

        assert differing == {}

    def test_a_changed_entry_is_reported(
        self, tmp_path: Path, held: str, other: str, changed: object
    ) -> None:
        """Ensure one changed value in one entry reports its row, and no other."""
        differing = _differing_codes(
            _map_file(tmp_path, held), _map_file(tmp_path, other, last=changed)
        )

        assert differing == {"attrs": [2]}
