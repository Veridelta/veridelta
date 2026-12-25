# Copyright 2026 The Veridelta Contributors
# SPDX-License-Identifier: Apache-2.0

"""Hold every verdict to drift seeded on purpose, in a local run and in pushdown.

Each case seeds a clean order table with drift whose effect is known, and
`seeded_drift.grade` compares the run's summary, and in a local run every
differing key, with that ledger. The cases come in pairs where they can: the
same drift once with no rule, where it must be reported, and once under the
rule meant to forgive it, where it must not be.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, get_args

import polars as pl
import pytest
import yaml

from tests.integration.duckdb_harness import PARITY_BACKEND, run_local, run_pushdown
from tests.integration.seeded_drift import (
    A_JSON_FILE_HOLDS_NO_DATE,
    FILE_SUFFIXES,
    FILE_WRITERS,
    JSON_READS_A_DATE,
    LEGACY_FORMAT,
    Case,
    Ledger,
    both,
    change,
    delete,
    drop_target,
    duplicate_key,
    empty_source,
    grade,
    insert,
    legacy_dates,
    null_both,
    rename_target,
    sentinel,
    stored_as,
)
from veridelta.cli import EXIT_ERROR, EXIT_MATCH, EXIT_MISMATCH, build_parser, run
from veridelta.engine import DiffEngine
from veridelta.exceptions import ConfigError, DataIntegrityError
from veridelta.models import DiffConfig, DiffRule, SourceConfig, SourceType

if TYPE_CHECKING:
    from pathlib import Path

pytestmark = [pytest.mark.integration, pytest.mark.slow]


def _config(*rules: DiffRule, **settings: object) -> DiffConfig:
    """Key on `id`, with the given rules and settings."""
    return DiffConfig.model_validate({"primary_keys": ["id"], "rules": list(rules), **settings})


def _amount_by(delta: float) -> pl.Expr:
    return pl.col("amount") + delta


_QUANTITY_AS_TEXT = stored_as(
    "quantity", None, pl.col("quantity").cast(pl.String), "target quantity as text"
)
_QUANTITY_AS_FLOAT = stored_as(
    "quantity", None, pl.col("quantity").cast(pl.Float64), "target quantity as a float"
)
_PLACED_AT_AS_DATE = stored_as(
    "placed_at",
    pl.col("placed_at").dt.date(),
    pl.col("placed_at").dt.truncate("1d"),
    "source placed_at as a date, target placed_at at midnight",
)
_PAST_THE_FLOATS = 2**53 + 1
_A_WORKBOOK_HOLDS_FLOATS = (
    "A workbook holds every number as a 64-bit float, so the seed that only an integer past "
    "2**53 or a decimal's 18th place holds is not in the file."
)
_NDJSON_READS_NO_DECIMAL = (
    "Polars writes a decimal to JSON as a string, and its JSON Lines reader reads no decimal "
    "from a string, so the side cannot name the column's type as a JSON side does."
)
_CONNECTORX_READS_TEN_PLACES = (
    "ConnectorX reads every SQL Server DECIMAL as Decimal(38, 10), so the table holds the "
    "seed in a decimal's 18th place and a local run reads it rounded away."
)
_AMOUNT_AS_DECIMAL = stored_as(
    "amount",
    None,
    pl.col("amount").cast(pl.String).cast(pl.Decimal(38, 18)),
    "target amount as a decimal of 18 places",
)
_PLACED_AT_AS_TEXT = stored_as(
    "placed_at",
    None,
    pl.col("placed_at").dt.to_string("%Y-%m-%dT%H:%M:%S%.6f"),
    "target placed_at as the text a CSV file holds",
)


CASES = [
    Case("clean", _config()),
    Case("deleted-rows", _config(), seeds=(delete(4),)),
    Case("inserted-rows", _config(), seeds=(insert(3),)),
    Case(
        "amount-past-absolute-tolerance",
        _config(DiffRule(column_names=["amount"], absolute_tolerance=0.01)),
        seeds=(change("amount", 5, lambda: _amount_by(0.5), "amount + 0.5"),),
    ),
    Case(
        "amount-within-absolute-tolerance",
        _config(DiffRule(column_names=["amount"], absolute_tolerance=0.01)),
        seeds=(change("amount", 5, lambda: _amount_by(0.004), "amount + 0.004", forgiven=True),),
    ),
    Case(
        "amount-within-relative-tolerance",
        _config(DiffRule(column_names=["amount"], relative_tolerance=0.01)),
        seeds=(
            change("amount", 5, lambda: pl.col("amount") * 1.005, "amount * 1.005", forgiven=True),
        ),
    ),
    Case(
        "amount-past-relative-tolerance",
        _config(DiffRule(column_names=["amount"], relative_tolerance=0.01)),
        seeds=(change("amount", 5, lambda: pl.col("amount") * 1.05, "amount * 1.05"),),
    ),
    Case(
        "quantity-off-by-one",
        _config(),
        seeds=(change("quantity", 4, lambda: pl.col("quantity") + 1, "quantity + 1"),),
    ),
    Case(
        "quantity-at-integer-tolerance",
        _config(DiffRule(column_names=["quantity"], absolute_tolerance=1.0)),
        seeds=(
            change("quantity", 4, lambda: pl.col("quantity") + 1, "quantity + 1", forgiven=True),
            change("quantity", 3, lambda: pl.col("quantity") + 2, "quantity + 2"),
        ),
    ),
    Case(
        "status-recased",
        _config(),
        seeds=(change("status", 6, lambda: pl.col("status").str.to_uppercase(), "upper case"),),
    ),
    Case(
        "status-recased-under-case-insensitive",
        _config(DiffRule(column_names=["status"], case_insensitive=True)),
        seeds=(
            change(
                "status",
                6,
                lambda: pl.col("status").str.to_uppercase(),
                "upper case",
                forgiven=True,
            ),
        ),
    ),
    # A case-insensitive rule folds case only. A SQL Server collation that ignores accents
    # would fold them too.
    Case(
        "status-accented-under-case-insensitive",
        _config(DiffRule(column_names=["status"], case_insensitive=True)),
        seeds=(change("status", 5, lambda: pl.col("status").str.replace("e", "é"), "accented"),),
    ),
    Case(
        "region-padded",
        _config(),
        seeds=(change("region", 5, lambda: "  " + pl.col("region") + " ", "padded"),),
    ),
    Case(
        "region-padded-under-whitespace-both",
        _config(DiffRule(column_names=["region"], whitespace_mode="both")),
        seeds=(
            change("region", 5, lambda: "  " + pl.col("region") + " ", "padded", forgiven=True),
        ),
    ),
    Case(
        "region-padded-under-whitespace-left",
        _config(DiffRule(column_names=["region"], whitespace_mode="left")),
        seeds=(
            change("region", 3, lambda: "  " + pl.col("region"), "padded left", forgiven=True),
            change("region", 4, lambda: pl.col("region") + " ", "padded right"),
        ),
    ),
    # SQL Server's `=` ignores trailing spaces under every collation.
    Case(
        "region-trailing-space",
        _config(),
        seeds=(change("region", 4, lambda: pl.col("region") + " ", "trailing space"),),
    ),
    Case(
        "region-trailing-space-under-whitespace-right",
        _config(DiffRule(column_names=["region"], whitespace_mode="right")),
        seeds=(
            change("region", 4, lambda: pl.col("region") + " ", "trailing space", forgiven=True),
        ),
    ),
    Case(
        "note-sentinel",
        _config(),
        seeds=(sentinel("note", 4, "N/A", forgiven=False),),
    ),
    Case(
        "note-sentinel-under-null-values",
        _config(DiffRule(column_names=["note"], null_values=["N/A"])),
        seeds=(sentinel("note", 4, "N/A", forgiven=True),),
    ),
    Case(
        "note-nulled-in-target",
        _config(),
        seeds=(change("note", 3, lambda: pl.lit(None, dtype=pl.String()), "NULL in target"),),
    ),
    Case(
        "note-null-on-both-sides",
        _config(),
        seeds=(null_both("note", 5, forgiven=True),),
    ),
    Case(
        "note-null-on-both-sides-not-equal",
        _config(default_treat_null_as_equal=False),
        seeds=(null_both("note", 5, forgiven=False),),
    ),
    Case(
        "status-edited",
        _config(),
        seeds=(change("status", 4, lambda: pl.lit("cancelled"), "set to cancelled"),),
    ),
    Case(
        "status-edited-but-ignored",
        _config(DiffRule(column_names=["status"], ignore=True)),
        seeds=(
            change("status", 4, lambda: pl.lit("cancelled"), "set to cancelled", forgiven=True),
        ),
        ignored=frozenset({"status"}),
    ),
    Case(
        "region-renamed",
        _config(DiffRule(column_names=["region"], rename_to="area")),
        seeds=(change("region", 3, lambda: pl.lit("central"), "set to central"),),
        reshapes=(rename_target("region", "area"),),
    ),
    Case(
        "note-dropped-from-target",
        _config(schema_mode="allow_removals"),
        seeds=(change("note", 3, lambda: pl.lit("edited"), "edited", forgiven=True),),
        reshapes=(drop_target("note"),),
    ),
    pytest.param(
        Case(
            "legacy-dates-parsed",
            _config(DiffRule(column_names=["placed_at"], datetime_format=LEGACY_FORMAT)),
            seeds=(
                change(
                    "placed_at",
                    3,
                    lambda: pl.col("placed_at") + pl.duration(days=1),
                    "a day later",
                ),
            ),
            reshapes=(legacy_dates(forgiven=True),),
        ),
        id="legacy-dates-parsed",
    ),
    Case(
        "legacy-dates-unparsed",
        _config(),
        reshapes=(legacy_dates(forgiven=False),),
        pushdown_refuses="placed_at",
    ),
    Case(
        "number-as-text",
        _config(),
        seeds=(
            change("quantity", 3, lambda: pl.lit("n/a"), "text that is no number"),
            both("quantity", 3, None, "n/a", "text that is no number against a source NULL"),
            change("quantity", 2, lambda: "0" + pl.col("quantity"), "a leading zero"),
            change("quantity", 2, lambda: pl.col("quantity") + ".0", "a decimal point"),
            null_both("quantity", 2, forgiven=True),
        ),
        reshapes=(_QUANTITY_AS_TEXT,),
        pushdown_refuses="quantity",
    ),
    Case(
        "text-as-number",
        _config(),
        seeds=(
            change("quantity", 3, lambda: pl.lit("n/a"), "text that is no number", in_source=True),
            both("quantity", 3, "n/a", None, "text that is no number against a target NULL"),
            change(
                "quantity", 2, lambda: "0" + pl.col("quantity"), "a leading zero", in_source=True
            ),
        ),
        reshapes=(
            stored_as(
                "quantity", pl.col("quantity").cast(pl.String), None, "source quantity as text"
            ),
        ),
        pushdown_refuses="quantity",
    ),
    Case(
        "date-as-timestamp",
        _config(),
        seeds=(
            change(
                "placed_at",
                3,
                lambda: pl.col("placed_at") + pl.duration(hours=10),
                "a time of day the date drops",
            ),
            change(
                "placed_at", 2, lambda: pl.col("placed_at") + pl.duration(days=1), "a day later"
            ),
        ),
        reshapes=(_PLACED_AT_AS_DATE,),
        pushdown_refuses="placed_at",
    ),
    Case(
        "date-as-timestamp-cast",
        _config(DiffRule(column_names=["placed_at"], cast_to="Date")),
        seeds=(
            change(
                "placed_at",
                3,
                lambda: pl.col("placed_at") + pl.duration(hours=10),
                "a time of day the date drops",
                forgiven=True,
            ),
            change(
                "placed_at", 2, lambda: pl.col("placed_at") + pl.duration(days=1), "a day later"
            ),
        ),
        reshapes=(_PLACED_AT_AS_DATE,),
    ),
    pytest.param(
        Case(
            "empty-source-column",
            _config(),
            seeds=(change("status", 2, lambda: pl.lit("cancelled"), "set to cancelled"),),
            reshapes=(empty_source("note"),),
            pushdown_refuses="note",
            not_held_by={"avro": "Polars writes no column without a type to an Avro file."},
        ),
        id="empty-source-column",
        marks=pytest.mark.only_on(
            "duckdb", reason="A database table holds no column without a type."
        ),
    ),
    Case(
        "integer-as-float",
        _config(),
        seeds=(
            both(
                "quantity",
                3,
                _PAST_THE_FLOATS,
                float(_PAST_THE_FLOATS),
                "an integer the float rounds to its neighbor",
            ),
            change("quantity", 2, lambda: pl.col("quantity") + 0.5, "half a unit more"),
        ),
        reshapes=(_QUANTITY_AS_FLOAT,),
        not_held_by={"excel": _A_WORKBOOK_HOLDS_FLOATS},
    ),
    Case(
        "integer-as-float-tolerance",
        _config(DiffRule(column_names=["quantity"], absolute_tolerance=1)),
        seeds=(
            change(
                "quantity", 3, lambda: pl.col("quantity") + 0.5, "half a unit more", forgiven=True
            ),
            change("quantity", 2, lambda: pl.col("quantity") + 2.0, "two units more"),
        ),
        reshapes=(_QUANTITY_AS_FLOAT,),
    ),
    Case(
        "float-as-decimal",
        _config(),
        seeds=(
            change(
                "amount",
                3,
                lambda: pl.col("amount") + pl.lit("0.000000000000000001").cast(pl.Decimal(38, 18)),
                "the last of 18 places, which no float writes",
            ),
            change(
                "amount",
                2,
                lambda: pl.col("amount") + pl.lit("0.01").cast(pl.Decimal(38, 18)),
                "a cent more",
            ),
        ),
        reshapes=(_AMOUNT_AS_DECIMAL,),
        pushdown_refuses="amount",
        not_held_by={
            "excel": _A_WORKBOOK_HOLDS_FLOATS,
            "ndjson": _NDJSON_READS_NO_DECIMAL,
            "sqlserver": _CONNECTORX_READS_TEN_PLACES,
            "synapse": _CONNECTORX_READS_TEN_PLACES,
        },
    ),
    Case(
        "float-as-decimal-tolerance",
        _config(DiffRule(column_names=["amount"], absolute_tolerance=0.001)),
        seeds=(
            change(
                "amount",
                3,
                lambda: pl.col("amount") + pl.lit("0.000000000000000001").cast(pl.Decimal(38, 18)),
                "the last of 18 places, which no float writes",
                forgiven=True,
            ),
            change(
                "amount",
                2,
                lambda: pl.col("amount") + pl.lit("0.01").cast(pl.Decimal(38, 18)),
                "a cent more",
            ),
        ),
        reshapes=(_AMOUNT_AS_DECIMAL,),
        not_held_by={"ndjson": _NDJSON_READS_NO_DECIMAL},
    ),
    Case(
        "timestamp-as-text",
        _config(),
        seeds=(
            change(
                "placed_at",
                3,
                lambda: pl.col("placed_at").str.replace_all("-", "/"),
                "a slash for each hyphen of the date",
            ),
            change(
                "placed_at",
                2,
                lambda: pl.col("placed_at").str.replace("T", " "),
                "a space for the T",
                forgiven=True,
            ),
            change(
                "placed_at",
                2,
                lambda: pl.col("placed_at").str.replace("000$", "001"),
                "a microsecond later",
            ),
            change(
                "placed_at",
                2,
                lambda: pl.col("placed_at").str.replace(r"\.0+$", ""),
                "no fraction where every digit of it is zero",
                forgiven=True,
            ),
        ),
        reshapes=(_PLACED_AT_AS_TEXT,),
        pushdown_refuses="placed_at",
    ),
    Case(
        "everything-at-once",
        _config(
            DiffRule(column_names=["amount"], absolute_tolerance=0.01),
            DiffRule(column_names=["region"], whitespace_mode="both"),
        ),
        seeds=(
            delete(3),
            insert(2),
            change("amount", 4, lambda: _amount_by(1.25), "amount + 1.25"),
            change(
                "status",
                2,
                lambda: pl.lit("cancelled"),
                "set to cancelled on two of the amount rows",
                same_rows_as=2,
            ),
            change("status", 3, lambda: pl.lit("cancelled"), "set to cancelled"),
            change("amount", 6, lambda: _amount_by(0.003), "amount + 0.003", forgiven=True),
            change("region", 5, lambda: " " + pl.col("region"), "padded", forgiven=True),
            change("quantity", 2, lambda: pl.col("quantity") * 10, "quantity * 10"),
        ),
    ),
]
"""Every graded case. Each id names the drift and the rule, if any, meant to forgive it."""


def _case_id(case: object) -> str:
    return case.name if isinstance(case, Case) else str(case)


@pytest.mark.parametrize("case", CASES, ids=_case_id)
def test_a_local_run_reports_exactly_the_seeded_drift(case: Case) -> None:
    """Ensure a local run reports every seeded difference, every key, and nothing else.

    Against a live database the run reads both tables back through the
    database connector. A case names under `not_held_by` a backend whose read
    loses a seed, and is skipped there alone: pushdown still runs the case.
    """
    if PARITY_BACKEND in case.not_held_by:
        pytest.skip(case.not_held_by[PARITY_BACKEND])
    pair = case.build()

    result = run_local(case.config, pair.source, pair.target)

    assert grade(pair.ledger, result, every_row=True) == []


@pytest.mark.parametrize("case", CASES, ids=_case_id)
def test_pushdown_reports_exactly_the_seeded_drift(case: Case) -> None:
    """Ensure pushdown reports the seeded counts, per column, and the verdict.

    Text against a number or a timestamp, a date against a timestamp, and a
    column with no type are pairs only a local run converts, so pushdown
    refuses each before reading a row, naming the column.
    """
    pair = case.build()
    if case.pushdown_refuses is not None:
        with pytest.raises(ConfigError, match=f"'{case.pushdown_refuses}'"):
            run_pushdown(case.config, pair.source, pair.target)
        return

    result, statements = run_pushdown(case.config, pair.source, pair.target)

    assert grade(pair.ledger, result, every_row=False) == [], "\n".join(statements)


_TEXT_FORMATS = frozenset({"csv", "json", "ndjson"})
"""The formats that write a date or a timestamp as text, so the side declares the column's type."""


def _declared(kind: SourceType, dtype: pl.DataType) -> object | None:
    """Return the type a side must name for a column its format writes as text, or None.

    A date and a timestamp are text in a CSV, a JSON, and a JSON Lines file.
    A decimal is a string in the two JSON formats, and a number in a CSV
    file, where the loader types it from its digits.
    """
    if kind not in _TEXT_FORMATS:
        return None
    if dtype == pl.Datetime:
        return "Datetime"
    if dtype == pl.Date:
        return "Date"
    if dtype.is_decimal() and kind != "csv":
        return dtype
    return None


def _file_side(frame: pl.DataFrame, kind: SourceType, path: Path) -> SourceConfig:
    """Write a frame in a format and return the side that reads it back.

    A text format holds no type for a date or a timestamp, and JSON none for
    a decimal, so the side names each under `schema_overrides`, as a
    configuration file or a Python caller would.
    """
    FILE_WRITERS[kind](frame, path)
    named = {name: _declared(kind, dtype) for name, dtype in frame.schema.items()}
    overrides = {name: dtype for name, dtype in named.items() if dtype is not None}
    if overrides:
        return SourceConfig(path=str(path), options={"schema_overrides": overrides})
    return SourceConfig(path=str(path))


def test_every_format_a_file_side_reads_has_a_writer_here() -> None:
    """Ensure a format added to the loaders joins the cases below."""
    assert set(FILE_WRITERS) == set(get_args(SourceType))


@pytest.mark.only_on("duckdb", reason="A file is read by the local engine, on any backend.")
@pytest.mark.parametrize("kind", sorted(get_args(SourceType)))
@pytest.mark.parametrize("case", CASES, ids=_case_id)
def test_a_run_of_two_files_reports_exactly_the_seeded_drift(
    tmp_path: Path, case: Case, kind: SourceType
) -> None:
    """Ensure each file loader hands the engine what the file holds, so no seed is lost.

    A loader that drops a field, reads a value as empty, or types a column
    from its first rows alone would pass the cases that go through frames. A
    format that cannot hold a case skips it, with the reason the case gives.
    """
    if kind == "excel":
        pytest.importorskip("fastexcel")
        pytest.importorskip("xlsxwriter")
    if kind in case.not_held_by:
        pytest.skip(case.not_held_by[kind])
    pair = case.build()
    dated = pl.Date in (*pair.source.dtypes, *pair.target.dtypes)
    if kind == "json" and dated and not JSON_READS_A_DATE:
        pytest.skip(A_JSON_FILE_HOLDS_NO_DATE)
    suffix = FILE_SUFFIXES.get(kind, kind)
    source = _file_side(pair.source, kind, tmp_path / f"source.{suffix}")
    target = _file_side(pair.target, kind, tmp_path / f"target.{suffix}")

    result = DiffEngine.run_from_configs(case.config, source, target)

    assert grade(pair.ledger, result, every_row=True) == []


@pytest.mark.only_on("duckdb", reason="A file is read by the local engine, on any backend.")
@pytest.mark.parametrize("kind", sorted(get_args(SourceType)))
def test_drift_past_the_rows_a_reader_infers_from_is_reported(
    tmp_path: Path, kind: SourceType
) -> None:
    """Ensure drift seeded only past row 200 of 300 is reported from each format.

    Polars reads a text format's types and fields from its first 100 rows
    unless told otherwise. The seeds are the three ways that hid drift: a
    code that lost its leading zeros, a field that first holds a value late,
    and a number that became text.
    """
    if kind == "excel":
        pytest.importorskip("fastexcel")
        pytest.importorskip("xlsxwriter")
    rows = 300
    clean = pl.DataFrame(
        {
            "id": list(range(rows)),
            "code": [str(1000 + row) for row in range(rows)],
            "late": [None if row < 200 else "A" for row in range(rows)],
            "quantity": [str(row % 50) for row in range(rows)],
        },
        schema={"id": pl.Int64, "code": pl.String, "late": pl.String, "quantity": pl.String},
    )
    source = clean.with_columns(
        pl.when(pl.col("id") == 250).then(pl.lit("001250")).otherwise("code").alias("code")
    )
    target = clean.with_columns(
        pl.when(pl.col("id") == 220).then(pl.lit("B")).otherwise("late").alias("late"),
        pl.when(pl.col("id") == 260).then(pl.lit("N/A")).otherwise("quantity").alias("quantity"),
    )
    suffix = FILE_SUFFIXES.get(kind, kind)

    result = DiffEngine.run_from_configs(
        _config(),
        _file_side(source, kind, tmp_path / f"source.{suffix}"),
        _file_side(target, kind, tmp_path / f"target.{suffix}"),
    )

    summary = result.summary
    assert (summary.added_count, summary.removed_count) == (0, 0)
    assert summary.column_mismatches == {"code": 1, "late": 1, "quantity": 1}
    assert sorted(result.changed["id"].to_list()) == [220, 250, 260]


class TestRefusals:
    """Seeds no comparison may pair or schema it must refuse, in both engines."""

    def test_a_repeated_key_is_refused(self) -> None:
        """Ensure a source key that appears twice raises instead of pairing twice."""
        pair = Case("repeated-key", _config(), seeds=(duplicate_key(),)).build()

        with pytest.raises(DataIntegrityError):
            run_local(_config(), pair.source, pair.target)
        with pytest.raises(DataIntegrityError):
            run_pushdown(_config(), pair.source, pair.target)

    def test_a_format_that_swaps_day_and_month_is_refused(self) -> None:
        """Ensure a format the legacy dates do not fit stops both engines.

        Each value past the twelfth day once became NULL on the source side
        alone, and under a format wrong for both sides a whole column of NULLs
        matched.
        """
        swapped = LEGACY_FORMAT.replace("%d/%m", "%m/%d")
        config = _config(DiffRule(column_names=["placed_at"], datetime_format=swapped))
        pair = Case("swapped", config, reshapes=(legacy_dates(forgiven=True),)).build()

        with pytest.raises(DataIntegrityError, match="do not fit it in the source dataset"):
            run_local(config, pair.source, pair.target)
        with pytest.raises(DataIntegrityError, match="do not fit it in the source dataset"):
            run_pushdown(config, pair.source, pair.target)

    def test_a_dropped_column_fails_an_exact_schema(self) -> None:
        """Ensure `exact` refuses a target that lost a column, before reading rows."""
        config = _config(schema_mode="exact")
        pair = Case("dropped", config, reshapes=(drop_target("note"),)).build()

        with pytest.raises(ConfigError, match="note"):
            run_local(config, pair.source, pair.target)
        with pytest.raises(ConfigError, match="note"):
            run_pushdown(config, pair.source, pair.target)


@pytest.mark.only_on("duckdb", reason="The command line reads Parquet files, on any backend.")
class TestExitCodes:
    """The command line turns each kind of seeded pair into the exit code CI reads."""

    @pytest.mark.parametrize(
        ("case", "expected"),
        [
            (Case("clean", _config()), EXIT_MATCH),
            (Case("deleted", _config(), seeds=(delete(2),)), EXIT_MISMATCH),
            (
                Case(
                    "forgiven",
                    _config(DiffRule(column_names=["status"], case_insensitive=True)),
                    seeds=(
                        change(
                            "status",
                            3,
                            lambda: pl.col("status").str.to_uppercase(),
                            "upper case",
                            forgiven=True,
                        ),
                    ),
                ),
                EXIT_MATCH,
            ),
            (Case("repeated-key", _config(), seeds=(duplicate_key(),)), EXIT_ERROR),
        ],
        ids=lambda value: value.name if isinstance(value, Case) else str(value),
    )
    def test_run_exits_as_the_ledger_says(
        self, tmp_path: Path, case: Case, expected: int, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """Ensure `veridelta run` exits 0 on a match, 1 on drift, and 3 on a refused pair."""
        pair = case.build()
        pair.source.write_parquet(tmp_path / "source.parquet")
        pair.target.write_parquet(tmp_path / "target.parquet")
        settings = case.config.model_dump(mode="json", exclude_none=True, exclude_defaults=True)
        config = tmp_path / "veridelta.yaml"
        config.write_text(
            yaml.safe_dump(
                {
                    "source": {"path": str(tmp_path / "source.parquet")},
                    "target": {"path": str(tmp_path / "target.parquet")},
                    **settings,
                }
            ),
            encoding="utf-8",
        )

        code = run(build_parser().parse_args(["run", "-c", str(config), "--quiet"]))

        capsys.readouterr()
        assert code == expected


class TestTheGraderCanFail:
    """The suite proves nothing unless a wrong ledger or a wrong verdict turns it red."""

    def test_a_ledger_that_misses_a_change_is_caught(self) -> None:
        """Ensure grading against a ledger with one change left out reports it."""
        case = Case(
            "edited",
            _config(),
            seeds=(change("status", 3, lambda: pl.lit("cancelled"), "set to cancelled"),),
        )
        pair = case.build()
        result = run_local(case.config, pair.source, pair.target)
        dropped = sorted(pair.ledger.changed)[0]
        short = Ledger(
            added=pair.ledger.added,
            removed=pair.ledger.removed,
            changed={key: cols for key, cols in pair.ledger.changed.items() if key != dropped},
            compared=pair.ledger.compared,
        )

        problems = grade(short, result, every_row=True)

        assert "changed_count: expected 2, got 3" in problems
        assert any(f"unexpected [{dropped}]" in problem for problem in problems)

    def test_a_tolerance_too_wide_is_caught(self) -> None:
        """Ensure a rule that forgives a change the ledger records turns the grade red."""
        case = Case(
            "too-wide",
            _config(),
            seeds=(change("amount", 4, lambda: _amount_by(0.5), "amount + 0.5"),),
        )
        pair = case.build()
        loose = _config(DiffRule(column_names=["amount"], absolute_tolerance=1.0))

        problems = grade(pair.ledger, run_local(loose, pair.source, pair.target), every_row=True)

        assert "changed_count: expected 4, got 0" in problems
        assert "is_match: expected False, got True" in problems
