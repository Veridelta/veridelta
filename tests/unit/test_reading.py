# Copyright 2026 The Veridelta Contributors
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for how a file is read: column types, reader options, and failures."""

import inspect
import json
import logging
import re
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, get_args

import polars as pl
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from pydantic import ValidationError
from pytest_mock import MockerFixture

from veridelta import _reading
from veridelta._csv_types import HEAD_ROWS
from veridelta.config import load_config
from veridelta.connectors.base import driver_text
from veridelta.engine import DiffEngine, LoaderFactory
from veridelta.exceptions import ConfigError, ConnectorError, DataIntegrityError
from veridelta.models import CastTarget, DiffConfig, DiffRule, SourceConfig, SourceType

pytestmark = [pytest.mark.unit, pytest.mark.fast]

_CANARY = "CANARY-VALUE-9911"
"""A cell value that no message about a failed read may hold."""


def _csv(folder: Path, text: str | bytes, name: str = "data.csv") -> str:
    """Write a file and return its path as text."""
    path = folder / name
    path.write_bytes(text if isinstance(text, bytes) else text.encode())
    return str(path)


def _column(folder: Path, values: list[str], **options: Any) -> pl.Series:
    """Read a CSV file of one column named `a` that holds the values, and return the column."""
    path = _csv(folder, "a\n" + "\n".join(values) + "\n")
    return LoaderFactory.load(SourceConfig(path=path, options=options)).collect()["a"]


def _load(folder: Path, text: str | bytes, name: str = "data.csv", **options: Any) -> pl.DataFrame:
    """Read a file through the loader its suffix names."""
    path = _csv(folder, text, name)
    return LoaderFactory.load(SourceConfig(path=path, options=options)).collect()


def _load_file(path: str, **options: Any) -> pl.DataFrame:
    """Read a file that is already written, through the loader its suffix names."""
    return LoaderFactory.load(SourceConfig(path=path, options=options)).collect()


def _failure(folder: Path, text: str | bytes, name: str = "data.csv", **options: Any) -> str:
    """Return the message of the `ConnectorError` a file fails to load with."""
    path = _csv(folder, text, name)
    with pytest.raises(ConnectorError) as caught:
        LoaderFactory.load(SourceConfig(path=path, options=options))
    return str(caught.value)


_KEPT_AS_TEXT: list[Any] = [
    pytest.param(["007", "8"], id="leading-zero"),
    pytest.param(["-012", "5"], id="leading-zero-after-a-sign"),
    pytest.param(["00.5", "1.5"], id="leading-zero-before-a-point"),
    pytest.param(["00", "0"], id="two-zeros"),
    pytest.param(["+5", "6"], id="plus-sign-on-an-integer"),
    pytest.param(["+0.5", "1.5"], id="plus-sign-on-a-decimal"),
    pytest.param(["12345678901234567890.1234567890123456789", "0.5"], id="thirty-nine-digits"),
    pytest.param(["0.12345678901234567891", "1e3"], id="exponent-among-twenty-digits"),
    pytest.param(["0.12345678901234567891", "-0.0"], id="minus-zero-among-twenty-digits"),
    pytest.param(["0.12345678901234567891", "+0.5"], id="plus-sign-among-twenty-digits"),
    pytest.param(["1234567890123456789012345678901234567890"], id="integer-past-128-bits"),
    pytest.param(["1e400", "1.5"], id="exponent-past-the-largest-float"),
    pytest.param(["1e-400", "1.5"], id="exponent-below-the-smallest-float"),
    pytest.param(["\u0661\u0662\u0663", "5"], id="digits-of-another-script"),
    pytest.param(["1E5", "12E3", "100000"], id="digits-around-a-capital-e"),
]
"""Columns whose every value reads as a number, and that lose text as one."""

_READ_AS_NUMBERS: list[Any] = [
    pytest.param(["7", "8", "0", "-12"], pl.Int64, id="integers"),
    pytest.param(["9223372036854775807"], pl.Int64, id="largest-64-bit-integer"),
    pytest.param(["9223372036854775808", "1"], pl.Int128, id="integer-past-64-bits"),
    pytest.param(["0.5", "-0.5", "10.50", "3.10"], pl.Float64, id="trailing-zeros"),
    pytest.param(["1", "1.5"], pl.Float64, id="integers-among-decimals"),
    pytest.param(["1e5", "1.0E5", "1E+5", "1.5e+3", "1e05"], pl.Float64, id="exponents"),
    pytest.param([".5", "5.", "-.5"], pl.Float64, id="digits-left-out-around-the-point"),
    pytest.param(["0.7263440012345678", "0.30000000000000004"], pl.Float64, id="a-float-in-full"),
    pytest.param(["1.2345678901234568e+18"], pl.Float64, id="a-large-float-in-full"),
    pytest.param(["9007199254740992", "1.5"], pl.Float64, id="integer-a-float-holds"),
    pytest.param(["inf", "-inf", "NaN", "1.5"], pl.Float64, id="what-polars-writes-for-no-number"),
    pytest.param(["1.50000000000000000000"], pl.Float64, id="many-trailing-zeros"),
    pytest.param(["0.12345678901234567891", "0.5"], pl.Decimal(38, 20), id="twenty-digits"),
    pytest.param(["1234567890.123456789", "1.5", "-.5"], pl.Decimal(38, 9), id="nineteen-digits"),
    pytest.param(
        ["9007199254740993", "1.5", "5."],
        pl.Decimal(38, 1),
        id="integer-no-float-holds-among-decimals",
    ),
    pytest.param(
        ["1234567890123456789.1234567890123456789", "7"],
        pl.Decimal(38, 19),
        id="thirty-eight-digits",
    ),
    pytest.param(["TRUE", "false", "True"], pl.Boolean, id="booleans-in-any-case"),
]
"""Columns that lose nothing as a number or a boolean, and the type each is read as."""

_PLAIN_TEXT: list[Any] = [
    pytest.param([" 7", "8"], id="space-before-a-number"),
    pytest.param(["1_000", "5"], id="underscore"),
    pytest.param(["0x1F", "5"], id="hexadecimal"),
    pytest.param(["nan", "1.5"], id="nan-in-lower-case"),
    pytest.param(["true", "1"], id="booleans-among-numbers"),
    pytest.param(["N/A", "5"], id="a-word-among-numbers"),
]
"""Columns that hold text no reader takes for a number."""


class TestCsvTypes:
    """How a CSV column gets its type from every value in it."""

    @pytest.mark.parametrize("values", _KEPT_AS_TEXT)
    def test_a_column_that_would_lose_text_as_numbers_stays_text(
        self, tmp_path: Path, values: list[str]
    ) -> None:
        """Ensure no value loses a leading zero, a plus sign, or digits by being read."""
        column = _column(tmp_path, values)

        assert column.dtype == pl.String
        assert column.to_list() == values

    @pytest.mark.parametrize(("values", "dtype"), _READ_AS_NUMBERS)
    def test_a_column_that_loses_nothing_is_read_as_its_type(
        self, tmp_path: Path, values: list[str], dtype: pl.DataType
    ) -> None:
        """Ensure amounts stay numbers, so a tolerance applies, and that every value parses.

        A number of more digits than a float holds is read as a decimal, which
        holds each digit.
        """
        column = _column(tmp_path, values)

        assert column.dtype == dtype
        assert column.null_count() == 0
        if column.dtype.is_decimal():
            assert column.to_list() == [Decimal(value) for value in values]

    @pytest.mark.parametrize("values", _PLAIN_TEXT)
    def test_a_column_with_other_text_is_text(self, tmp_path: Path, values: list[str]) -> None:
        """Ensure text that only resembles a number is kept as written."""
        column = _column(tmp_path, values)

        assert column.dtype == pl.String
        assert column.to_list() == values

    def test_trailing_zeros_and_the_case_of_a_boolean_are_one_value(self, tmp_path: Path) -> None:
        """Ensure `10.50` and `10.5`, and `TRUE` and `true`, read as the same value."""
        left = _load(tmp_path, "amount,flag\n10.50,TRUE\n", "a.csv")
        right = _load(tmp_path, "amount,flag\n10.5,true\n", "b.csv")

        assert left.equals(right)

    def test_an_empty_field_is_no_value(self, tmp_path: Path) -> None:
        """Ensure a missing value leaves its column a number, as Polars reads it."""
        frame = _load(tmp_path, "a,b\n5,x\n,y\n6,z\n")

        assert frame["a"].to_list() == [5, None, 6]

    def test_a_column_with_no_value_is_text(self, tmp_path: Path) -> None:
        """Ensure a column of empty fields, or a file of a header alone, reads as text."""
        assert _load(tmp_path, "a,b\n,x\n,y\n").schema == {"a": pl.String, "b": pl.String}
        assert _load(tmp_path, "a,b\n").schema == {"a": pl.String, "b": pl.String}

    def test_a_quoted_number_is_a_number_and_a_quoted_code_is_text(self, tmp_path: Path) -> None:
        """Ensure quotes around a field change nothing: the text inside decides."""
        frame = _load(tmp_path, 'a,b\n"7","007"\n')

        assert frame.rows() == [(7, "007")]

    @pytest.mark.parametrize(
        ("late", "dtype"),
        [
            pytest.param("N/A", pl.String, id="text"),
            pytest.param("00150", pl.String, id="leading-zero"),
            pytest.param("1.5", pl.Float64, id="decimal"),
            pytest.param("9223372036854775808", pl.Int128, id="wide-integer"),
            pytest.param("0.12345678901234567891", pl.Decimal(38, 20), id="twenty-digits"),
        ],
    )
    def test_a_value_past_the_first_rows_decides_the_type_too(
        self, tmp_path: Path, late: str, dtype: pl.DataType
    ) -> None:
        """Ensure the whole file is read: Polars alone types a column from its first 100 rows.

        A column of numbers that turns to text on a later row would stop the
        read there, and a leading zero on a later row would be lost.
        """
        values = [str(row) for row in range(HEAD_ROWS + 50)] + [late]

        column = _column(tmp_path, values)

        assert column.dtype == dtype
        assert column.cast(pl.String).to_list()[-1] == late

    def test_a_column_empty_in_its_first_rows_is_typed_by_the_rest(self, tmp_path: Path) -> None:
        """Ensure rows past the first 100 type a column that holds nothing before them."""
        lines = [f"{row},,," for row in range(HEAD_ROWS + 5)] + ["900,7,true,x"]

        frame = _load(tmp_path, "id,a,b,c\n" + "\n".join(lines) + "\n")

        assert frame.schema == {"id": pl.Int64, "a": pl.Int64, "b": pl.Boolean, "c": pl.String}

    def test_a_boolean_column_that_turns_to_text_is_text(self, tmp_path: Path) -> None:
        """Ensure a column of booleans with one other word on a later row is text."""
        values = ["true"] * (HEAD_ROWS + 5) + ["maybe"]

        assert _column(tmp_path, values).dtype == pl.String

    def test_a_decimal_comma_reads_a_comma_as_the_point(self, tmp_path: Path) -> None:
        """Ensure `decimal_comma` types a column by the same rule, with a comma for the point."""
        text = "a;b;c;d;e\n1,5;1.5;007,5;0,12345678901234567891;5\n2,50;2;8,1;0,5;6\n"

        frame = _load(tmp_path, text, separator=";", decimal_comma=True)

        assert frame.schema == {
            "a": pl.Float64,
            "b": pl.String,
            "c": pl.String,
            "d": pl.Decimal(38, 20),
            "e": pl.Int64,
        }
        assert frame["a"].to_list() == [1.5, 2.5]
        assert frame["d"].to_list() == [Decimal("0.12345678901234567891"), Decimal("0.5")]

    def test_a_header_written_like_a_pattern_names_its_own_column(self, tmp_path: Path) -> None:
        """Ensure `^b$` is typed from its own values, and not from the column `b` it would match.

        Polars takes such a name for a pattern over every column, and `*` for
        all of them, wherever an expression names a column by its text.
        """
        frame = _load(tmp_path, "id,b,^b$,*\n1,7,007,x\n2,8,008,y\n")

        assert frame.schema == {"id": pl.Int64, "b": pl.Int64, "^b$": pl.String, "*": pl.String}
        assert frame.rows() == [(1, 7, "007", "x"), (2, 8, "008", "y")]

    @settings(max_examples=100, deadline=None)
    @given(
        names=st.lists(
            st.text(alphabet="ab^$*.+?[](){}|\\1", min_size=1, max_size=5),
            min_size=1,
            max_size=4,
            unique=True,
        ),
        padded=st.lists(st.booleans(), min_size=4, max_size=4),
    )
    def test_a_column_is_typed_by_its_place_whatever_its_name(
        self, tmp_path_factory: pytest.TempPathFactory, names: list[str], padded: list[bool]
    ) -> None:
        """Ensure no header, read as a pattern, lends a column another column's type."""
        values = ["007" if zeros else "7" for zeros in padded[: len(names)]]
        text = ",".join(names) + "\n" + ",".join(values) + "\n"

        frame = _load(tmp_path_factory.mktemp("names"), text)

        assert frame.columns == names
        assert frame.row(0) == tuple(value if value == "007" else 7 for value in values)

    def test_it_logs_the_columns_it_keeps_as_text(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Ensure `--verbose` says which columns of numbers were read as text, and why."""
        caplog.set_level(logging.INFO, logger="veridelta.engine")
        path = _csv(tmp_path, "id,zip,name\n1,00123,x\n2,02134,y\n")

        LoaderFactory.load(SourceConfig(path=path))

        assert (
            f"Read 'zip' of the csv file '{path}' as text: as a number, a value would lose a "
            "leading zero, a plus sign, or digits"
        ) in caplog.messages

    @settings(max_examples=300, deadline=None)
    @given(
        values=st.lists(
            st.text(alphabet="0123456789+-.eE", min_size=1, max_size=24), min_size=1, max_size=4
        )
    )
    def test_no_number_read_stands_for_two_texts(
        self, tmp_path_factory: pytest.TempPathFactory, values: list[str]
    ) -> None:
        """Ensure a column read as a number holds, for each text, the number that text writes.

        Python's own decimal arithmetic is the oracle. An integer column's
        values are written back as the same text. A float column's values are
        plain decimals, and the float Polars holds for each writes the same
        number, so no two different numbers share a float. A decimal column's
        values are digits and a point alone, and each is the number its text
        writes, with its sign.
        """
        column = _column(tmp_path_factory.mktemp("types"), values)

        if column.dtype.is_integer():
            assert [str(value) for value in column.to_list()] == values
        elif column.dtype == pl.Float64:
            for text, value in zip(values, column.to_list(), strict=True):
                assert re.fullmatch(r"-?(0|[1-9][0-9]*)?(\.[0-9]*)?([eE][+-]?[0-9]+)?", text)
                assert Decimal(text) == Decimal(repr(value))
        elif column.dtype.is_decimal():
            for text, value in zip(values, column.to_list(), strict=True):
                assert re.fullmatch(r"-?((0|[1-9][0-9]*)(\.[0-9]*)?|\.[0-9]+)", text)
                assert Decimal(text) == value
                assert Decimal(text).is_signed() == value.is_signed()
        else:
            assert column.to_list() == values
            assert any(not _is_a_plain_number(text) for text in values)


def _is_a_plain_number(text: str) -> bool:
    """Say whether a text writes a number that a float or an integer holds, in a plain form."""
    if not re.fullmatch(r"-?((0|[1-9][0-9]*)(\.[0-9]*)?|\.[0-9]+)([eE][+-]?[0-9]+)?", text):
        return False
    if re.fullmatch(r"-?[0-9]+E[0-9]+", text):
        # Digits around a capital E alone are a code, such as a part number, and no float.
        return False
    if text.lstrip("-").isdigit():
        return text == str(int(text)) and abs(int(text)) < 2**127
    return Decimal(text) == Decimal(repr(float(text)))


_DATE_FORMS: list[Any] = [
    pytest.param("2026-01-02", "2026-01-03", id="iso-date"),
    pytest.param("02/01/2026", "03/01/2026", id="day-first-date"),
    pytest.param("2026-01-02T10:00:00", "2026-01-03T10:00:00", id="iso-timestamp"),
    pytest.param("2026-01-02 10:00:00", "2026-01-03 10:00:00", id="timestamp-after-a-space"),
    pytest.param("02/01/2026 10:00:00", "03/01/2026 10:00:00", id="day-first-timestamp"),
    pytest.param("10:30:00", "11:45:00", id="time-of-day"),
]
"""Two values of a column that `try_parse_dates` reads as dates, timestamps, or times of day,
in each form."""


class TestCsvTypesInAComparison:
    """What the type rule changes in a verdict."""

    def _run(self, folder: Path, source: str, target: str, **settings_: Any) -> Any:
        left, right = _csv(folder, source, "legacy.csv"), _csv(folder, target, "modern.csv")
        return DiffEngine.run_from_configs(
            DiffConfig(primary_keys=["id"], **settings_),
            SourceConfig(path=left),
            SourceConfig(path=right),
        ).summary

    def test_lost_leading_zeros_are_reported(self, tmp_path: Path) -> None:
        """Ensure `00123` in the source against `123` in the target is a changed row."""
        summary = self._run(
            tmp_path,
            "id,zip,acct\n1,00123,0004501\n2,02134,0000077\n",
            "id,zip,acct\n1,123,4501\n2,2134,77\n",
        )

        assert summary.is_match is False
        assert summary.changed_count == 2
        assert summary.column_mismatches == {"zip": 2, "acct": 2}

    def test_a_lost_digit_past_what_a_float_holds_is_reported(self, tmp_path: Path) -> None:
        """Ensure two decimals of 20 digits that share a float are compared digit by digit."""
        summary = self._run(
            tmp_path,
            "id,rate\n1,0.12345678901234567891\n",
            "id,rate\n1,0.12345678901234567899\n",
        )

        assert summary.changed_count == 1

    @pytest.mark.parametrize("long_side", ["source", "target"])
    @pytest.mark.parametrize(
        ("rules", "changed"),
        [
            pytest.param([], {"amt": 1}, id="no-rule"),
            pytest.param(
                [DiffRule(column_names=["amt"], absolute_tolerance=0.001)], {}, id="tolerance"
            ),
        ],
    )
    def test_amounts_beside_a_value_no_float_holds_compare_as_numbers(
        self, tmp_path: Path, long_side: str, rules: list[DiffRule], changed: dict[str, int]
    ) -> None:
        """Ensure one value of 19 digits leaves the equal amounts beside it equal.

        One file writes each amount as a float does, and the other with 18
        decimals, one of which no float holds. That column is a decimal, so
        `162.59` equals `162.590000000000000000`, the one cell that differs is
        reported, and a tolerance forgives it. Read as text, as the column
        once was in both files, every row differed and a tolerance did nothing.
        """
        short = "id,amt\n1,162.59\n2,0.5\n3,1.25\n"
        long = "id,amt\n1,162.590000000000000000\n2,0.500000000000000000\n3,1.250000000000000001\n"
        sides = (short, long) if long_side == "target" else (long, short)

        summary = self._run(tmp_path, *sides, rules=rules)

        assert {name: count for name, count in summary.column_mismatches.items() if count} == (
            changed
        )

    def test_two_columns_of_decimals_compare_at_any_scale(self, tmp_path: Path) -> None:
        """Ensure decimals written with 19 and with 21 places compare as the numbers they are."""
        summary = self._run(
            tmp_path,
            "id,rate\n1,0.1234567890123456789\n2,7.0000000000000000001\n3,5\n",
            "id,rate\n1,0.123456789012345678900\n2,7.000000000000000000101\n3,5.0\n",
        )

        assert summary.column_mismatches == {"rate": 1}

    def test_a_leading_zero_past_the_first_rows_is_reported(self, tmp_path: Path) -> None:
        """Ensure one `00150` on row 150 of 200 is found against `150`."""
        rows = [(row, str(row)) for row in range(1, 201)]
        source = "".join(f"{row},{'00150' if row == 150 else code}\n" for row, code in rows)
        target = "".join(f"{row},{code}\n" for row, code in rows)

        summary = self._run(tmp_path, "id,code\n" + source, "id,code\n" + target)

        assert summary.changed_count == 1

    @pytest.mark.parametrize("zeros_in", ["source", "target"])
    def test_keys_that_differ_by_a_leading_zero_do_not_pair(
        self, tmp_path: Path, zeros_in: str
    ) -> None:
        """Ensure `007` and `7` are not taken for one key: no row pairs."""
        padded, plain = "id,v\n007,a\n008,b\n", "id,v\n7,a\n8,b\n"
        sides = (padded, plain) if zeros_in == "source" else (plain, padded)

        summary = self._run(tmp_path, *sides)

        assert (summary.removed_count, summary.added_count, summary.changed_count) == (2, 2, 0)

    @pytest.mark.parametrize(
        ("odd", "plain", "changed"),
        [
            pytest.param(
                "id,zip,acct,amount,flag\n1,00123,0004501,10.50,TRUE\n2,02134,0000077,3.10,FALSE\n",
                "id,zip,acct,amount,flag\n1,123,4501,10.5,true\n2,2134,77,3.1,false\n",
                {"zip": 2, "acct": 2},
                id="leading-zeros",
            ),
            pytest.param("id,n\n1,+5\n2,6\n", "id,n\n1,5\n2,6\n", {"n": 1}, id="plus-sign"),
            pytest.param(
                "id,rate\n1,0.10000000000000001\n2,0.5\n",
                "id,rate\n1,0.1\n2,0.5\n",
                {"rate": 1},
                id="digits-past-a-float",
            ),
            pytest.param(
                "id,code\n"
                + "".join(f"{row},{'00150' if row == 150 else row}\n" for row in range(200)),
                "id,code\n" + "".join(f"{row},{row}\n" for row in range(200)),
                {"code": 1},
                id="one-late-leading-zero",
            ),
            pytest.param(
                "id,code\n1,1E5\n2,2000\n", "id,code\n1,100000\n2,2000\n", {"code": 1}, id="code"
            ),
        ],
    )
    @pytest.mark.parametrize("odd_side", ["source", "target"])
    def test_text_only_one_side_holds_is_reported_from_either_side(
        self, tmp_path: Path, odd: str, plain: str, changed: dict[str, int], odd_side: str
    ) -> None:
        """Ensure a zero, a plus sign, or a digit that one file alone holds is a difference.

        Each file types its own columns, so the column is text in one file
        and a number in the other. Converted across the two types, the text
        would lose what the other file never held, and the pair would pass.
        Only the cells that differ are reported: `10.50` against `10.5` is one
        amount, and `6` in both files is one text.
        """
        sides = (odd, plain) if odd_side == "source" else (plain, odd)

        summary = self._run(tmp_path, *sides)

        assert summary.is_match is False
        assert summary.column_mismatches == changed

    @pytest.mark.parametrize("odd_side", ["source", "target"])
    def test_cells_that_hold_one_text_match_beside_a_cell_that_does_not(
        self, tmp_path: Path, odd_side: str
    ) -> None:
        """Ensure one `+1.00` does not make every other amount of its column differ.

        Read as text on one side alone, `10.50` would meet the float 10.5 of
        the other side, which is written `10.5`, and each such row would be
        reported though both files hold the same characters.
        """
        odd, plain = "id,amt\n1,+1.00\n2,10.50\n3,3\n", "id,amt\n1,1.00\n2,10.50\n3,3\n"
        sides = (odd, plain) if odd_side == "source" else (plain, odd)

        summary = self._run(tmp_path, *sides)

        assert summary.changed_count == 1
        assert summary.column_mismatches == {"amt": 1}

    def test_a_word_among_numbers_leaves_the_other_cells_equal(self, tmp_path: Path) -> None:
        """Ensure a column with one `N/A` is compared as text against a column of floats."""
        summary = self._run(
            tmp_path, "id,amt\n1,N/A\n2,10.50\n3,3.0\n", "id,amt\n1,7.25\n2,10.50\n3,3.0\n"
        )

        assert summary.column_mismatches == {"amt": 1}

    def test_columns_pair_by_the_names_the_comparison_gives_them(self, tmp_path: Path) -> None:
        """Ensure a renamed column and a header in another case are settled with their pair."""
        summary = self._run(
            tmp_path,
            "id,ZIP,acct_no\n1,123,77\n2,2134,78\n",
            "id,zip,account\n1,00123,0077\n2,02134,0078\n",
            normalize_column_names=True,
            rules=[DiffRule(column_names=["acct_no"], rename_to="account")],
        )

        assert summary.column_mismatches == {"zip": 2, "account": 2}

    def test_a_type_the_user_gave_is_not_changed_for_the_other_side(self, tmp_path: Path) -> None:
        """Ensure `schema_overrides` on one side keeps its type, whatever the other side holds.

        The column stays a number on that side, and the engine compares the
        number with the other side's text, where `00123` is not `123`.
        """
        left = _csv(tmp_path, "id,zip\n1,123\n2,5\n", "legacy.csv")
        right = _csv(tmp_path, "id,zip\n1,00123\n2,5\n", "modern.csv")

        result = DiffEngine.run_from_configs(
            DiffConfig(primary_keys=["id"]),
            SourceConfig(path=left, options={"schema_overrides": {"zip": "Int64"}}),
            SourceConfig(path=right),
        )

        assert result.changed.schema["zip_source"] == pl.Int64
        assert result.changed.schema["zip_target"] == pl.String
        assert result.changed["id"].to_list() == [1]

    def test_text_the_user_gave_one_side_is_text_on_the_other(self, tmp_path: Path) -> None:
        """Ensure `schema_overrides: {zip: String}` on one side alone compares the column as text."""
        left = _csv(tmp_path, "id,zip\n1,123\n2,5\n", "legacy.csv")
        right = _csv(tmp_path, "id,zip\n1,123.0\n2,5\n", "modern.csv")

        summary = DiffEngine.run_from_configs(
            DiffConfig(primary_keys=["id"]),
            SourceConfig(path=left, options={"schema_overrides": {"zip": "String"}}),
            SourceConfig(path=right),
        ).summary

        assert summary.column_mismatches == {"zip": 1}

    def test_a_side_typed_whole_by_its_options_is_left_as_it_is(self, tmp_path: Path) -> None:
        """Ensure `infer_schema: false` on one side makes the other side's columns text too."""
        left = _csv(tmp_path, "id,n\n1,5\n", "legacy.csv")
        right = _csv(tmp_path, "id,n\n1,5.0\n", "modern.csv")

        summary = DiffEngine.run_from_configs(
            DiffConfig(primary_keys=["id"]),
            SourceConfig(path=left),
            SourceConfig(path=right, options={"infer_schema": False}),
        ).summary

        assert summary.column_mismatches == {"n": 1}

    @pytest.mark.parametrize("odd_side", ["source", "target"])
    @pytest.mark.parametrize(("first", "second"), _DATE_FORMS)
    def test_dates_only_one_file_reads_report_the_one_cell_that_differs(
        self, tmp_path: Path, first: str, second: str, odd_side: str
    ) -> None:
        """Ensure a date column with one value that is no date in one file reports that row alone.

        Under `try_parse_dates`, the column is a date in one file and text in
        the other. Text matches a date only in ISO 8601 form, so compared
        across the two types, a day-first date would differ from the same
        characters on every row.
        """
        dates = SourceConfig(
            path=_csv(tmp_path, f"id,day\n1,{first}\n2,{second}\n3,{second}\n", "dates.csv"),
            options={"try_parse_dates": True},
        )
        odd = SourceConfig(
            path=_csv(tmp_path, f"id,day\n1,{first}\n2,{second}\n3,N/A\n", "odd.csv"),
            options={"try_parse_dates": True},
        )
        assert LoaderFactory.load(dates).collect_schema()["day"].is_temporal()
        assert LoaderFactory.load(odd).collect_schema()["day"] == pl.String
        sides = (odd, dates) if odd_side == "source" else (dates, odd)

        result = DiffEngine.run_from_configs(DiffConfig(primary_keys=["id"]), *sides)

        assert result.summary.column_mismatches == {"day": 1}
        assert result.changed["id"].to_list() == [3]
        cells = (result.changed["day_source"].item(), result.changed["day_target"].item())
        assert cells == (("N/A", second) if odd_side == "source" else (second, "N/A"))

    @pytest.mark.parametrize("csv_is", ["source", "target"])
    @pytest.mark.parametrize(("first", "second"), _DATE_FORMS)
    def test_dates_a_file_reads_compare_as_text_against_text_of_another_format(
        self, tmp_path: Path, first: str, second: str, csv_is: str
    ) -> None:
        """Ensure a date `try_parse_dates` read is the text it was read from, against a text column.

        A Parquet column of text that holds dates matches the CSV file
        written from it, and one cell of other text is one changed row.
        """
        csv = SourceConfig(
            path=_csv(tmp_path, f"id,day\n1,{first}\n2,{second}\n3,{second}\n"),
            options={"try_parse_dates": True},
        )
        assert LoaderFactory.load(csv).collect_schema()["day"].is_temporal()
        for name, last, changed in (("same", second, {}), ("odd", "N/A", {"day": 1})):
            path = tmp_path / f"{name}.parquet"
            pl.DataFrame({"id": [1, 2, 3], "day": [first, second, last]}).write_parquet(path)
            typed = SourceConfig(path=str(path))
            sides = (csv, typed) if csv_is == "source" else (typed, csv)

            summary = DiffEngine.run_from_configs(DiffConfig(primary_keys=["id"]), *sides).summary

            assert {name: count for name, count in summary.column_mismatches.items() if count} == (
                changed
            )

    @pytest.mark.parametrize("text_options", [{}, {"try_parse_dates": True}])
    @pytest.mark.parametrize("dates_are", ["source", "target"])
    def test_a_date_the_option_read_stays_a_date_under_a_rule_that_reads_the_other_side(
        self, tmp_path: Path, dates_are: str, text_options: dict[str, Any]
    ) -> None:
        """Ensure `datetime_format` reads one side's text against the dates the other file read.

        One file writes ISO 8601 dates and the other writes the month first,
        which `try_parse_dates` leaves as text. One format reads one of the
        two forms alone, so read as text for the other side, the ISO dates
        would not fit it, and the run would stop.
        """
        iso = SourceConfig(
            path=_csv(tmp_path, "id,day\n1,2026-01-05\n2,2026-02-10\n3,2026-03-15\n", "iso.csv"),
            options={"try_parse_dates": True},
        )
        us_rows = "id,day\n1,01/05/2026\n2,02/10/2026\n3,03/16/2026\n"
        us = SourceConfig(path=_csv(tmp_path, us_rows, "us.csv"), options=text_options)
        assert LoaderFactory.load(us).collect_schema()["day"] == pl.String
        sides = (iso, us) if dates_are == "source" else (us, iso)
        rules = [DiffRule(column_names=["day"], datetime_format="%m/%d/%Y")]

        result = DiffEngine.run_from_configs(DiffConfig(primary_keys=["id"], rules=rules), *sides)

        assert result.summary.column_mismatches == {"day": 1}
        assert result.changed["id"].to_list() == [3]

    @pytest.mark.parametrize("csv_is", ["source", "target"])
    def test_a_date_the_option_read_stays_a_date_under_a_cast_to_dates(
        self, tmp_path: Path, csv_is: str
    ) -> None:
        """Ensure `cast_to: Date` compares a day-first file with ISO 8601 text as two dates.

        With no rule, the two columns are compared as the text each holds,
        which differs on every row.
        """
        csv = SourceConfig(
            path=_csv(tmp_path, "id,day\n1,05/01/2026\n2,10/02/2026\n"),
            options={"try_parse_dates": True},
        )
        path = tmp_path / "typed.parquet"
        pl.DataFrame({"id": [1, 2], "day": ["2026-01-05", "2026-02-10"]}).write_parquet(path)
        typed = SourceConfig(path=str(path))
        sides = (csv, typed) if csv_is == "source" else (typed, csv)
        cast = DiffConfig(
            primary_keys=["id"], rules=[DiffRule(column_names=["day"], cast_to="Date")]
        )

        assert DiffEngine.run_from_configs(cast, *sides).summary.is_match is True
        plain = DiffEngine.run_from_configs(DiffConfig(primary_keys=["id"]), *sides).summary
        assert plain.column_mismatches == {"day": 2}

    def test_a_date_the_option_read_and_the_run_reads_as_text_is_warned_about(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Ensure a run says why day-first dates differ from the same dates as ISO 8601 text.

        Before the column was read as text there, the two matched as dates,
        so the warning names the rule that compares them as dates again, and
        a run under that rule warns of nothing.
        """
        path = _csv(tmp_path, "id,day,n\n1,05/01/2026,7\n2,10/02/2026,8\n")
        csv = SourceConfig(path=path, options={"try_parse_dates": True})
        lines = '{"id": 1, "day": "2026-01-05", "n": 7}\n{"id": 2, "day": "2026-02-10", "n": 8}\n'
        text = SourceConfig(path=_csv(tmp_path, lines, "export.ndjson"))

        plain = DiffEngine.run_from_configs(DiffConfig(primary_keys=["id"]), csv, text).summary

        assert plain.column_mismatches == {"day": 2}
        assert caplog.messages == [
            f"Read 'day' of the csv file '{path}' as the text the file holds, since the other "
            "side holds text there, though try_parse_dates reads a date or a time in it. Text "
            "that writes a date another way then differs, as 2026-01-05 does from 05/01/2026. "
            "To compare the column as dates, give it a rule with cast_to, as Date or Datetime, "
            "or with datetime_format."
        ]
        caplog.clear()
        cast = DiffConfig(
            primary_keys=["id"], rules=[DiffRule(column_names=["day"], cast_to="Date")]
        )
        assert DiffEngine.run_from_configs(cast, csv, text).summary.is_match is True
        assert caplog.messages == []

    @pytest.mark.parametrize("csv_is", ["source", "target"])
    @pytest.mark.parametrize(
        ("other", "options", "last"),
        [
            pytest.param("csv", {}, "10:02", id="csv"),
            pytest.param("csv", {}, "N/A", id="csv-with-a-value-that-is-no-time"),
            pytest.param("csv", {"try_parse_dates": True}, "N/A", id="csv-the-option-left-text"),
            pytest.param("ndjson", {}, "10:02", id="json-lines"),
            pytest.param("ndjson", {}, "N/A", id="json-lines-with-a-value-that-is-no-time"),
            pytest.param("parquet", {}, "10:02", id="parquet"),
            pytest.param("parquet", {}, "N/A", id="parquet-with-a-value-that-is-no-time"),
        ],
    )
    def test_a_time_the_option_read_is_read_by_a_format_on_both_sides(
        self,
        tmp_path: Path,
        caplog: pytest.LogCaptureFixture,
        csv_is: str,
        other: str,
        options: dict[str, Any],
        last: str,
    ) -> None:
        """Ensure a `datetime_format` reads a time of day on both sides, where one file read a time.

        The format reads the other side's text as a timestamp, which equals
        no time of day. Kept as a time, the column the option read differed
        from the same text on every row. Read as text, both sides take the format.
        """
        times = SourceConfig(
            path=_csv(tmp_path, "id,at\n1,10:00\n2,10:01\n3,10:02\n", "times.csv"),
            options={"try_parse_dates": True},
        )
        assert LoaderFactory.load(times).collect_schema()["at"] == pl.Time
        held = pl.DataFrame({"id": [1, 2, 3], "at": ["10:00", "10:01", last]})
        path = tmp_path / f"text.{other}"
        getattr(held, f"write_{other}")(path)
        text = SourceConfig(path=str(path), options=options)
        assert LoaderFactory.load(text).collect_schema()["at"] == pl.String
        sides = (times, text) if csv_is == "source" else (text, times)
        rule = DiffRule(column_names=["at"], datetime_format="%H:%M", null_values=["N/A"])

        result = DiffEngine.run_from_configs(DiffConfig(primary_keys=["id"], rules=[rule]), *sides)

        assert result.changed["id"].to_list() == ([] if last == "10:02" else [3])
        assert caplog.messages == []

    @pytest.mark.parametrize("cast", ["Date", "Datetime"])
    def test_a_time_the_option_read_stays_a_time_under_a_cast_to_dates(
        self, tmp_path: Path, cast: CastTarget
    ) -> None:
        """Ensure a cast to a date on a time of day stops the run by the column's type.

        No time converts to a date. Read as text for the other side, the
        column would stop the run on each value instead, with advice for
        text that is a date.
        """
        times = SourceConfig(
            path=_csv(tmp_path, "id,at\n1,10:00\n2,10:01\n"), options={"try_parse_dates": True}
        )
        text = SourceConfig(path=_csv(tmp_path, "id,at\n1,10:00\n2,N/A\n", "text.csv"))
        config = DiffConfig(
            primary_keys=["id"], rules=[DiffRule(column_names=["at"], cast_to=cast)]
        )

        with pytest.raises(ConfigError) as stopped:
            DiffEngine.run_from_configs(config, times, text)

        assert str(stopped.value) == (
            f"Column 'at' sets cast_to='{cast}', but holds Time, which cannot be cast to {cast}. "
            "Convert it where it is read, such as in a database query."
        )

    def test_a_time_the_option_read_and_the_run_reads_as_text_is_warned_about(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Ensure the warning about a time of day names what compares it as a time, and it works.

        No `cast_to` names a time, and a `datetime_format` reads one form
        alone. So the test follows the warning: once the other file reads its
        times too, `10:00` matches `10:00:00`, and nothing is warned of.
        """
        path = _csv(tmp_path, "id,at\n1,10:00\n2,10:01\n3,10:02\n", "times.csv")
        times = SourceConfig(path=path, options={"try_parse_dates": True})
        other = _csv(tmp_path, "id,at\n1,10:00:00\n2,10:01:00\n3,N/A\n", "other.csv")
        config = DiffConfig(primary_keys=["id"])

        plain = DiffEngine.run_from_configs(
            config, times, SourceConfig(path=other, options={"try_parse_dates": True})
        )

        assert plain.summary.column_mismatches == {"at": 3}
        assert caplog.messages == [
            f"Read 'at' of the csv file '{path}' as the text the file holds, since the other "
            "side holds text there, though try_parse_dates reads a time of day in it. Text "
            "that writes a time another way then differs, as 10:00 does from 10:00:00. The "
            "column compares as times only where both sides hold times: where the other side "
            "is a csv file, set try_parse_dates there too, and name each value that is no time "
            "in its null_values option."
        ]
        caplog.clear()
        advised = SourceConfig(
            path=other, options={"try_parse_dates": True, "null_values": ["N/A"]}
        )
        followed = DiffEngine.run_from_configs(config, times, advised)
        assert followed.changed["id"].to_list() == [3]
        assert (
            followed.changed.schema["at_source"] == followed.changed.schema["at_target"] == pl.Time
        )
        assert caplog.messages == []

    @pytest.mark.parametrize("csv_is", ["source", "target"])
    @pytest.mark.parametrize("other", ["csv", "parquet"])
    @pytest.mark.parametrize(
        ("first", "second", "dtype"),
        [
            pytest.param("01/02/2026", "03/02/2026", "Date", id="date"),
            pytest.param("01/02/2026 10:00:00", "03/02/2026 10:00:00", "Datetime", id="timestamp"),
        ],
    )
    def test_a_date_key_the_option_read_stops_the_run_against_a_key_of_text(
        self, tmp_path: Path, csv_is: str, other: str, first: str, second: str, dtype: CastTarget
    ) -> None:
        """Ensure a date key against text stops the run, and the `cast_to` it names pairs the rows.

        Read as text for the other side, the key paired no row with the same
        date in ISO 8601 form, and the run reported every row as added and
        as removed.
        """
        keyed = SourceConfig(
            path=_csv(tmp_path, f"day,v\n{first},a\n{second},b\n", "keyed.csv"),
            options={"try_parse_dates": True},
        )
        iso = [f"2026-02-0{day}{first[10:].replace(' ', 'T')}" for day in (1, 3)]
        held = pl.DataFrame({"day": iso, "v": ["a", "c"]})
        path = tmp_path / f"text.{other}"
        getattr(held, f"write_{other}")(path)
        text = SourceConfig(path=str(path))
        sides = (keyed, text) if csv_is == "source" else (text, keyed)
        read = str(LoaderFactory.load(keyed).collect_schema()["day"])
        assert read.startswith(dtype)
        types = [read if side is keyed else "String" for side in sides]
        example = "2026-01-05" if dtype == "Date" else "2026-01-05T10:30:00"

        with pytest.raises(ConfigError) as stopped:
            DiffEngine.run_from_configs(DiffConfig(primary_keys=["day"]), *sides)

        assert str(stopped.value) == (
            "Rows pair only on keys of one type, or of two integer or two float types, and "
            f"these primary keys hold two other types: 'day' ({types[0]} in the source, "
            f"{types[1]} in the target). Give each a rule with cast_to, such as cast_to: "
            f"{dtype}, so both sides hold one type. That cast reads text in ISO 8601 form "
            f"alone, such as {example}. "
            "For text in another form, set datetime_format in the rule too. Or, where a file's "
            "options read the key as dates and both sides write the date the same way, name it "
            "as String under schema_overrides there, so both sides hold text."
        )
        cast = DiffConfig(
            primary_keys=["day"], rules=[DiffRule(column_names=["day"], cast_to=dtype)]
        )
        summary = DiffEngine.run_from_configs(cast, *sides).summary
        assert (summary.added_count, summary.removed_count) == (0, 0)
        assert summary.column_mismatches == {"v": 1}

    @pytest.mark.parametrize("csv_is", ["source", "target"])
    def test_a_date_key_against_text_in_another_form_pairs_under_each_other_remedy(
        self, tmp_path: Path, csv_is: str
    ) -> None:
        """Ensure the format with the cast, and the key named as text, pair rows the cast cannot.

        Both files write `01/02/2026`. The `cast_to` the error names first
        reads ISO 8601 text alone, so it stops on the side that holds text.
        The test follows the two remedies the error names for such text.
        """
        rows = "day,v\n01/02/2026,a\n03/02/2026,{}\n"
        read = _csv(tmp_path, rows.format("b"), "read.csv")
        text = SourceConfig(path=_csv(tmp_path, rows.format("c"), "text.csv"))

        def sides(**options: Any) -> tuple[SourceConfig, SourceConfig]:
            keyed = SourceConfig(path=read, options={"try_parse_dates": True, **options})
            return (keyed, text) if csv_is == "source" else (text, keyed)

        def ruled(**settings: Any) -> DiffConfig:
            return DiffConfig(
                primary_keys=["day"], rules=[DiffRule(column_names=["day"], **settings)]
            )

        plain = DiffConfig(primary_keys=["day"])
        with pytest.raises(ConfigError) as stopped:
            DiffEngine.run_from_configs(plain, *sides())
        assert str(stopped.value).endswith(
            "Give each a rule with cast_to, such as cast_to: Date, so both sides hold one type. "
            "That cast reads text in ISO 8601 form alone, such as 2026-01-05. For text in "
            "another form, set datetime_format in the rule too. Or, where a file's options read "
            "the key as dates and both sides write the date the same way, name it as String "
            "under schema_overrides there, so both sides hold text."
        )
        other = "target" if csv_is == "source" else "source"
        with pytest.raises(
            DataIntegrityError, match=f"2 values do not convert to it in the {other} dataset"
        ):
            DiffEngine.run_from_configs(ruled(cast_to="Date"), *sides())
        for config, pair in (
            (ruled(cast_to="Date", datetime_format="%d/%m/%Y"), sides()),
            (plain, sides(schema_overrides={"day": "String"})),
        ):
            summary = DiffEngine.run_from_configs(config, *pair).summary
            assert (summary.added_count, summary.removed_count) == (0, 0)
            assert summary.column_mismatches == {"v": 1}

    @pytest.mark.parametrize("csv_is", ["source", "target"])
    def test_a_date_key_named_as_text_pairs_no_row_where_the_sides_write_the_date_two_ways(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture, csv_is: str
    ) -> None:
        """Ensure the error says where the key named as text pairs rows: one form on both sides.

        One file writes `01/02/2026` and the other `2026-02-01`. Named as
        `String` under `schema_overrides`, the key pairs no row, and no
        warning says so, which is why the error states the condition. The
        `cast_to` it names first pairs each row.
        """
        read = _csv(tmp_path, "day,v\n01/02/2026,a\n03/02/2026,b\n", "read.csv")
        text = SourceConfig(path=_csv(tmp_path, "day,v\n2026-02-01,a\n2026-02-03,b\n", "iso.csv"))

        def sides(**options: Any) -> tuple[SourceConfig, SourceConfig]:
            keyed = SourceConfig(path=read, options={"try_parse_dates": True, **options})
            return (keyed, text) if csv_is == "source" else (text, keyed)

        plain = DiffConfig(primary_keys=["day"])
        with pytest.raises(ConfigError) as stopped:
            DiffEngine.run_from_configs(plain, *sides())
        assert str(stopped.value).endswith(
            "Or, where a file's options read the key as dates and both sides write the date the "
            "same way, name it as String under schema_overrides there, so both sides hold text."
        )

        named = DiffEngine.run_from_configs(plain, *sides(schema_overrides={"day": "String"}))

        assert (named.summary.added_count, named.summary.removed_count) == (2, 2)
        assert caplog.messages == []
        cast = DiffConfig(
            primary_keys=["day"], rules=[DiffRule(column_names=["day"], cast_to="Date")]
        )
        assert DiffEngine.run_from_configs(cast, *sides()).summary.is_match is True

    @pytest.mark.parametrize("csv_is", ["source", "target"])
    @pytest.mark.parametrize(
        ("first", "second"),
        [
            pytest.param("01/02/2026", "03/02/2026", id="date"),
            pytest.param("2026-02-01T10:00:00", "2026-02-03T10:00:00", id="timestamp"),
        ],
    )
    def test_a_date_key_cast_to_text_pairs_on_the_text_both_files_hold(
        self,
        tmp_path: Path,
        caplog: pytest.LogCaptureFixture,
        csv_is: str,
        first: str,
        second: str,
    ) -> None:
        """Ensure two files of the same rows match on a key `try_parse_dates` read, cast to text.

        Kept as a date, the key came out of the cast as `2026-02-01`, which
        pairs no row with the `01/02/2026` the other file holds. Both sides
        were text by then, so nothing stopped the run, and it reported every
        row as added and as removed. Read as text, the key pairs each row,
        and the run warns that it compares the file's own text.
        """
        rows = f"day,v\n{first},a\n{second},b\n"
        keyed = SourceConfig(
            path=_csv(tmp_path, rows, "keyed.csv"), options={"try_parse_dates": True}
        )
        text = SourceConfig(path=_csv(tmp_path, rows, "text.csv"))
        sides = (keyed, text) if csv_is == "source" else (text, keyed)
        assert LoaderFactory.load(keyed).collect_schema()["day"].is_temporal()
        config = DiffConfig(
            primary_keys=["day"], rules=[DiffRule(column_names=["day"], cast_to="String")]
        )

        summary = DiffEngine.run_from_configs(config, *sides).summary

        assert summary.is_match is True
        assert (summary.added_count, summary.removed_count) == (0, 0)
        assert [message.partition(", since")[0] for message in caplog.messages] == [
            f"Read 'day' of the csv file '{keyed.path}' as the text the file holds"
        ]

    def test_a_date_key_cast_to_text_pairs_no_row_with_text_in_another_form(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Ensure a key cast to text is compared as the file's own text, and the run says so.

        The file writes `01/02/2026` and the other side `2026-02-01`. As
        text the two pair no row, and the warning names the casts that
        compare the key as dates. The test follows it, and the rows pair.
        """
        keyed = SourceConfig(
            path=_csv(tmp_path, "day,v\n01/02/2026,a\n03/02/2026,b\n", "keyed.csv"),
            options={"try_parse_dates": True},
        )
        text = SourceConfig(path=_csv(tmp_path, "day,v\n2026-02-01,a\n2026-02-03,b\n", "iso.csv"))

        def ruled(cast: CastTarget) -> DiffConfig:
            return DiffConfig(
                primary_keys=["day"], rules=[DiffRule(column_names=["day"], cast_to=cast)]
            )

        summary = DiffEngine.run_from_configs(ruled("String"), keyed, text).summary

        assert (summary.added_count, summary.removed_count) == (2, 2)
        assert caplog.messages == [
            f"Read 'day' of the csv file '{keyed.path}' as the text the file holds, since the "
            "other side holds text there, though try_parse_dates reads a date or a time in it. "
            "Text that writes a date another way then differs, as 2026-01-05 does from "
            "05/01/2026. To compare the column as dates, give it a rule with cast_to, as Date or "
            "Datetime, or with datetime_format."
        ]
        assert DiffEngine.run_from_configs(ruled("Date"), keyed, text).summary.is_match is True

    @pytest.mark.parametrize(
        ("rows", "options"),
        [
            pytest.param("01/02/2026", {"try_parse_dates": True}, id="dates-on-both-sides"),
            pytest.param("2026-02-01", {}, id="iso-text-on-both-sides"),
            pytest.param("01/02/2026", {}, id="other-text-on-both-sides"),
        ],
    )
    def test_a_date_key_of_one_type_on_both_sides_pairs_its_rows(
        self,
        tmp_path: Path,
        caplog: pytest.LogCaptureFixture,
        rows: str,
        options: dict[str, Any],
    ) -> None:
        """Ensure two files that hold a date key one way pair on it, with no warning."""
        left = _csv(tmp_path, f"day,v\n{rows},a\n", "legacy.csv")
        right = _csv(tmp_path, f"day,v\n{rows},b\n", "modern.csv")

        summary = DiffEngine.run_from_configs(
            DiffConfig(primary_keys=["day"]),
            SourceConfig(path=left, options=options),
            SourceConfig(path=right, options=options),
        ).summary

        assert (summary.added_count, summary.removed_count) == (0, 0)
        assert summary.column_mismatches == {"v": 1}
        assert caplog.messages == []

    @pytest.mark.parametrize(
        ("rules", "warned"),
        [
            pytest.param([], True, id="no-rule"),
            pytest.param(
                [DiffRule(column_names=["at"], datetime_format="%H:%M")], False, id="format"
            ),
        ],
    )
    def test_a_time_key_read_as_text_is_not_called_a_number(
        self,
        tmp_path: Path,
        caplog: pytest.LogCaptureFixture,
        rules: list[DiffRule],
        warned: bool,
    ) -> None:
        """Ensure a key of times pairs on the text both files hold, with the warning about a time alone.

        The warning about a key read as text speaks of a key that is no plain
        number, and of `pad_zeros`, which is no help for a time of day.
        """
        left = _csv(tmp_path, "at,v\n10:00,a\n10:01,b\n", "legacy.csv")
        right = _csv(tmp_path, "at,v\n10:00,a\n10:01,c\n", "modern.csv")

        summary = DiffEngine.run_from_configs(
            DiffConfig(primary_keys=["at"], rules=rules),
            SourceConfig(path=left, options={"try_parse_dates": True}),
            SourceConfig(path=right),
        ).summary

        assert (summary.added_count, summary.removed_count) == (0, 0)
        assert summary.column_mismatches == {"v": 1}
        assert [message.partition(", since")[0] for message in caplog.messages] == (
            [f"Read 'at' of the csv file '{left}' as the text the file holds"] if warned else []
        )

    @pytest.mark.parametrize("dates_are", ["source", "target"])
    @pytest.mark.parametrize(
        "governs",
        [
            pytest.param({"column_names": ["day"]}, id="rule-that-names-the-column"),
            pytest.param({"pattern": "^da"}, id="rule-with-a-pattern"),
        ],
    )
    def test_a_format_on_dates_the_option_read_is_warned_to_read_one_side_alone(
        self,
        tmp_path: Path,
        caplog: pytest.LogCaptureFixture,
        dates_are: str,
        governs: dict[str, Any],
    ) -> None:
        """Ensure a run and `validate` say that a format skips the file `try_parse_dates` read.

        The option reads `01/02/2026` day first, and a format that puts the
        month first reads the same cells of the other file as other dates, so
        every row differs. The verdict stays. The test follows the warning:
        named as text in the file's options, the column takes the format on
        both sides and matches. A rule whose pattern matches the column is
        warned as one that names it.
        """
        rows = "id,day\n1,01/02/2026\n2,03/04/2026\n"
        read = _csv(tmp_path, rows, "read.csv")
        text = SourceConfig(path=_csv(tmp_path, rows, "text.csv"))
        config = DiffConfig(
            primary_keys=["id"], rules=[DiffRule(datetime_format="%m/%d/%Y", **governs)]
        )
        other = "target" if dates_are == "source" else "source"
        types = ("Date", "String") if dates_are == "source" else ("String", "Date")
        warning = (
            f"rules[0] sets datetime_format on 'day', which holds {types[0]} in the source and "
            f"{types[1]} in the target, so the format reads the {other} alone. try_parse_dates "
            f"read 'day' of the {dates_are}'s csv file as dates before any rule, and takes "
            "01/02/2026 for 1 February whatever the format says. If that file writes its dates "
            "in the format, name 'day' as String under schema_overrides in its options, so the "
            "format reads both sides."
        )

        def sides(**options: Any) -> tuple[SourceConfig, SourceConfig]:
            dates = SourceConfig(path=read, options={"try_parse_dates": True, **options})
            return (dates, text) if dates_are == "source" else (text, dates)

        summary = DiffEngine.run_from_configs(config, *sides()).summary

        assert summary.column_mismatches == {"day": 2}
        assert caplog.messages == [warning]
        findings = DiffEngine.check_configs(config, *sides(), schemas=True)
        assert [(finding.severity, finding.message) for finding in findings] == [
            ("warning", warning)
        ]
        caplog.clear()
        advised = sides(schema_overrides={"day": "String"})
        assert DiffEngine.run_from_configs(config, *advised).summary.is_match is True
        assert caplog.messages == []
        assert DiffEngine.check_configs(config, *advised, schemas=True) == []

    @pytest.mark.parametrize("dates_are", ["source", "target"])
    def test_a_format_beside_dates_the_options_name_draws_no_such_warning(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture, dates_are: str
    ) -> None:
        """Ensure the warning speaks only of dates that `try_parse_dates` read.

        A column named `Date` under `schema_overrides` holds the type its
        user chose, and no option read it day first. So a format on it beside
        text reads the text alone, as the user set it up, and nothing is
        warned of in a run or in `validate`.
        """
        named = SourceConfig(
            path=_csv(tmp_path, "id,day\n1,2026-02-01\n2,2026-04-03\n", "named.csv"),
            options={"schema_overrides": {"day": "Date"}},
        )
        text = SourceConfig(path=_csv(tmp_path, "id,day\n1,01/02/2026\n2,03/04/2026\n", "text.csv"))
        sides = (named, text) if dates_are == "source" else (text, named)
        config = DiffConfig(
            primary_keys=["id"], rules=[DiffRule(column_names=["day"], datetime_format="%d/%m/%Y")]
        )
        assert LoaderFactory.load(named).collect_schema()["day"] == pl.Date

        summary = DiffEngine.run_from_configs(config, *sides).summary

        assert summary.is_match is True
        assert caplog.messages == []
        assert DiffEngine.check_configs(config, *sides, schemas=True) == []

    def test_it_logs_the_columns_it_reads_as_text_for_the_other_side(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Ensure `--verbose` names a column read as text because the other file holds text."""
        caplog.set_level(logging.INFO, logger="veridelta.engine")

        self._run(tmp_path, "id,zip\n1,123\n", "id,zip\n1,00123\n")

        assert (
            f"Read 'zip' of the csv file '{tmp_path / 'legacy.csv'}' as text, as the other "
            "side holds text there"
        ) in caplog.messages

    def test_validate_reads_the_types_a_run_compares(self, tmp_path: Path) -> None:
        """Ensure `validate --schemas` settles a CSV pair's types as a run does.

        The key is text in one file alone. Checked with each file's own
        types, the pair would be refused for a key of two types, and a run
        compares it.
        """
        left = _csv(tmp_path, "id,v\n007,a\n", "legacy.csv")
        right = _csv(tmp_path, "id,v\n7,a\n", "modern.csv")

        findings = DiffEngine.check_configs(
            DiffConfig(primary_keys=["id"]),
            SourceConfig(path=left),
            SourceConfig(path=right),
            schemas=True,
        )

        assert findings == []

    @pytest.mark.parametrize("csv_is", ["source", "target"])
    @pytest.mark.parametrize(
        ("held", "written", "changed"),
        [
            pytest.param("250.00", "250.00", {}, id="equal-text"),
            pytest.param("250.0", "250.00", {"code": 1}, id="one-number-two-texts"),
            pytest.param("true", "true", {}, id="a-boolean-word"),
            pytest.param("20", "20", {}, id="a-whole-amount"),
        ],
    )
    @pytest.mark.parametrize(
        "dtype", [pl.String(), pl.Categorical(), pl.Enum(["250.00", "250.0", "true", "20", "x"])]
    )
    def test_a_column_is_text_where_a_side_of_another_format_holds_text(
        self,
        tmp_path: Path,
        csv_is: str,
        held: str,
        written: str,
        changed: dict[str, int],
        dtype: pl.DataType,
    ) -> None:
        """Ensure a CSV column is compared as the text it holds against a column of text.

        Its own values would make `250.00` the float 250.0, which is written
        `250.0`: the text `250.0` would match it, and the text `250.00` it
        was exported from would not.
        """
        csv = SourceConfig(path=_csv(tmp_path, f"id,code\n1,{written}\n2,x\n3,\n"))
        pl.DataFrame({"id": [1, 2, 3], "code": [held, "x", None]}).with_columns(
            pl.col("code").cast(dtype)
        ).write_parquet(tmp_path / "typed.parquet")
        typed = SourceConfig(path=str(tmp_path / "typed.parquet"))
        csv_alone = SourceConfig(path=_csv(tmp_path, f"id,code\n1,{written}\n", "alone.csv"))
        pl.DataFrame({"id": [1], "code": [held]}).with_columns(
            pl.col("code").cast(dtype)
        ).write_parquet(tmp_path / "alone.parquet")
        typed_alone = SourceConfig(path=str(tmp_path / "alone.parquet"))

        for one, other in ((csv, typed), (csv_alone, typed_alone)):
            sides = (one, other) if csv_is == "source" else (other, one)
            summary = DiffEngine.run_from_configs(DiffConfig(primary_keys=["id"]), *sides).summary

            assert {name: count for name, count in summary.column_mismatches.items() if count} == (
                changed
            )

    @pytest.mark.parametrize("csv_is", ["source", "target"])
    def test_a_key_pairs_with_a_key_another_format_holds_as_text(
        self, tmp_path: Path, csv_is: str, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Ensure a CSV key of digits pairs with the same key held as text, with no warning."""
        csv = SourceConfig(path=_csv(tmp_path, "id,v\n1,a\n2,b\n"))
        pl.DataFrame({"id": ["1", "2"], "v": ["a", "b"]}).write_parquet(tmp_path / "t.parquet")
        typed = SourceConfig(path=str(tmp_path / "t.parquet"))
        sides = (csv, typed) if csv_is == "source" else (typed, csv)

        summary = DiffEngine.run_from_configs(DiffConfig(primary_keys=["id"]), *sides).summary

        assert summary.is_match is True
        assert caplog.messages == []

    def test_a_type_the_user_gave_stays_against_text_in_another_format(
        self, tmp_path: Path
    ) -> None:
        """Ensure `schema_overrides` keeps a CSV column a number beside a column of text."""
        csv = _csv(tmp_path, "id,code\n1,250.00\n")
        pl.DataFrame({"id": [1], "code": ["250.00"]}).write_parquet(tmp_path / "t.parquet")

        result = DiffEngine.run_from_configs(
            DiffConfig(primary_keys=["id"]),
            SourceConfig(path=csv, options={"schema_overrides": {"code": "Float64"}}),
            SourceConfig(path=str(tmp_path / "t.parquet")),
        )

        assert result.changed.schema["code_source"] == pl.Float64
        assert result.summary.column_mismatches == {"code": 1}

    @pytest.mark.parametrize("odd_side", ["source", "target"])
    def test_a_key_read_as_text_for_the_other_csv_file_is_warned_about(
        self, tmp_path: Path, odd_side: str, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Ensure a run says why no row pairs when one file writes its keys another way."""
        odd, plain = "id,v\n 1,a\n2 ,b\n", "id,v\n1,a\n2,b\n"
        sides = (odd, plain) if odd_side == "source" else (plain, odd)
        name = "modern.csv" if odd_side == "source" else "legacy.csv"

        summary = self._run(tmp_path, *sides)

        assert (summary.removed_count, summary.added_count) == (2, 2)
        assert caplog.messages == [
            f"Read the primary key 'id' of the csv file '{tmp_path / name}' as text, since the "
            "other csv file writes a key there that is no plain number, such as one with a "
            "leading zero or a space. Rows pair only where both files write a key with the "
            "same characters. A rule on the key, such as pad_zeros or whitespace_mode, makes "
            "both sides write it one way."
        ]

    def test_a_number_of_another_format_is_not_settled(self, tmp_path: Path) -> None:
        """Ensure a Parquet file holds its own types: its number meets the CSV file's text."""
        left = _csv(tmp_path, "id,zip\n1,00123\n", "legacy.csv")
        pl.DataFrame({"id": [1], "zip": [123]}).write_parquet(tmp_path / "modern.parquet")

        summary = DiffEngine.run_from_configs(
            DiffConfig(primary_keys=["id"]),
            SourceConfig(path=left),
            SourceConfig(path=str(tmp_path / "modern.parquet")),
        ).summary

        assert summary.column_mismatches == {"zip": 1}

    def test_a_late_change_of_type_is_a_difference_not_a_crash(self, tmp_path: Path) -> None:
        """Ensure a column that holds `N/A` against `LOST` past row 100 reports those rows.

        Polars alone stops there, and advises `ignore_errors`, under which
        both values read as empty and match.
        """
        head = "".join(f"{row},{row}\n" for row in range(1500))
        source = head + "".join(f"{row},N/A\n" for row in range(1500, 2000))
        target = head + "".join(f"{row},LOST\n" for row in range(1500, 2000))

        summary = self._run(tmp_path, "id,zip\n" + source, "id,zip\n" + target)

        assert summary.changed_count == 500

    def test_amounts_still_take_a_tolerance(self, tmp_path: Path) -> None:
        """Ensure a column of amounts stays numeric, so `absolute_tolerance` applies to it."""
        summary = self._run(
            tmp_path,
            "id,amount\n1,10.50\n2,3.10\n",
            "id,amount\n1,10.5\n2,3.11\n",
            default_absolute_tolerance=0.05,
        )

        assert summary.is_match is True


class TestCsvTypeOptions:
    """How the reader options that give types meet the type rule."""

    _FILE = "id,code,amount\n1,007,1.5\n2,8,2\n"

    def test_infer_schema_false_reads_every_column_as_text(self, tmp_path: Path) -> None:
        """Ensure the option means what it means to Polars."""
        frame = _load(tmp_path, self._FILE, infer_schema=False)

        assert frame.rows() == [("1", "007", "1.5"), ("2", "8", "2")]

    def test_infer_schema_true_types_the_file_as_no_option_does(self, tmp_path: Path) -> None:
        """Ensure writing the default out changes nothing."""
        frame = _load(tmp_path, self._FILE, infer_schema=True)

        assert frame.schema == {"id": pl.Int64, "code": pl.String, "amount": pl.Float64}

    @pytest.mark.parametrize(
        "overrides",
        [
            pytest.param({"code": "Int64"}, id="by-name"),
            pytest.param({"code": pl.Int64}, id="a-polars-type"),
            pytest.param(["Int64", "Int64"], id="in-the-file's-order"),
        ],
    )
    def test_schema_overrides_gives_a_column_the_type_the_user_wrote(
        self, tmp_path: Path, overrides: Any
    ) -> None:
        """Ensure a declared type wins for its column, and the rule types the others."""
        frame = _load(tmp_path, self._FILE, schema_overrides=overrides)

        assert frame.schema == {"id": pl.Int64, "code": pl.Int64, "amount": pl.Float64}
        assert frame["code"].to_list() == [7, 8]

    def test_schema_gives_every_type(self, tmp_path: Path) -> None:
        """Ensure a whole schema is read as written, by the names `cast_to` uses."""
        schema = {"id": "String", "code": "Int64", "amount": "Float64"}

        frame = _load(tmp_path, self._FILE, schema=schema)

        assert frame.rows() == [("1", 7, 1.5), ("2", 8, 2.0)]

    def test_a_type_name_no_rule_uses_is_refused(self, tmp_path: Path) -> None:
        """Ensure a misspelled type fails with the names that are taken."""
        path = _csv(tmp_path, self._FILE)

        with pytest.raises(ConfigError) as caught:
            LoaderFactory.load(
                SourceConfig(path=path, options={"schema_overrides": {"id": "Text"}})
            )

        assert str(caught.value) == (
            "The reader option 'schema_overrides' names the type 'Text', which is none it takes. "
            "A type is one of 'Boolean', 'Date', 'Datetime', 'Float64', 'Int64', and 'String'."
        )

    def test_infer_schema_length_types_the_columns_from_that_many_rows(
        self, tmp_path: Path
    ) -> None:
        """Ensure the rule reads only the rows the user asked for, and zero rows means text."""
        text = "id,code\n1,5\n2,x7\n"

        assert _load(tmp_path, text, infer_schema_length=2)["code"].to_list() == ["5", "x7"]
        assert _load(tmp_path, text, infer_schema_length=None)["code"].to_list() == ["5", "x7"]
        assert _load(tmp_path, text, infer_schema_length=0)["id"].to_list() == ["1", "2"]
        assert _load(tmp_path, "id,n\n1,5\n2,7\n", infer_schema_length=1)["n"].to_list() == [5, 7]

    @pytest.mark.parametrize(
        "later",
        [
            pytest.param("007", id="leading-zero"),
            pytest.param("+7", id="plus-sign"),
            pytest.param("7.5", id="another-number"),
            pytest.param(_CANARY, id="text"),
        ],
    )
    def test_a_later_value_is_held_to_the_rule_that_typed_the_first_rows(
        self, tmp_path: Path, later: str
    ) -> None:
        """Ensure `infer_schema_length` never reads a later `007` as the number 7.

        Polars parses it as an integer with no error, so both sides of a
        comparison would hold 7 where one file holds `007`.
        """
        message = _failure(tmp_path, f"id,code\n1,5\n2,{later}\n", infer_schema_length=1)

        assert message == (
            f"The csv file '{tmp_path / 'data.csv'}' sets infer_schema_length, so its first 1 "
            "rows alone gave 'code' a type, and a later value does not fit that type, or would "
            "lose a leading zero, a plus sign, or digits as it. Remove infer_schema_length from "
            "the file's options, so that the whole file decides each column's type, or give "
            "the column a type under schema_overrides, such as String."
        )

    def test_a_pair_typed_from_its_first_rows_does_not_pass_on_a_late_zero(
        self, tmp_path: Path
    ) -> None:
        """Ensure `00150` on row 150 against `150` stops a run that types from 100 rows."""
        rows = [(row, str(row)) for row in range(1, 201)]
        source = "".join(f"{row},{'00150' if row == 150 else code}\n" for row, code in rows)
        target = "".join(f"{row},{code}\n" for row, code in rows)
        options = {"infer_schema_length": 100}

        with pytest.raises(ConnectorError, match="gave 'code' a type"):
            DiffEngine.run_from_configs(
                DiffConfig(primary_keys=["id"]),
                SourceConfig(path=_csv(tmp_path, "id,code\n" + source, "a.csv"), options=options),
                SourceConfig(path=_csv(tmp_path, "id,code\n" + target, "b.csv"), options=options),
            )

    @pytest.mark.parametrize(
        "overrides",
        [
            pytest.param({"nocol": "String"}, id="by-name"),
            pytest.param({"code": "String", "Amount": "Float64"}, id="one-of-two"),
        ],
    )
    def test_schema_overrides_for_a_column_the_file_does_not_hold_is_refused(
        self, tmp_path: Path, overrides: dict[str, str]
    ) -> None:
        """Ensure a misspelled name is not passed over, which would leave its column untyped."""
        path = _csv(tmp_path, self._FILE)
        missing = next(name for name in overrides if name != "code")

        with pytest.raises(ConfigError) as caught:
            LoaderFactory.load(SourceConfig(path=path, options={"schema_overrides": overrides}))

        assert str(caught.value) == (
            f"The reader option schema_overrides names '{missing}', and the csv file '{path}' "
            "holds no such column. Write each name as the file's header does, before "
            "normalize_column_names or a rename_to changes it."
        )

    def test_schema_overrides_may_type_the_row_index(self, tmp_path: Path) -> None:
        """Ensure a name the reader adds counts as a column of the file."""
        options: dict[str, Any] = {"row_index_name": "row", "schema_overrides": {"row": pl.UInt32}}

        frame = _load(tmp_path, self._FILE, **options)

        assert frame["row"].to_list() == [0, 1]

    @pytest.mark.parametrize(
        "options",
        [
            pytest.param({"schema_overrides": {"code": "Int64"}}, id="schema-overrides"),
            pytest.param({"schema": {"id": "Int64", "code": "Int64"}}, id="schema"),
        ],
    )
    def test_a_value_its_given_type_cannot_hold_fails_as_the_file_loads(
        self, tmp_path: Path, options: dict[str, Any]
    ) -> None:
        """Ensure the failure names the column and the fix, and never the value or `ignore_errors`."""
        message = _failure(tmp_path, f"id,code\n1,5\n2,{_CANARY}\n", **options)

        assert message.startswith(
            f"Column 'code' (column 2) of the csv file '{tmp_path / 'data.csv'}' holds a value "
            "that does not read as Int64, the type its reader options give it"
        )
        assert "such as String under schema_overrides, or remove infer_schema_length" in message
        assert _CANARY not in message
        assert "ignore_errors" not in message

    def test_a_row_index_and_a_file_path_column_keep_their_types(self, tmp_path: Path) -> None:
        """Ensure the columns the reader adds are not typed as the file's are."""
        path = _csv(tmp_path, self._FILE)
        options = {"row_index_name": "row", "include_file_paths": "file"}

        frame = LoaderFactory.load(SourceConfig(path=path, options=options)).collect()

        assert frame.schema == {
            "row": pl.UInt32,
            "id": pl.Int64,
            "code": pl.String,
            "amount": pl.Float64,
            "file": pl.String,
        }

    def test_names_the_reader_makes_are_typed_too(self, tmp_path: Path) -> None:
        """Ensure a file with no header, new names, or a repeated name is typed by the same rule."""
        unheaded = _load(tmp_path, "1,007\n2,8\n", has_header=False)
        renamed = _load(tmp_path, "1,007\n2,8\n", has_header=False, new_columns=["id", "code"])
        repeated = _load(tmp_path, "a,a\n1,007\n")

        assert unheaded.dtypes == [pl.Int64, pl.String]
        assert unheaded.columns == pl.read_csv(tmp_path / "data.csv", has_header=False).columns
        assert renamed.schema == {"id": pl.Int64, "code": pl.String}
        assert repeated.schema == {"a": pl.Int64, "a_duplicated_0": pl.String}

    def test_null_values_and_n_rows_reach_both_reads(self, tmp_path: Path) -> None:
        """Ensure a value the user calls empty types no column, and rows left out type none."""
        text = "id,code\n1,NA\n2,5\n3,007\n"

        frame = _load(tmp_path, text, null_values=["NA"], n_rows=2)

        assert frame.rows() == [(1, None), (2, 5)]

    def test_try_parse_dates_reads_dates_and_keeps_codes_as_text(self, tmp_path: Path) -> None:
        """Ensure Polars still tells a date from other text, and a code stays text."""
        text = "id,day,code,note\n1,2026-01-31,007,x\n2,2026-02-01,8,y\n"

        frame = _load(tmp_path, text, try_parse_dates=True)

        assert frame.schema == {
            "id": pl.Int64,
            "day": pl.Date,
            "code": pl.String,
            "note": pl.String,
        }

    def test_try_parse_dates_leaves_a_file_of_numbers_as_it_is(self, tmp_path: Path) -> None:
        """Ensure a file with no text column, which can hold no date, keeps its types."""
        frame = _load(tmp_path, "id,n\n1,2\n3,4\n", try_parse_dates=True)

        assert frame.schema == {"id": pl.Int64, "n": pl.Int64}

    def test_try_parse_dates_reads_a_timestamp_and_no_column_that_mixes_one_with_a_date(
        self, tmp_path: Path
    ) -> None:
        """Ensure a date among timestamps keeps its column text, where it would read as midnight."""
        text = (
            "id,at,mixed,late\n"
            "1,2026-01-01T10:00:00,2026-01-01T10:00:00,\n"
            "2,2026-01-02T11:00:00,2026-01-02,2026-01-02\n"
        )

        frame = _load(tmp_path, text, try_parse_dates=True)

        assert frame.schema == {
            "id": pl.Int64,
            "at": pl.Datetime("us"),
            "mixed": pl.String,
            "late": pl.Date,
        }
        assert frame["mixed"].to_list() == ["2026-01-01T10:00:00", "2026-01-02"]

    def test_try_parse_dates_keeps_a_column_text_when_a_later_value_is_no_date(
        self, tmp_path: Path
    ) -> None:
        """Ensure the first values only propose a date: the whole column is held to it.

        Each column that fails is dropped by itself, so a column of dates
        beside it is still read as dates.
        """
        rows = "".join(
            f"{row},2026-01-{row % 28 + 1:02d},2026-02-{row % 28 + 1:02d},2026-03-01\n"
            for row in range(HEAD_ROWS + 50)
        )
        text = f"id,day,other,kept\n{rows}9999,n/a,unknown,2026-03-02\n"

        frame = _load(tmp_path, text, try_parse_dates=True)

        assert frame.schema == {
            "id": pl.Int64,
            "day": pl.String,
            "other": pl.String,
            "kept": pl.Date,
        }
        assert frame["day"].to_list()[-2:] == ["2026-01-10", "n/a"]

    def test_try_parse_dates_keeps_text_when_a_later_value_is_a_date_among_timestamps(
        self, tmp_path: Path
    ) -> None:
        """Ensure a date past the first values is not read as midnight, which it does not write."""
        rows = "".join(f"{row},2026-01-01T10:00:00\n" for row in range(HEAD_ROWS + 1))

        frame = _load(tmp_path, f"id,at\n{rows}9999,2026-01-02\n", try_parse_dates=True)

        assert frame.schema == {"id": pl.Int64, "at": pl.String}
        assert frame["at"].to_list()[-1] == "2026-01-02"

    def test_try_parse_dates_keeps_a_time_of_day_text_when_a_later_value_is_no_time(
        self, tmp_path: Path
    ) -> None:
        """Ensure a column of times is held to the whole file, as a column of dates is.

        Polars converts a column of times after it reads it, so a value that
        is no time fails another way than a date does. The load stopped on
        it, with the value in the message, where a date column stays text.
        """
        rows = "".join(f"{row},10:30:00,11:45:00\n" for row in range(HEAD_ROWS + 50))

        frame = _load(tmp_path, f"id,at,kept\n{rows}9999,N/A,12:00:00\n", try_parse_dates=True)

        assert frame.schema == {"id": pl.Int64, "at": pl.String, "kept": pl.Time}
        assert frame["at"].to_list()[-2:] == ["10:30:00", "N/A"]

    def test_two_files_of_times_report_the_one_value_that_is_no_time(self, tmp_path: Path) -> None:
        """Ensure a later value that is no time is one changed row, and stops no run."""
        rows = "".join(f"{row},10:30:00\n" for row in range(HEAD_ROWS + 50))
        times = _csv(tmp_path, f"id,at\n{rows}9999,10:30:00\n", "times.csv")
        odd = _csv(tmp_path, f"id,at\n{rows}9999,N/A\n", "odd.csv")
        options: dict[str, Any] = {"try_parse_dates": True}

        result = DiffEngine.run_from_configs(
            DiffConfig(primary_keys=["id"]),
            SourceConfig(path=times, options=options),
            SourceConfig(path=odd, options=options),
        )

        assert result.summary.column_mismatches == {"at": 1}
        assert result.changed["id"].to_list() == [9999]

    def test_try_parse_dates_keeps_text_when_the_check_fails_another_way(
        self, tmp_path: Path, mocker: MockerFixture
    ) -> None:
        """Ensure a failure that names no column leaves every proposed date as text."""
        rows = "".join(f"{row},2026-01-01\n" for row in range(HEAD_ROWS + 1))
        mocker.patch.object(_reading, "_UNPARSED", re.compile("a message Polars never writes"))

        frame = _load(tmp_path, f"id,day\n{rows}9999,n/a\n", try_parse_dates=True)

        assert frame.schema == {"id": pl.Int64, "day": pl.String}

    def test_try_parse_dates_takes_one_pass_over_the_file_for_its_dates(
        self, tmp_path: Path, mocker: MockerFixture
    ) -> None:
        """Ensure no scan of the file infers a type, which for dates reads one value at a time.

        On 1,000,000 rows of 8 columns that inference took 11 seconds for
        one file, against 0.2 seconds for the read without the option.
        """
        path = _csv(tmp_path, "id,day\n1,2026-01-31\n2,2026-02-01\n")
        scan = mocker.spy(pl, "scan_csv")

        LoaderFactory.load(SourceConfig(path=path, options={"try_parse_dates": True}))

        assert scan.call_args_list
        assert all(call.kwargs["infer_schema"] is False for call in scan.call_args_list)

    def test_infer_schema_length_holds_a_date_its_first_rows_give(self, tmp_path: Path) -> None:
        """Ensure the first rows decide a date under the option, and a later value stops the load."""
        dates = "id,day\n1,2026-01-01\n2,2026-01-02\n3,2026-01-03\n"
        options: dict[str, Any] = {"try_parse_dates": True, "infer_schema_length": 2}

        assert _load(tmp_path, dates, **options).schema == {"id": pl.Int64, "day": pl.Date}
        assert _failure(tmp_path, dates + "4,n/a\n", **options).startswith(
            "Column 'day' (column 2) of the csv file"
        )

    def test_infer_schema_length_holds_a_time_of_day_its_first_rows_give(
        self, tmp_path: Path
    ) -> None:
        """Ensure a later value that is no time stops the load with the column and no value."""
        times = "id,at\n1,10:30:00\n2,11:45:00\n3,12:00:00\n"
        options: dict[str, Any] = {"try_parse_dates": True, "infer_schema_length": 2}

        assert _load(tmp_path, times, **options).schema == {"id": pl.Int64, "at": pl.Time}
        message = _failure(tmp_path, times + "4,unknown\n", **options)
        assert message.startswith("Column 'at' of the csv file")
        assert "does not read as Time" in message
        assert "unknown" not in message

    def test_the_scan_infers_nothing_when_it_is_read_again(
        self, tmp_path: Path, mocker: MockerFixture
    ) -> None:
        """Ensure the comparison's scan names every type, so no later read infers them."""
        path = _csv(tmp_path, self._FILE)
        scan = mocker.spy(pl, "scan_csv")

        LoaderFactory.load(SourceConfig(path=path))

        final = scan.call_args_list[-1].kwargs
        assert final["infer_schema"] is False
        assert final["schema_overrides"] == {
            "id": pl.Int64,
            "code": pl.String,
            "amount": pl.Float64,
        }


class TestCsvEncoding:
    """How a CSV file that is not UTF-8 is read, or refused."""

    _LATIN = "id,gr\u00f6\u00dfe,ort\n1,007,K\u00f6ln\n"

    @pytest.mark.parametrize("encoding", ["windows-1252", "latin-1", "utf-16"])
    def test_an_encoding_reads_a_file_written_in_it(self, tmp_path: Path, encoding: str) -> None:
        """Ensure a legacy export is read in its own encoding, by the same type rule."""
        frame = _load(tmp_path, self._LATIN.encode(encoding), encoding=encoding)

        assert frame.columns == ["id", "gr\u00f6\u00dfe", "ort"]
        assert frame.rows() == [(1, "007", "K\u00f6ln")]

    def test_a_python_name_for_utf8_is_read_lazily(
        self, tmp_path: Path, mocker: MockerFixture
    ) -> None:
        """Ensure `UTF-8` is taken for Polars' `utf8`, with the file left where it is."""
        path = _csv(tmp_path, "id,name\n1,x\n")
        scan = mocker.spy(pl, "scan_csv")

        LoaderFactory.load(SourceConfig(path=path, options={"encoding": "UTF-8"}))

        assert all(call.args == (path,) for call in scan.call_args_list)
        assert all("encoding" not in call.kwargs for call in scan.call_args_list)

    def test_utf8_lossy_is_refused(self) -> None:
        """Ensure no side reads two different bytes as one replacement character.

        `Größe` and `Grüäe` in Windows-1252 both read as `Gr??e` under it, on
        both sides, and the pair would pass.
        """
        with pytest.raises(ValidationError, match="encoding: utf8-lossy is refused") as caught:
            SourceConfig(path="names.csv", options={"encoding": "utf8-lossy"})

        assert "such as windows-1252, or to latin-1" in str(caught.value)

    def test_latin_1_tells_apart_what_utf8_lossy_would_not(self, tmp_path: Path) -> None:
        """Ensure the encoding the refusal names reports two different bytes as a difference."""
        left = _csv(tmp_path, b"id,name\n1,Gr\xf6\xdfe\n", "legacy.csv")
        right = _csv(tmp_path, b"id,name\n1,Gr\xfc\xe4e\n", "modern.csv")
        options = {"encoding": "latin-1"}

        summary = DiffEngine.run_from_configs(
            DiffConfig(primary_keys=["id"]),
            SourceConfig(path=left, options=options),
            SourceConfig(path=right, options=options),
        ).summary

        assert summary.column_mismatches == {"name": 1}

    def test_a_configuration_built_around_the_refusal_names_no_such_encoding(
        self, tmp_path: Path
    ) -> None:
        """Ensure the loader itself reads nothing as `utf8-lossy`, whatever built the side."""
        path = _csv(tmp_path, "id\n1\n")
        side = SourceConfig.model_construct(
            path=path, format="csv", options={"encoding": "utf8-lossy"}
        )

        with pytest.raises(ConfigError, match="names 'utf8-lossy', which is no text encoding"):
            LoaderFactory.load(side)

    @pytest.mark.parametrize(
        "text",
        [
            pytest.param("id,name\n1,caf\u00e9\n", id="in-a-row"),
            pytest.param("id,gr\u00f6\u00dfe\n1,5\n", id="in-the-header"),
        ],
    )
    def test_a_file_that_is_not_utf8_names_the_encoding_option(
        self, tmp_path: Path, text: str
    ) -> None:
        """Ensure a Windows-1252 export fails with the setting that reads it."""
        message = _failure(tmp_path, text.encode("latin-1"))

        assert message == (
            f"The file `{tmp_path / 'data.csv'}` was read as csv, and it is not UTF-8 text, "
            "which a CSV file is read as. For a CSV file in another encoding, set encoding in the file's "
            "options to the one it was written in, such as encoding: windows-1252 for an "
            "export from Excel on Windows, or convert the file to UTF-8, as iconv -f "
            "WINDOWS-1252 -t UTF-8 does."
        )

    @pytest.mark.parametrize("encoding", ["klingon", "base64"])
    def test_a_name_that_is_no_text_encoding_is_refused(
        self, tmp_path: Path, encoding: str
    ) -> None:
        """Ensure an unknown name, or a codec that writes no text, fails by name."""
        path = _csv(tmp_path, "id\n1\n")

        with pytest.raises(ConfigError) as caught:
            LoaderFactory.load(SourceConfig(path=path, options={"encoding": encoding}))

        assert str(caught.value) == (
            f"The csv reader option 'encoding' names '{encoding}', which is no text encoding "
            "Python knows. Name one such as utf8, windows-1252, or latin-1."
        )

    def test_a_file_that_does_not_decode_says_where(self, tmp_path: Path) -> None:
        """Ensure the wrong encoding fails with the offset, and not with the byte."""
        message = _failure(tmp_path, "id,name\n1,caf\u00e9\n".encode("latin-1"), encoding="ascii")

        assert message == (
            f"The csv file '{tmp_path / 'data.csv'}' does not decode as ascii: the byte at "
            "offset 13 is no text in that encoding. Set encoding, in the file's options, to "
            "the encoding the file was written in."
        )

    def test_a_file_elsewhere_is_not_decoded(self) -> None:
        """Ensure a file behind a URL is refused before anything fetches it."""
        side = SourceConfig(path="s3://lake/orders.csv?sig=secret", options={"encoding": "cp1252"})

        with pytest.raises(ConfigError) as caught:
            LoaderFactory.load(side)

        assert str(caught.value) == (
            "The csv file 's3://lake/orders.csv' sets encoding to cp1252, and a file in another "
            "encoding than UTF-8 is read whole from this machine. Copy the file here, or "
            "convert it to UTF-8 where it is."
        )

    def test_a_missing_file_is_named_under_an_encoding_too(self, tmp_path: Path) -> None:
        """Ensure the eager read fails as any missing file does."""
        side = SourceConfig(path=str(tmp_path / "gone.csv"), options={"encoding": "cp1252"})

        with pytest.raises(ConnectorError, match="does not exist"):
            LoaderFactory.load(side)


class TestReaderOptions:
    """Which reader options a file side takes."""

    @pytest.mark.parametrize(
        ("option", "hint"),
        [
            pytest.param("delimiter", " Its name for that is 'separator'.", id="another-reader"),
            pytest.param("seperator", " Its name for that is 'separator'.", id="misspelled"),
            pytest.param("zzz", "", id="unknown"),
            pytest.param(
                "columns",
                " It is an option of another format alone: avro, excel.",
                id="another-formats-option",
            ),
        ],
    )
    def test_an_option_the_reader_does_not_take_is_refused_by_name(
        self, option: str, hint: str
    ) -> None:
        """Ensure `delimiter` is answered with `separator`, and not with a TypeError."""
        side = SourceConfig(path="legacy.csv", options={option: ";"})

        with pytest.raises(ConfigError) as caught:
            LoaderFactory.load(side)

        first = min(inspect.signature(pl.scan_csv).parameters)
        assert str(caught.value).startswith(
            f"The csv reader takes no option '{option}'.{hint} Its options are '{first}', "
        )
        assert "'separator'" in str(caught.value)
        assert "'ignore_errors'" not in str(caught.value)
        assert caught.value.locations == ()

    def test_a_hint_names_only_an_option_the_format_has(self) -> None:
        """Ensure `delimiter` on a Parquet file gets no hint for an option Parquet lacks."""
        side = SourceConfig(path="legacy.parquet", options={"delimiter": ";"})

        with pytest.raises(ConfigError, match=r"takes no option 'delimiter'\. Its options are"):
            LoaderFactory.load(side)

    @pytest.mark.parametrize("kind", sorted(get_args(SourceType)))
    def test_the_options_of_each_format_are_its_readers_keywords(self, kind: str) -> None:
        """Ensure no list of options is written out: each comes from the installed Polars."""
        loader = LoaderFactory.get_loader(kind)
        keywords = list(inspect.signature(loader.reader()).parameters)

        assert loader.option_names() == {name for name in keywords[1:] if not name.startswith("_")}
        assert keywords[0] == "source"

    def test_the_loader_reads_with_the_reader_it_names(self) -> None:
        """Ensure each format's reader is the Polars function its loader calls."""
        readers = {kind: LoaderFactory.get_loader(kind).reader() for kind in get_args(SourceType)}

        assert readers == {
            "csv": pl.scan_csv,
            "parquet": pl.scan_parquet,
            "json": pl.read_json,
            "ndjson": pl.scan_ndjson,
            "arrow": pl.scan_ipc,
            "avro": pl.read_avro,
            "excel": pl.read_excel,
        }

    def test_the_configuration_loader_refuses_the_option_where_it_is_written(
        self, tmp_path: Path
    ) -> None:
        """Ensure `validate` and `run` both stop on the option, at its place in the file."""
        path = tmp_path / "veridelta.yaml"
        path.write_text(
            "primary_keys: [id]\nsource: {path: a.csv}\n"
            "target:\n  path: b.csv\n  options:\n    delimiter: ';'\n"
        )

        with pytest.raises(ConfigError, match="Its name for that is 'separator'") as caught:
            load_config(path)

        [location] = caught.value.locations
        assert location.path == ("target", "options", "delimiter")

    @pytest.mark.parametrize("kind", ["csv", "ndjson", "excel"])
    def test_ignore_errors_is_refused(self, kind: SourceType) -> None:
        """Ensure no side reads what does not parse as empty, where it would match."""
        with pytest.raises(ValidationError, match="The reader option ignore_errors is refused"):
            SourceConfig(path="legacy.data", format=kind, options={"ignore_errors": True})

    def test_ignore_errors_written_as_off_is_taken(self) -> None:
        """Ensure the default, written out, is no refusal."""
        side = SourceConfig(path="legacy.csv", options={"ignore_errors": False})

        assert side.options == {"ignore_errors": False}

    def test_the_configuration_loader_says_why_ignore_errors_is_refused(
        self, tmp_path: Path
    ) -> None:
        """Ensure the file's own error holds the reason, at the block that set it."""
        path = tmp_path / "veridelta.yaml"
        path.write_text(
            "primary_keys: [id]\nsource: {path: a.csv, options: {ignore_errors: true}}\n"
            "target: {path: b.csv}\n"
        )

        with pytest.raises(ConfigError) as caught:
            load_config(path)

        assert (
            "[source]: Value error, The reader option ignore_errors is refused. It reads "
            in str(caught.value)
        )
        assert "two empty values match, so a difference between them would pass" in str(
            caught.value
        )

    def test_an_excel_sheet_is_never_typed_from_its_first_rows(self) -> None:
        """Ensure `infer_schema_length` is refused where a cell past it would read as empty."""
        with pytest.raises(ValidationError, match="infer_schema_length is refused for an Excel"):
            SourceConfig(path="legacy.xlsx", options={"infer_schema_length": 100})

        assert SourceConfig(path="legacy.xlsx", options={"infer_schema_length": None}).options

    @pytest.mark.parametrize(
        ("options", "reason"),
        [
            pytest.param({"separator": 5}, r".*'int' object .* 'str'", id="type"),
            pytest.param(
                {"separator": ";;"},
                'separator=";;" should be a single byte character, but is 2 bytes long',
                id="value",
            ),
        ],
    )
    def test_a_value_the_reader_refuses_names_the_options_set(
        self, tmp_path: Path, options: dict[str, Any], reason: str
    ) -> None:
        """Ensure a wrong value is no bug report: the message names the reader and the options.

        The reason is the reader's own, and each Polars words a wrong type its own way.
        """
        message = _failure(tmp_path, "id\n1\n", **options)

        opening = f"The csv reader refused the options of '{tmp_path / 'data.csv'}': "
        ending = ". The file sets 'separator'. Correct the option's value in the file's options."
        assert message.startswith(opening)
        assert message.endswith(ending)
        assert re.fullmatch(reason, message.removeprefix(opening).removesuffix(ending))

    def test_an_error_of_another_kind_with_no_option_set_is_not_blamed_on_options(
        self, mocker: MockerFixture
    ) -> None:
        """Ensure a `ValueError` on a side with no options reaches the caller as it is."""
        mocker.patch.object(
            LoaderFactory.get_loader("parquet"), "load", side_effect=ValueError("not an option")
        )

        with pytest.raises(ValueError, match="not an option"):
            LoaderFactory.load(SourceConfig(path="legacy.parquet"))


def _workbook(folder: Path, rows: list[list[object]], name: str = "sheet.xlsx") -> str:
    """Write rows to the first sheet of a workbook, with None for an empty cell, and return its path."""
    xlsxwriter = pytest.importorskip("xlsxwriter")
    path = folder / name
    workbook = xlsxwriter.Workbook(str(path))
    sheet = workbook.add_worksheet()
    for row, cells in enumerate(rows):
        for place, cell in enumerate(cells):
            if cell is not None:
                sheet.write(row, place, cell)
    workbook.close()
    return str(path)


def _numbers_and(cell: object, rows: int = 5) -> list[list[object]]:
    """Build a sheet of `id` and `v`, both numbers, with one other cell in `v` on the third row."""
    return [["id", "v"], *([row, cell if row == 3 else row * 10] for row in range(1, rows + 1))]


class TestExcelCells:
    """How a text cell under numbers is read from a workbook."""

    @pytest.fixture(autouse=True)
    def _excel_extra(self) -> None:
        """Skip each test where the `excel` extra is not installed."""
        pytest.importorskip("fastexcel")

    @pytest.mark.parametrize("cell", ["N/A", "NA", "n/a", "null", "NULL", "#N/A", "None", "nan"])
    def test_a_cell_the_reader_takes_for_no_value_keeps_its_text(
        self, tmp_path: Path, cell: str
    ) -> None:
        """Ensure `N/A` under numbers is read as text, as `ABC` is, and not as an empty cell."""
        frame = _load_file(_workbook(tmp_path, _numbers_and(cell)))

        assert frame["v"].to_list() == ["10", "20", cell, "40", "50"]
        assert frame["id"].to_list() == [1, 2, 3, 4, 5]

    @pytest.mark.parametrize(("source", "target"), [("N/A", "NA"), ("N/A", "ZZZ"), ("ZZZ", "N/A")])
    def test_two_such_cells_that_differ_are_reported(
        self, tmp_path: Path, source: str, target: str
    ) -> None:
        """Ensure `N/A` against `NA` on row 150 of 200 is a changed row, from either side."""
        summary = DiffEngine.run_from_configs(
            DiffConfig(primary_keys=["id"]),
            SourceConfig(path=_workbook(tmp_path, _numbers_and(source, 200), "legacy.xlsx")),
            SourceConfig(path=_workbook(tmp_path, _numbers_and(target, 200), "modern.xlsx")),
        ).summary

        assert summary.column_mismatches == {"v": 1}

    @pytest.mark.parametrize(
        "options",
        [
            pytest.param({"schema_overrides": {"v": "Float64"}}, id="schema-overrides"),
            pytest.param({"read_options": {"dtypes": {"v": "float"}}}, id="dtypes-by-name"),
            pytest.param({"read_options": {"dtypes": "float"}}, id="one-dtype-for-every-column"),
        ],
    )
    def test_a_cell_its_given_type_cannot_hold_stops_the_read(
        self, tmp_path: Path, options: dict[str, Any]
    ) -> None:
        """Ensure a type from the reader options never reads a text cell as empty.

        Two sheets that hold `ABC` and `ZZZ` there would both read as empty
        under `schema_overrides: {v: Float64}`, and pass.
        """
        path = _workbook(tmp_path, _numbers_and(_CANARY))

        with pytest.raises(ConnectorError) as caught:
            LoaderFactory.load(SourceConfig(path=path, options=options))

        assert str(caught.value).startswith(
            f"Column 'v' of the excel file '{path}' holds a cell that does not read as the "
            "type the reader options give it"
        )
        assert _CANARY not in str(caught.value)

    def test_the_error_names_each_column_that_holds_such_a_cell(self, tmp_path: Path) -> None:
        """Ensure two columns are named together, in the sheet's order."""
        path = _workbook(tmp_path, [["id", "a", "b"], [1, "x", "y"], [2, 5, 6]])
        options = {"schema_overrides": {"a": "Float64", "b": "Float64"}}

        with pytest.raises(
            ConnectorError, match=r"^Columns 'a' and 'b' of the excel file .* hold a"
        ):
            LoaderFactory.load(SourceConfig(path=path, options=options))

    def test_a_type_every_cell_fits_is_taken(self, tmp_path: Path) -> None:
        """Ensure an empty cell under a given type is still an empty cell, and no error."""
        path = _workbook(tmp_path, [["id", "v"], [1, 10], [2, None], [3, 30]])

        frame = _load_file(path, schema_overrides={"v": "Float64"})

        assert frame["v"].to_list() == [10.0, None, 30.0]

    def test_a_whole_number_past_64_bits_names_the_column_and_no_value(
        self, tmp_path: Path
    ) -> None:
        """Ensure a sheet's whole numbers that no 64-bit integer holds fail without the number.

        A sheet stores each number as a float, and Polars' own message for
        the conversion quotes the numbers.
        """
        path = _workbook(tmp_path, [["id", "v"], [1, 5], [2, 1e19]])

        with pytest.raises(ConnectorError) as caught:
            LoaderFactory.load(SourceConfig(path=path))

        assert str(caught.value) == (
            f"Column 'v' of the excel file '{path}' holds a whole number past the range of a "
            "64-bit integer, which the reader cannot hold as one. Give the column a type in "
            "the file's options, as schema_overrides does with Float64, which rounds such a "
            "number, or with String."
        )
        assert _load_file(path, schema_overrides={"v": "Float64"})["v"].to_list() == [5.0, 1e19]

    def test_text_given_as_the_type_reads_each_cell_as_text(self, tmp_path: Path) -> None:
        """Ensure a column the options type as text is left as the reader reads it."""
        frame = _load_file(
            _workbook(tmp_path, _numbers_and("N/A")), schema_overrides={"v": "String"}
        )

        assert frame["v"].to_list() == ["10", "20", "N/A", "40", "50"]

    def test_a_sheet_with_a_value_in_every_cell_is_read_once(
        self, tmp_path: Path, mocker: MockerFixture
    ) -> None:
        """Ensure only a sheet with an empty cell in a typed column pays for a second read."""
        full = _workbook(tmp_path, _numbers_and(30), "full.xlsx")
        holed = _workbook(tmp_path, _numbers_and(None), "holed.xlsx")
        read = mocker.spy(pl, "read_excel")

        _load_file(full)
        once = read.call_count
        _load_file(holed)

        assert (once, read.call_count - once) == (1, 2)

    def test_empty_rows_are_dropped_after_the_text_is_given_back(self, tmp_path: Path) -> None:
        """Ensure a row that holds `N/A` alone is kept, and a row with no cell is dropped.

        Read with types, both rows are empty. The option that keeps empty
        rows still keeps both.
        """
        path = _workbook(tmp_path, [["id", "v"], [1, 10], [None, None], [None, "N/A"], [4, 40]])

        assert _load_file(path).rows() == [(1, "10"), (None, "N/A"), (4, "40")]
        assert _load_file(path, drop_empty_rows=False).height == 4

    def test_a_file_that_is_no_workbook_is_a_failed_read(self, tmp_path: Path) -> None:
        """Ensure the Excel reader's own error class does not reach the user as a bug."""
        message = _failure(tmp_path, "not a workbook", "broken.xlsx")

        assert message.startswith(
            f"Reading the excel file '{tmp_path / 'broken.xlsx'}' failed: calamine error"
        )
        assert "\n" not in message


class TestJsonTypes:
    """A JSON file under `schema` or `schema_overrides` holds every value, or the load stops."""

    @staticmethod
    def _records(value: str) -> str:
        """Write a JSON array of two records, whose field `v` holds a value and then none."""
        return f'[{{"id": 1, "v": {value}}}, {{"id": 2, "v": null}}]'

    @pytest.mark.parametrize(
        ("value", "dtype"),
        [
            pytest.param('"2026-01-05"', "Datetime", id="a-date-under-a-timestamp"),
            pytest.param(f'"{_CANARY}"', "Datetime", id="text-under-a-timestamp"),
            pytest.param("1.5", "Int64", id="a-fraction-under-an-integer"),
            pytest.param("true", "Int64", id="a-boolean-under-an-integer"),
            pytest.param("true", "Float64", id="a-boolean-under-a-float"),
            pytest.param("99999999999999999999", "Int64", id="a-number-past-the-integer"),
            pytest.param("9007199254740993", "Float64", id="an-integer-no-float-holds"),
        ],
    )
    def test_a_value_its_named_type_reads_as_another_stops_the_load(
        self, tmp_path: Path, value: str, dtype: str
    ) -> None:
        """Ensure no value is read as empty, or as another number, under a type the options name.

        Polars reads each of these with no error: the strings and the long
        integer as empty, `1.5` as `1`, `true` as `1`, and the last integer
        as the float beside it. Two sides read that way would match.
        """
        message = _failure(
            tmp_path, self._records(value), "events.json", schema_overrides={"v": dtype}
        )

        assert message.startswith(
            f"The field 'v' of the json file '{tmp_path / 'events.json'}' holds a value that "
            f"does not read as {dtype}"
        )
        assert message.endswith(
            "the type its reader options give it: the type reads the value as empty, or as "
            "another value. In the file's options, give the field a type that every record "
            "fits, such as String, or remove the type, so that every record decides it."
        )
        assert _CANARY not in message

    def test_a_schema_is_held_to_its_values_too(self, tmp_path: Path) -> None:
        """Ensure a type under `schema` stops the load as one under `schema_overrides` does."""
        message = _failure(
            tmp_path, self._records("1.5"), "events.json", schema={"id": "Int64", "v": "Int64"}
        )

        assert message.startswith(f"The field 'v' of the json file '{tmp_path / 'events.json'}'")

    @pytest.mark.parametrize(
        ("value", "dtype", "read"),
        [
            pytest.param(
                '"2026-01-05T10:30:00"', "Datetime", datetime(2026, 1, 5, 10, 30), id="timestamp"
            ),
            pytest.param("7", "Float64", 7.0, id="an-integer-a-float-holds"),
            pytest.param("2.0", "Int64", 2, id="a-whole-float-under-an-integer"),
            pytest.param("7", "Int64", 7, id="the-type-the-records-give"),
            pytest.param("1.50", "String", "1.5", id="a-number-as-text"),
        ],
    )
    def test_a_value_its_named_type_holds_is_read_as_that_type(
        self, tmp_path: Path, value: str, dtype: str, read: object
    ) -> None:
        """Ensure a type every value fits is the type the field is read as, with its nulls."""
        frame = _load(tmp_path, self._records(value), "events.json", schema_overrides={"v": dtype})

        assert frame["v"].to_list() == [read, None]

    @pytest.mark.parametrize("zone", [None, "UTC"])
    @pytest.mark.parametrize(("hour", "lost"), [(10, True), (8, False)])
    def test_an_offset_the_reader_dropped_is_a_lost_value(
        self, zone: str | None, hour: int, lost: bool
    ) -> None:
        """Ensure a timestamp read without the UTC offset its text names counts as lost.

        Polars before 2.0 reads `10:00:00+02:00` as 10:00 under a timestamp
        type with no zone, so two instants matched. The reading is built
        here, so the test holds on every Polars.
        """
        held = pl.Series("t", ["2026-01-01T10:00:00+02:00", "2026-01-01T07:00:00", None])
        read = pl.Series(
            "t", [datetime(2026, 1, 1, hour), datetime(2026, 1, 1, 7), None]
        ).dt.replace_time_zone(zone)

        assert _reading._loses(read, held) is lost

    @pytest.mark.parametrize(
        "written",
        [
            pytest.param("2026-01-01T10:00:00+02:00", id="an-offset"),
            pytest.param("2026-01-01T08:00:00Z", id="a-z"),
            pytest.param("2026-01-01T08:00:00", id="no-offset"),
        ],
    )
    def test_text_with_an_offset_is_read_as_its_instant_or_stops_the_load(
        self, tmp_path: Path, written: str
    ) -> None:
        """Ensure no Polars reads `10:00+02:00` as 10:00: it is 08:00, or the load stops."""
        path = _csv(tmp_path, f'[{{"id": 1, "t": "{written}"}}]', "events.json")
        config = SourceConfig(path=path, options={"schema_overrides": {"t": "Datetime"}})

        read: object
        try:
            read = LoaderFactory.load(config).collect()["t"].to_list()
        except ConnectorError as stopped:
            read = str(stopped).split(" holds a value ")[1].split(",")[0]

        assert read in ([datetime(2026, 1, 1, 8)], "that does not read as Datetime(time_unit='us'")

    def test_text_that_is_no_rfc_3339_is_left_to_the_reader(self) -> None:
        """Ensure a string the second reading cannot parse does not stop a load by itself."""
        read = pl.Series("t", [datetime(2026, 1, 1, 8), None])
        held = pl.Series("t", ["01/01/2026 10:00 +0200", None])

        assert _reading._loses(read, held) is False

    def test_a_value_its_named_type_cannot_parse_is_left_out(self, tmp_path: Path) -> None:
        """Ensure text under `Int64` in a JSON array stops the load with no value in the error."""
        message = _failure(
            tmp_path,
            f'[{{"id": 1, "v": 5}}, {{"id": 2, "v": "{_CANARY}"}}]',
            "events.json",
            schema_overrides={"v": "Int64"},
        )

        assert message == (
            f"A record of the json file '{tmp_path / 'events.json'}' holds a value that does "
            "not read as the type its reader options give the field, through schema or "
            "schema_overrides. In the file's options, give the field a type that every record "
            "fits, such as String, or remove the type, so that every record decides it."
        )


_TWO_KINDS = (
    "holds a value of another kind than the same field holds in other records, such as a "
    "boolean, a list, or an object where they hold a number or text. A field is read as one "
    "type. Write the field as one kind of value in the file"
)
_NAME_THE_TYPE = (
    ", or name the field's type in the file's options, as schema_overrides does with String."
)


class TestFieldsOfTwoKinds:
    """A JSON field that holds two kinds of value, which Polars reads as one type."""

    @pytest.mark.parametrize(
        "values",
        [
            pytest.param(("1", "true"), id="a-boolean-among-integers"),
            pytest.param(("1.5", "true"), id="a-boolean-among-floats"),
            pytest.param(("1", f'{{"a": "{_CANARY}"}}'), id="an-object-among-integers"),
            pytest.param((f'{{"a": "{_CANARY}"}}', "1.5"), id="a-float-among-objects"),
        ],
    )
    def test_a_json_lines_field_of_two_kinds_stops_the_run_by_name(
        self, tmp_path: Path, values: tuple[str, str]
    ) -> None:
        """Ensure a run names the file, and never the value, where a scan fails mid-comparison.

        The scan parses a record only as the comparison collects it, so the
        failure once reached the user as an unexpected error with the value.
        """
        lines = "".join(f'{{"id": {row}, "v": {value}}}\n' for row, value in enumerate(values))
        path = _csv(tmp_path, lines, "events.ndjson")
        pl.DataFrame({"id": [0, 1], "v": [1, 2]}).write_parquet(tmp_path / "typed.parquet")

        with pytest.raises(ConnectorError) as caught:
            DiffEngine.run_from_configs(
                DiffConfig(primary_keys=["id"], schema_mode="intersection"),
                SourceConfig(path=str(tmp_path / "typed.parquet")),
                SourceConfig(path=path),
            )

        assert (
            str(caught.value)
            == f"A record of the ndjson file '{path}' {_TWO_KINDS}{_NAME_THE_TYPE}"
        )
        assert caught.value.__cause__ is None

    @pytest.mark.parametrize(
        ("one", "other"),
        [
            pytest.param('{"a": 5, "b": "x"}', '{"a": true, "b": "y"}', id="a-field-of-an-object"),
            pytest.param('[{"a": 5}]', '[{"a": true}]', id="a-list-of-objects"),
            pytest.param('{"a": [{"b": [1]}]}', '{"a": [{"b": [true]}]}', id="four-deep"),
            pytest.param(
                '{"a": 5}', f'{{"a": {{"b": "{_CANARY}"}}}}', id="an-object-among-numbers-inside"
            ),
        ],
    )
    def test_a_json_lines_field_of_two_kinds_inside_an_object_stops_the_run_by_name(
        self, tmp_path: Path, one: str, other: str
    ) -> None:
        """Ensure a value of another kind inside an object or a list stops the run as one outside.

        Polars 2 parses what a list or an object holds only as the
        comparison reads it. The read that words the failure counted the
        values and found nothing, so the run ended in an unexpected error.
        """
        for first, second in ((one, other), (other, one)):
            lines = f'{{"id": 1, "v": {first}}}\n{{"id": 2, "v": {second}}}\n'
            path = _csv(tmp_path, lines, "events.ndjson")

            with pytest.raises(ConnectorError) as caught:
                DiffEngine.run_from_configs(
                    DiffConfig(primary_keys=["id"]),
                    SourceConfig(path=path),
                    SourceConfig(path=path),
                )

            assert (
                str(caught.value)
                == f"A record of the ndjson file '{path}' {_TWO_KINDS}{_NAME_THE_TYPE}"
            )

    def test_naming_the_type_reads_the_field(self, tmp_path: Path) -> None:
        """Ensure the advice works: under `String`, a number and a boolean are both text."""
        frame = _load(
            tmp_path,
            '{"id": 1, "v": 1}\n{"id": 2, "v": true}\n',
            "events.ndjson",
            schema_overrides={"v": "String"},
        )

        assert frame["v"].to_list() == ["1", "true"]

    def test_a_json_field_of_two_kinds_is_left_out_of_the_error(self, tmp_path: Path) -> None:
        """Ensure a JSON array that holds a list under text fails with no value in the error."""
        message = _failure(
            tmp_path, f'[{{"id": 1, "v": "x"}}, {{"id": 2, "v": ["{_CANARY}"]}}]', "events.json"
        )

        assert message == f"A record of the json file '{tmp_path / 'events.json'}' {_TWO_KINDS}."

    @pytest.mark.parametrize("boolean_first", [True, False], ids=["boolean-first", "number-first"])
    @pytest.mark.parametrize(
        "number",
        [
            pytest.param("1", id="an-integer"),
            pytest.param("1.0", id="a-float"),
            pytest.param("0", id="zero"),
            pytest.param("18446744073709551616", id="an-integer-past-64-bits"),
        ],
    )
    def test_a_json_field_of_a_boolean_and_a_number_stops_the_load(
        self, tmp_path: Path, number: str, boolean_first: bool
    ) -> None:
        """Ensure a JSON array is held as JSON Lines is, where Polars reads `true` as `1`.

        Polars types the field as the number and gives no error, so a file
        that holds `true` matched one that holds `1`.
        """
        values = ("true", number) if boolean_first else (number, "false")
        records = ", ".join(f'{{"id": {row}, "v": {value}}}' for row, value in enumerate(values))

        message = _failure(tmp_path, f"[{records}]", "events.json")

        assert message == (
            f"The field 'v' of the json file '{tmp_path / 'events.json'}' holds a boolean in "
            "one record where another holds a number. The reader would read true as 1 and "
            "false as 0, and the file would match one that holds those numbers. Write the "
            "field as one kind of value in the file, or give the field the type String in "
            "the file's options, as schema_overrides does, so that both compare as text."
        )

    @pytest.mark.parametrize(
        ("one", "other"),
        [
            pytest.param('{"a": 5, "b": "x"}', '{"a": true, "b": "y"}', id="a-field-of-an-object"),
            pytest.param("[5, true]", "[1]", id="one-list"),
            pytest.param("[5.5]", "[false]", id="two-lists"),
            pytest.param('[{"a": 5}]', '[{"a": true}]', id="a-list-of-objects"),
            pytest.param('{"a": [{"b": [1]}]}', '{"a": [{"b": [true]}]}', id="four-deep"),
        ],
    )
    def test_a_boolean_and_a_number_inside_a_json_field_stop_the_load(
        self, tmp_path: Path, one: str, other: str
    ) -> None:
        """Ensure a list or an object is held at every depth, in either order of the records."""
        for first, second in ((one, other), (other, one)):
            message = _failure(
                tmp_path, f'[{{"id": 1, "v": {first}}}, {{"id": 2, "v": {second}}}]', "events.json"
            )

            assert message == (
                f"A list or an object in the field 'v' of the json file "
                f"'{tmp_path / 'events.json'}' holds a boolean where another record holds a "
                "number. The reader would read true as 1 and false as 0, and the file would "
                "match one that holds those numbers. Write the field as one kind of value in "
                "the file."
            )

    @pytest.mark.parametrize("dtype", ["Int64", "Float64"])
    def test_a_type_the_options_name_does_not_read_a_boolean_as_a_number(
        self, tmp_path: Path, dtype: str
    ) -> None:
        """Ensure a number type from the options stops on a boolean among numbers too.

        The records alone type such a field as a number, so the check of a
        named type against the records' own found nothing lost.
        """
        message = _failure(
            tmp_path,
            '[{"id": 1, "v": 5}, {"id": 2, "v": true}]',
            "events.json",
            schema_overrides={"v": dtype},
        )

        assert message.startswith(
            f"The field 'v' of the json file '{tmp_path / 'events.json'}' holds a boolean"
        )

    def test_two_json_files_that_hold_true_and_1_do_not_match(self, tmp_path: Path) -> None:
        """Ensure a run stops, with an error that says it names data, where it once passed."""
        held = _csv(tmp_path, '[{"id": 1, "v": 5}, {"id": 2, "v": true}]', "held.json")
        other = _csv(tmp_path, '[{"id": 1, "v": 5}, {"id": 2, "v": 1}]', "other.json")

        with pytest.raises(ConnectorError) as caught:
            DiffEngine.run_from_configs(
                DiffConfig(primary_keys=["id"]), SourceConfig(path=held), SourceConfig(path=other)
            )

        assert str(caught.value).startswith(f"The field 'v' of the json file '{held}'")
        assert caught.value.quotes_data is True
        assert "true as 1" in str(caught.value)

    def test_a_json_field_named_as_text_holds_both_kinds(self, tmp_path: Path) -> None:
        """Ensure the advice works: under `String`, a number and a boolean are both text."""
        frame = _load(
            tmp_path,
            '[{"id": "a", "v": 1}, {"id": "b", "v": true}]',
            "events.json",
            schema_overrides={"v": "String"},
        )

        assert frame["v"].to_list() == ["1", "true"]

    def test_json_fields_of_one_kind_each_load(self, tmp_path: Path) -> None:
        """Ensure numbers that are 0 and 1, booleans, and the text `true` stop nothing.

        Each field holds one kind of value in every record, alone or inside
        a list or an object, beside fields that hold no number at all.
        """
        records = [
            {
                "id": row,
                "bit": row % 2,
                "flag": row == 1,
                "word": "true",
                "empty": None,
                "names": ["true", "false"],
                "bits": [0, 1.0, None],
                "inside": {"n": 1, "ok": True, "tags": ["x"], "more": {"word": "false"}},
                "words": {"word": "true"},
                "rows": [{"n": 0, "ok": False}],
            }
            for row in range(3)
        ]

        frame = _load(tmp_path, json.dumps(records), "events.json")

        assert frame["bit"].to_list() == [0, 1, 0]
        assert frame["flag"].to_list() == [False, True, False]
        assert frame["inside"].to_list()[0] == {
            "n": 1,
            "ok": True,
            "tags": ["x"],
            "more": {"word": "false"},
        }

    def test_a_run_that_fails_for_another_reason_keeps_its_error(
        self, tmp_path: Path, mocker: MockerFixture
    ) -> None:
        """Ensure a failure that no file explains is raised as it was, after each file reads through."""
        path = _csv(tmp_path, '{"id": 1, "v": 1}\n', "events.ndjson")
        pl.DataFrame({"id": [1], "v": [1]}).write_parquet(tmp_path / "typed.parquet")
        failure = pl.exceptions.ComputeError("the disk went away")
        mocker.patch.object(DiffEngine, "_check_uniqueness", side_effect=failure)

        with pytest.raises(pl.exceptions.ComputeError) as caught:
            DiffEngine.run_from_configs(
                DiffConfig(primary_keys=["id"]),
                SourceConfig(path=path),
                SourceConfig(path=str(tmp_path / "typed.parquet")),
            )

        assert caught.value is failure


class TestReadFailures:
    """What a file that cannot be read fails with."""

    def test_a_line_with_more_fields_than_the_header_names_the_separator(
        self, tmp_path: Path
    ) -> None:
        """Ensure a ragged row names its usual causes, and what `truncate_ragged_lines` costs."""
        message = _failure(tmp_path, f"id,name\n1,Smith,{_CANARY}\n")

        assert message == (
            f"A line of the csv file '{tmp_path / 'data.csv'}' holds more fields than its "
            "header names. The usual cause is a field that holds the separator with no quotes "
            "around it, or a file that separates its fields with another character than the "
            "header's. Quote such a field in the file, or set separator, in the file's options, "
            "to the character that separates every line's fields. Setting "
            "truncate_ragged_lines: true reads such a line without its extra fields, which are "
            "then compared with nothing."
        )

    def test_a_ragged_line_past_the_first_rows_fails_as_the_file_loads(
        self, tmp_path: Path
    ) -> None:
        """Ensure every column is read as the types are decided, text columns included."""
        rows = "".join(f"{row},x\n" for row in range(HEAD_ROWS + 20))

        message = _failure(tmp_path, "id,name\n" + rows + "900,y,z\n")

        assert message.startswith("A line of the csv file")

    def test_an_empty_file_says_so(self, tmp_path: Path) -> None:
        """Ensure a file of no bytes fails by what it lacks."""
        message = _failure(tmp_path, "")

        assert message == (
            f"The csv file '{tmp_path / 'data.csv'}' is empty: it holds no header and no rows."
        )

    def test_an_empty_json_lines_file_says_so(self, tmp_path: Path) -> None:
        """Ensure a JSON Lines file of no bytes fails by what it lacks, in Veridelta's words."""
        message = _failure(tmp_path, "", "events.ndjson")

        assert (
            message
            == f"The ndjson file '{tmp_path / 'events.ndjson'}' is empty: it holds no record."
        )

    @pytest.mark.parametrize("options", [{}, {"infer_schema": False}])
    def test_a_field_with_broken_quotes_names_the_quote_option(
        self, tmp_path: Path, options: dict[str, Any]
    ) -> None:
        """Ensure a quote inside a field is explained, without the field."""
        message = _failure(tmp_path, f'id,name\n1,"a"{_CANARY}\n', **options)

        assert message == (
            f"Column 'name' (column 2) of the csv file '{tmp_path / 'data.csv'}' holds a field "
            "whose quotes break the rules of CSV: a field that opens with a quote character "
            "ends with one, and a quote inside it is written twice. Correct the field in the "
            "file. If the file's quotes are plain characters, set quote_char to null in the "
            "file's options, and if its fields are separated by another character than a "
            "comma, set separator."
        )

    def test_a_failure_polars_words_keeps_its_first_paragraph_alone(
        self, mocker: MockerFixture
    ) -> None:
        """Ensure Polars' advice, which names `ignore_errors`, is never passed on."""
        advice = "a reader stopped\n\nYou might want to try:\n- setting `ignore_errors` to `True`"
        mocker.patch.object(
            LoaderFactory.get_loader("csv"),
            "load",
            side_effect=pl.exceptions.ComputeError(advice),
        )

        with pytest.raises(ConnectorError) as caught:
            LoaderFactory.load(SourceConfig(path="legacy.csv"))

        assert str(caught.value) == "Reading the csv file 'legacy.csv' failed: a reader stopped"
        assert caught.value.quotes_data is True

    def test_a_json_value_its_given_type_cannot_hold_is_left_out(self, tmp_path: Path) -> None:
        """Ensure a JSON Lines `schema` that a record does not fit names the type, and no value."""
        message = _failure(
            tmp_path,
            f'{{"id": 1, "v": 5}}\n{{"id": 2, "v": "{_CANARY}"}}\n',
            "events.ndjson",
            schema={"id": "Int64", "v": "Int64"},
        )

        assert message == (
            f"A record of the ndjson file '{tmp_path / 'events.ndjson'}' holds a string value "
            "that does not read as Int64, the type its reader options give the field. In the "
            "file's options, give the field a type that every record fits, or remove the "
            "type, so that every record decides it."
        )

    def test_a_json_value_its_override_cannot_hold_fails_as_the_file_loads(
        self, tmp_path: Path
    ) -> None:
        """Ensure a JSON Lines `schema_overrides` that a record does not fit stops the load.

        The scan reads no record until the comparison runs, where the failure
        once reached the user as an unexpected error that quoted the value.
        """
        message = _failure(
            tmp_path,
            f'{{"id": 1, "v": "1.50"}}\n{{"id": 2, "v": "{_CANARY}"}}\n',
            "events.ndjson",
            schema_overrides={"v": "Float64"},
        )

        assert message == (
            f"A record of the ndjson file '{tmp_path / 'events.ndjson'}' holds a string value "
            "that does not read as Float64, the type its reader options give the field. In the "
            "file's options, give the field a type that every record fits, or remove the "
            "type, so that every record decides it."
        )

    def test_a_json_lines_override_that_every_record_fits_reads_the_field_as_it(
        self, tmp_path: Path
    ) -> None:
        """Ensure a type under `schema_overrides` that fits is the type the field is read as."""
        frame = _load(
            tmp_path,
            '{"id": 1, "at": "2026-01-05"}\n{"id": 2, "at": null}\n',
            "events.ndjson",
            schema_overrides={"at": "Date"},
        )

        assert frame.schema == {"id": pl.Int64, "at": pl.Date}

    def test_a_schema_that_names_too_few_columns_passes_on_no_python_advice(
        self, tmp_path: Path
    ) -> None:
        """Ensure Polars' advice to pass a keyword, which no option is, is cut off.

        Each Polars words the failure its own way, so the test holds only
        what Veridelta adds and what it cuts.
        """
        message = _failure(tmp_path, "id,a,b\n1,2,3\n", schema={"id": "Int64", "a": "Int64"})

        assert message.startswith(f"Reading the csv file '{tmp_path / 'data.csv'}' failed: ")
        assert "schema" in message
        assert "`" not in message
        assert "extra_columns" not in message

    def test_a_failure_while_the_rows_are_read_through_is_passed_on(
        self, tmp_path: Path, mocker: MockerFixture
    ) -> None:
        """Ensure a failure other than a value that does not parse keeps Polars' own words."""
        path = _csv(tmp_path, "id\n1\n")
        mocker.patch.object(
            pl.LazyFrame, "collect", side_effect=pl.exceptions.ComputeError("the disk went away")
        )

        with pytest.raises(ConnectorError) as caught:
            LoaderFactory.load(SourceConfig(path=path, options={"infer_schema": False}))

        assert str(caught.value) == f"Reading the csv file '{path}' failed: the disk went away"

    def test_no_error_is_chained_to_the_readers_own(self, tmp_path: Path) -> None:
        """Ensure a traceback cannot print what the message leaves out."""
        path = _csv(tmp_path, f"id,name\n1,Smith,{_CANARY}\n")

        with pytest.raises(ConnectorError) as caught:
            LoaderFactory.load(SourceConfig(path=path))

        assert caught.value.__cause__ is None
        assert caught.value.__suppress_context__ is True


class TestDriverText:
    """What a reader's message loses before it enters an error."""

    @pytest.mark.parametrize(
        ("text", "expected"),
        [
            pytest.param(
                "403 Forbidden (location: lake/orders.csv?sv=2021-01-01&sig=SECRET)",
                "403 Forbidden (location: lake/orders.csv)",
                id="path-and-query",
            ),
            pytest.param(
                "error for https://host/lake/orders.csv?sig=SECRET: timed out",
                "error for https://host/lake/orders.csv timed out",
                id="url",
            ),
            pytest.param(
                "\x1b[31mGeneric error\x1b[0m: no log",
                "Generic error: no log",
                id="colour-codes",
            ),
            pytest.param("why? because", "why? because", id="a-question-mark"),
            pytest.param("why? since a=b", "why? since a=b", id="a-question-before-a-value"),
            pytest.param(
                "403 (location: lake/o.csv?flag&sig=SECRET)",
                "403 (location: lake/o.csv)",
                id="query-that-opens-with-a-bare-name",
            ),
            pytest.param(
                "403 (location: lake/o.csv?&sig=SECRET) for path lake/o.csv?&sig=SECRET: denied",
                "403 (location: lake/o.csv) for path lake/o.csv: denied",
                id="query-that-opens-with-a-separator",
            ),
            pytest.param(
                "GET lake/orders.csv?sig=SECRET",
                "GET lake/orders.csv",
                id="query-at-the-end",
            ),
        ],
    )
    def test_it_leaves_out_queries_and_escape_sequences(self, text: str, expected: str) -> None:
        """Ensure no form of a signed link's query, and no colour code, stays in the text."""
        assert driver_text(text) == expected

    def test_it_names_the_location_as_errors_do(self) -> None:
        """Ensure the location a driver was given is written without its query or login."""
        url = "https://user:pw@host/orders.csv?sig=SECRET"

        assert driver_text(f"cannot open {url}", url) == "cannot open https://host/orders.csv"

    @pytest.mark.parametrize(
        ("written", "queries"),
        [
            pytest.param(
                "object-store error: Generic HTTP error: Error performing HEAD "
                "http://127.0.0.1:9/lake/orders.csv?sv=2021-08-06&sig=SECRET in 2.097735049s, "
                "after 10 retries, max_retries: 10, retry_timeout: 180s  - HTTP error: error "
                "sending request (location: lake/orders.csv?sv=2021-08-06&sig=SECRET) (path: "
                "http://127.0.0.1:9/lake/orders.csv?sv=2021-08-06&sig=SECRET)\n\nCaused by:\n"
                "    0: client error (Connect)\n    1: tcp connect error\n"
                "    2: Connection refused (os error 111)",
                3,
                id="polars-2.2.0",
            ),
            pytest.param(
                "object-store error: Generic HTTP error: Error performing HEAD "
                "http://127.0.0.1:9/lake/orders.csv?sv=2021-08-06&sig=SECRET in 2.76827485s, "
                "after 10 retries, max_retries: 10, retry_timeout: 180s  - HTTP error: error "
                "sending request (path: "
                "http://127.0.0.1:9/lake/orders.csv?sv=2021-08-06&sig=SECRET)",
                2,
                id="polars-1.39.3",
            ),
        ],
    )
    def test_it_leaves_no_query_in_a_refused_connection(self, written: str, queries: int) -> None:
        """Ensure the text each Polars writes where nothing listens loses each form of the query.

        Polars 2.2.0 writes the link twice, its path and query once more as
        the location, and the cause. Polars 1.39.3 writes the link twice and
        neither of the others. Polars asks such a port up to 44 times before
        it fails, so each text is held here as written, and no test waits
        for it.
        """
        query = "?sv=2021-08-06&sig=SECRET"
        assert written.count(query) == queries

        shown = driver_text(written, f"http://127.0.0.1:9/lake/orders.csv{query}")

        assert shown == written.replace(query, "")


class TestJsonSchemas:
    """How the schema of a JSON Lines, JSON, or Excel file is read."""

    def _late_field(self, lines: int = HEAD_ROWS + 50) -> list[dict[str, object]]:
        records: list[dict[str, object]] = [{"id": row, "v": "x"} for row in range(lines)]
        for record in records[HEAD_ROWS + 20 :]:
            record["late"] = "A"
        return records

    def test_a_field_that_first_appears_past_line_100_is_read(self, tmp_path: Path) -> None:
        """Ensure no field of a JSON Lines file is dropped: Polars alone reads 100 lines."""
        text = "".join(json.dumps(record) + "\n" for record in self._late_field())

        frame = _load(tmp_path, text, "events.ndjson")

        assert frame.columns == ["id", "v", "late"]
        assert frame["late"].drop_nulls().len() == 30

    def test_a_late_field_that_differs_is_reported(self, tmp_path: Path) -> None:
        """Ensure two JSON Lines files that differ only in a late field do not match."""
        source = self._late_field()
        target = [{**record, "late": "B"} if "late" in record else record for record in source]
        paths = [
            _csv(tmp_path, "".join(json.dumps(record) + "\n" for record in records), name)
            for records, name in ((source, "a.ndjson"), (target, "b.ndjson"))
        ]

        summary = DiffEngine.run_from_configs(
            DiffConfig(primary_keys=["id"]),
            SourceConfig(path=paths[0]),
            SourceConfig(path=paths[1]),
        ).summary

        assert summary.changed_count == 30

    def test_the_scan_of_a_json_lines_file_is_given_its_schema(
        self, tmp_path: Path, mocker: MockerFixture
    ) -> None:
        """Ensure the whole file is read for its schema once, and no later read infers it."""
        path = _csv(tmp_path, '{"id": 1}\n{"id": 2, "late": "A"}\n', "events.ndjson")
        scan = mocker.spy(pl, "scan_ndjson")
        options = {"row_index_name": "row", "schema_overrides": {"id": "String"}}

        frame = LoaderFactory.load(SourceConfig(path=path, options=options))

        final = scan.call_args_list[-1].kwargs
        assert final["schema"] == {"id": pl.String, "late": pl.String}
        assert "schema_overrides" not in final
        assert frame.collect().rows() == [(0, "1", None), (1, "2", "A")]

    def test_infer_schema_length_reads_a_json_lines_file_its_first_lines_describe(
        self, tmp_path: Path
    ) -> None:
        """Ensure the option is taken where every later line holds the first lines' fields."""
        frame = _load(
            tmp_path,
            '{"id": 1, "v": "A"}\n{"id": 2, "v": "B"}\n',
            "events.ndjson",
            infer_schema_length=1,
        )

        assert frame.rows() == [(1, "A"), (2, "B")]

    def test_a_schema_gives_a_json_lines_file_its_fields(self, tmp_path: Path) -> None:
        """Ensure `schema` reads the fields it names, with the types it gives them."""
        frame = _load(
            tmp_path,
            '{"id": 1, "v": 5}\n{"id": 2, "v": 6}\n',
            "events.ndjson",
            schema={"id": "Int64", "v": "Float64"},
        )

        assert frame.schema == {"id": pl.Int64, "v": pl.Float64}
        assert frame.rows() == [(1, 5.0), (2, 6.0)]

    def test_a_field_past_the_lines_infer_schema_length_names_is_not_dropped(
        self, tmp_path: Path
    ) -> None:
        """Ensure a later field stops the read, where Polars alone drops it on both sides."""
        message = _failure(
            tmp_path, '{"id": 1}\n{"id": 2, "late": "A"}\n', "events.ndjson", infer_schema_length=1
        )

        assert message.startswith(f"A record of the ndjson file '{tmp_path / 'events.ndjson'}'")
        assert "Remove infer_schema_length from the file's options" in message

    @pytest.mark.parametrize(
        ("name", "text"),
        [
            pytest.param("events.ndjson", '{"v": null}\n{"v": 2}\n', id="json-lines"),
            pytest.param("events.json", '[{"v": 1}, {"v": 2, "late": "A"}]', id="json"),
        ],
    )
    def test_a_record_past_the_schema_names_the_option(
        self, tmp_path: Path, name: str, text: str
    ) -> None:
        """Ensure a record the first ones did not describe fails with the setting to remove."""
        message = _failure(tmp_path, text, name, infer_schema_length=1)

        assert message == (
            f"A record of the {name.rsplit('.', 1)[1]} file '{tmp_path / name}' holds a field "
            "or a value that its schema does not, and the file sets infer_schema_length, so "
            "its first records alone decided the schema. Remove infer_schema_length from the "
            "file's options, so that every record decides it."
        )

    def test_a_json_file_reads_a_field_past_its_first_100_records(self, tmp_path: Path) -> None:
        """Ensure a JSON array's schema comes from every record too."""
        frame = _load(tmp_path, json.dumps(self._late_field()), "events.json")

        assert frame.columns == ["id", "v", "late"]

    def test_an_excel_cell_past_row_100_keeps_its_text(self, tmp_path: Path) -> None:
        """Ensure a text cell under 150 numbers is read, where Polars alone reads it as empty."""
        pytest.importorskip("fastexcel")
        xlsxwriter = pytest.importorskip("xlsxwriter")
        path = tmp_path / "sheet.xlsx"
        workbook = xlsxwriter.Workbook(str(path))
        sheet = workbook.add_worksheet()
        sheet.write_row(0, 0, ["id", "v"])
        for row in range(1, HEAD_ROWS + 51):
            sheet.write_row(row, 0, [row, row])
        sheet.write_row(HEAD_ROWS + 51, 0, [HEAD_ROWS + 51, "A151"])
        workbook.close()

        frame = LoaderFactory.load(SourceConfig(path=str(path))).collect()

        assert frame["v"].to_list()[-1] == "A151"
        assert frame["v"].null_count() == 0
