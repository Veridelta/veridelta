# Copyright 2026 The Veridelta Contributors
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for how a file is read: column types, reader options, and failures."""

import inspect
import json
import logging
import re
from decimal import Decimal
from pathlib import Path
from typing import Any, get_args

import polars as pl
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from pydantic import ValidationError
from pytest_mock import MockerFixture

from veridelta._csv_types import HEAD_ROWS
from veridelta.config import load_config
from veridelta.connectors.base import driver_text
from veridelta.engine import DiffEngine, LoaderFactory
from veridelta.exceptions import ConfigError, ConnectorError
from veridelta.models import DiffConfig, SourceConfig, SourceType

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
    pytest.param(["0.12345678901234567891", "0.5"], id="twenty-digits"),
    pytest.param(["1234567890.123456789", "1.5"], id="nineteen-digits"),
    pytest.param(["9007199254740993", "1.5"], id="integer-no-float-holds-among-decimals"),
    pytest.param(["1234567890123456789012345678901234567890"], id="integer-past-128-bits"),
    pytest.param(["1e400", "1.5"], id="exponent-past-the-largest-float"),
    pytest.param(["1e-400", "1.5"], id="exponent-below-the-smallest-float"),
    pytest.param(["\u0661\u0662\u0663", "5"], id="digits-of-another-script"),
]
"""Columns whose every value reads as a number, and that lose text as one."""

_READ_AS_NUMBERS: list[Any] = [
    pytest.param(["7", "8", "0", "-12"], pl.Int64, id="integers"),
    pytest.param(["9223372036854775807"], pl.Int64, id="largest-64-bit-integer"),
    pytest.param(["9223372036854775808", "1"], pl.Int128, id="integer-past-64-bits"),
    pytest.param(["0.5", "-0.5", "10.50", "3.10"], pl.Float64, id="trailing-zeros"),
    pytest.param(["1", "1.5"], pl.Float64, id="integers-among-decimals"),
    pytest.param(["1e5", "1E5", "1.5e+3", "1e05"], pl.Float64, id="exponents"),
    pytest.param([".5", "5.", "-.5"], pl.Float64, id="digits-left-out-around-the-point"),
    pytest.param(["0.7263440012345678", "0.30000000000000004"], pl.Float64, id="a-float-in-full"),
    pytest.param(["1.2345678901234568e+18"], pl.Float64, id="a-large-float-in-full"),
    pytest.param(["9007199254740992", "1.5"], pl.Float64, id="integer-a-float-holds"),
    pytest.param(["inf", "-inf", "NaN", "1.5"], pl.Float64, id="what-polars-writes-for-no-number"),
    pytest.param(["1.50000000000000000000"], pl.Float64, id="many-trailing-zeros"),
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
        """Ensure amounts stay numbers, so a tolerance applies, and that every value parses."""
        column = _column(tmp_path, values)

        assert column.dtype == dtype
        assert column.null_count() == 0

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
            pytest.param("0.12345678901234567891", pl.String, id="twenty-digits"),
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
            "d": pl.String,
            "e": pl.Int64,
        }
        assert frame["a"].to_list() == [1.5, 2.5]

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
        number, so no two different numbers share a float.
        """
        column = _column(tmp_path_factory.mktemp("types"), values)

        if column.dtype.is_integer():
            assert [str(value) for value in column.to_list()] == values
        elif column.dtype == pl.Float64:
            for text, value in zip(values, column.to_list(), strict=True):
                assert re.fullmatch(r"-?(0|[1-9][0-9]*)?(\.[0-9]*)?([eE][+-]?[0-9]+)?", text)
                assert Decimal(text) == Decimal(repr(value))
        else:
            assert column.to_list() == values
            assert any(not _is_a_plain_number(text) for text in values)


def _is_a_plain_number(text: str) -> bool:
    """Say whether a text writes a number that a float or an integer holds, in a plain form."""
    if not re.fullmatch(r"-?((0|[1-9][0-9]*)(\.[0-9]*)?|\.[0-9]+)([eE][+-]?[0-9]+)?", text):
        return False
    if text.lstrip("-").isdigit():
        return text == str(int(text)) and abs(int(text)) < 2**127
    return Decimal(text) == Decimal(repr(float(text)))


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
        """Ensure two decimals of 20 digits that share a float are compared as text."""
        summary = self._run(
            tmp_path,
            "id,rate\n1,0.12345678901234567891\n",
            "id,rate\n1,0.12345678901234567899\n",
        )

        assert summary.changed_count == 1

    def test_a_leading_zero_past_the_first_rows_is_reported(self, tmp_path: Path) -> None:
        """Ensure one `00150` on row 150 of 200 is found against `150`."""
        rows = [(row, str(row)) for row in range(1, 201)]
        source = "".join(f"{row},{'00150' if row == 150 else code}\n" for row, code in rows)
        target = "".join(f"{row},{code}\n" for row, code in rows)

        summary = self._run(tmp_path, "id,code\n" + source, "id,code\n" + target)

        assert summary.changed_count == 1

    def test_keys_that_differ_by_a_leading_zero_do_not_pair(self, tmp_path: Path) -> None:
        """Ensure `007` and `7` are not taken for one key: the run stops on the two types."""
        with pytest.raises(
            ConfigError, match=r"'id' \(String in the source, Int64 in the target\)"
        ):
            self._run(tmp_path, "id,v\n007,a\n008,b\n", "id,v\n7,a\n8,b\n")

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
        text = "id,code\n1,5\n2,007\n"

        assert _load(tmp_path, text, infer_schema_length=1)["code"].to_list() == [5, 7]
        assert _load(tmp_path, text, infer_schema_length=None)["code"].to_list() == ["5", "007"]
        assert _load(tmp_path, text, infer_schema_length=0)["id"].to_list() == ["1", "2"]

    @pytest.mark.parametrize(
        "options",
        [
            pytest.param({"infer_schema_length": 1}, id="typed-from-the-first-row"),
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

    def test_utf8_lossy_is_left_to_polars(self, tmp_path: Path) -> None:
        """Ensure the user can still ask Polars to replace what is not UTF-8."""
        frame = _load(tmp_path, "id,name\n1,caf\u00e9\n".encode("latin-1"), encoding="utf8-lossy")

        assert frame["name"].to_list() == ["caf\ufffd"]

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
            f"The file `{tmp_path / 'data.csv'}` read as csv, is not UTF-8 text, which a CSV "
            "file is read as. For a CSV file in another encoding, set encoding in the file's "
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
        ],
    )
    def test_an_option_the_reader_does_not_take_is_refused_by_name(
        self, option: str, hint: str
    ) -> None:
        """Ensure `delimiter` is answered with `separator`, and not with a TypeError."""
        side = SourceConfig(path="legacy.csv", options={option: ";"})

        with pytest.raises(ConfigError) as caught:
            LoaderFactory.load(side)

        assert str(caught.value).startswith(
            f"The csv reader takes no option '{option}'.{hint} Its options are 'comment_prefix', "
        )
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
            pytest.param({"separator": 5}, "'int' object is not an instance of 'str'", id="type"),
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
        """Ensure a wrong value is no bug report: the message names the reader and the options."""
        message = _failure(tmp_path, "id\n1\n", **options)

        assert message == (
            f"The csv reader refused the options of '{tmp_path / 'data.csv'}': {reason}. "
            "The file sets 'separator'. Correct the option's value in the file's options."
        )

    def test_an_error_of_another_kind_with_no_option_set_is_not_blamed_on_options(
        self, mocker: MockerFixture
    ) -> None:
        """Ensure a `ValueError` on a side with no options reaches the caller as it is."""
        mocker.patch.object(
            LoaderFactory.get_loader("parquet"), "load", side_effect=ValueError("not an option")
        )

        with pytest.raises(ValueError, match="not an option"):
            LoaderFactory.load(SourceConfig(path="legacy.parquet"))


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

    def test_infer_schema_length_is_the_users_to_set_on_json_lines(self, tmp_path: Path) -> None:
        """Ensure Polars reads the schema from the lines the user names, and drops what is past them."""
        frame = _load(
            tmp_path, '{"id": 1}\n{"id": 2, "late": "A"}\n', "events.ndjson", infer_schema_length=1
        )

        assert frame.columns == ["id"]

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
