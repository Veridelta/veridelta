# Copyright 2026 The Veridelta Contributors
# SPDX-License-Identifier: Apache-2.0

"""Decide the type of each column of a CSV file, so that reading it loses no text.

A CSV file holds text, and a reader that takes `007` for the number 7 has
erased what tells it from `7` before any comparison runs. `scan_typed` reads
the whole file as text once and gives a column a number or a boolean type only
when every value in it would come back from that type as the text the file
holds, apart from the ways one number is written. `_reading.CSVLoader` calls it.
"""

from collections.abc import Mapping, Sequence
from typing import Any, Final, NamedTuple, cast

import polars as pl

HEAD_ROWS: Final = 100
"""How many rows are typed first, to leave out the checks a column has already failed."""

_PLAIN_DECIMAL: Final = r"^-?(?:(?:0|[1-9][0-9]*)(?:[.][0-9]*)?|[.][0-9]+)(?:[eE][+-]?[0-9]+)?$"
"""A decimal number with no plus sign, no space, and no zero before its first digit.

It may end in zeros, leave out the digits before or after its point, or carry
an exponent: those are ways to write one number, and no text of another.
"""

_BOOLEANS: Final = ("true", "false")
"""The words Polars reads as a boolean, in any case."""


class ColumnTypes(NamedTuple):
    """What `column_types` decided for the columns of one file."""

    types: dict[str, pl.DataType]
    """Each column's type, by its name."""
    kept_as_text: list[str]
    """The columns whose every value reads as a number, and that stay text all the same."""


def _digits(number: pl.Expr) -> pl.Expr:
    """Reduce a decimal number's text to its significant digits, in order."""
    mantissa = number.str.replace(r"[eE].*$", "").str.replace_all(r"[^0-9]", "")
    return mantissa.str.strip_chars("0")


def _float_text(number: pl.Expr) -> pl.Expr:
    """Read a decimal number's text as a float, and write the float back as Polars does."""
    return number.cast(pl.Float64, strict=False).cast(pl.String)


def _number_text(text: pl.Expr, *, comma: bool) -> pl.Expr:
    """Return a column's text as a float is written: with a point, whatever `decimal_comma` says.

    Under a decimal comma, a value with a point is no number, so it comes back as null.
    """
    if not comma:
        return text
    pointed = text.str.contains(".", literal=True)
    return pl.when(pointed).then(None).otherwise(text.str.replace(",", ".", literal=True))


def _is_whole(text: pl.Expr) -> pl.Expr:
    """Say of each value whether the integer read from it is written back as the same text."""
    return (text.cast(pl.Int64, strict=False).cast(pl.String) == text).fill_null(value=False)


def _is_same(number: pl.Expr) -> pl.Expr:
    """Say of each value whether the float read from it is written back as the same text."""
    return (_float_text(number) == number).fill_null(value=False)


def _counts(name: str, place: int, *, numbers: bool, booleans: bool, comma: bool) -> list[pl.Expr]:
    """Build the counts that decide one column's type, over the rows a frame holds.

    A value is an integer when the integer read from it is written back as
    the same text, so `007`, `+7`, and `-0` are none. It is a float when
    Polars writes the float read from it back as the same text. An integer is
    also a float when the float nearest to it is that integer. A value that
    reads as a number and is neither is counted as `odd`, for `_odd_counts`.

    Args:
        name (str): The column, which holds text.
        place (int): The column's place among those typed, which labels its counts.
        numbers (bool): Whether the column can still be a number.
        booleans (bool): Whether the column can still be a boolean.
        comma (bool): Whether a comma is the decimal separator, as `decimal_comma` sets it.

    Returns:
        list[pl.Expr]: The counts, each labeled with the place and what it counts.
    """
    text = pl.col(name)
    counts = [text.count().alias(f"{place}:values")]
    if numbers:
        whole = text.cast(pl.Int64, strict=False)
        is_whole = _is_whole(text)
        exact = whole.cast(pl.Float64).cast(pl.Int64, strict=False) == whole
        number = _number_text(text, comma=comma)
        counts += [
            is_whole.sum().alias(f"{place}:integers"),
            (is_whole & exact).sum().alias(f"{place}:exact"),
            (_is_same(number) & ~is_whole).sum().alias(f"{place}:same"),
            _float_text(number).count().alias(f"{place}:numeric"),
        ]
    if booleans:
        counts.append(text.str.to_lowercase().is_in(_BOOLEANS).sum().alias(f"{place}:booleans"))
    return counts


def _odd_counts(name: str, place: int, *, comma: bool) -> list[pl.Expr]:
    """Build the counts for the values of a column that read as numbers and are written another way.

    Such a value is an integer too wide for 64 bits when the 128-bit integer
    read from it is written back as the same text. It is a float when it is a
    plain decimal whose significant digits are those of the float read from
    it: `10.50` and `1e3` are, and a number of 20 digits is not, since the
    float nearest to it is also the float of other numbers.

    Args:
        name (str): The column, which holds text.
        place (int): The column's place among those typed, which labels its counts.
        comma (bool): Whether a comma is the decimal separator.

    Returns:
        list[pl.Expr]: The two counts, labeled `wide` and `loose`.
    """
    text = pl.col(name)
    number = _number_text(text, comma=comma)
    odd = ~_is_whole(text) & ~_is_same(number)
    as_written = text.filter(odd)
    other = number.filter(odd)
    wide = as_written.cast(pl.Int128, strict=False).cast(pl.String) == as_written
    loose = other.str.contains(_PLAIN_DECIMAL) & (_digits(other) == _digits(_float_text(other)))
    return [wide.sum().alias(f"{place}:wide"), loose.sum().alias(f"{place}:loose")]


def _decide(counted: Mapping[str, int], place: int) -> tuple[pl.DataType, bool]:
    """Choose one column's type from its counts, and say whether numbers were kept as text."""
    values = counted[f"{place}:values"]
    if values == 0:
        return pl.String(), False
    integers = counted.get(f"{place}:integers", 0)
    if integers == values:
        return pl.Int64(), False
    if counted.get(f"{place}:numeric", 0) == values:
        if integers + counted.get(f"{place}:wide", 0) == values:
            return pl.Int128(), False
        fitting = counted[f"{place}:exact"] + counted[f"{place}:same"]
        if fitting + counted.get(f"{place}:loose", 0) == values:
            return pl.Float64(), False
        return pl.String(), True
    if counted.get(f"{place}:booleans", 0) == values:
        return pl.Boolean(), False
    return pl.String(), False


def column_types(text: pl.LazyFrame, names: Sequence[str], *, comma: bool = False) -> ColumnTypes:
    """Decide the type of each named column of a frame read as text.

    The first `HEAD_ROWS` rows are typed alone first. A column that is text
    there is text in the whole file, and one that is a number there cannot be
    a boolean, so the pass over every row counts only what can still hold. It
    still reads every column, so a line no reader can split fails here.

    Args:
        text (pl.LazyFrame): The file, with every named column read as text.
        names (Sequence[str]): The columns to type.
        comma (bool): Whether a comma is the decimal separator.

    Returns:
        ColumnTypes: Each column's type, and the columns kept as text though
            every value in them reads as a number.
    """
    head = text.head(HEAD_ROWS).collect().lazy()
    first = _typed(head, dict.fromkeys(names, (True, True)), comma=comma)
    checks = {
        name: (
            (False, False)
            if values and dtype == pl.String
            else (dtype != pl.Boolean or not values, dtype == pl.Boolean or not values)
        )
        for name, (dtype, _, values) in first.items()
    }
    whole = _typed(text, checks, comma=comma)
    settled = {
        name: first[name] if checks[name] == (False, False) else whole[name] for name in names
    }
    return ColumnTypes(
        {name: settled[name][0] for name in names},
        [name for name in names if settled[name][1]],
    )


def _typed(
    text: pl.LazyFrame, checks: Mapping[str, tuple[bool, bool]], *, comma: bool
) -> dict[str, tuple[pl.DataType, bool, int]]:
    """Type columns over a frame's rows: each one's type, whether numbers stayed text, and its values.

    One pass counts every column. A second reads only the columns that hold a
    number written another way than Polars writes it, which the first cannot settle.
    """
    counts = [
        count
        for place, (name, (numbers, booleans)) in enumerate(checks.items())
        for count in _counts(name, place, numbers=numbers, booleans=booleans, comma=comma)
    ]
    counted: dict[str, int] = text.select(counts).collect().row(0, named=True) if counts else {}
    odd = [
        count
        for place, name in enumerate(checks)
        if counted[f"{place}:values"]
        == counted.get(f"{place}:numeric", 0)
        != counted.get(f"{place}:integers", 0) + counted.get(f"{place}:same", 0)
        for count in _odd_counts(name, place, comma=comma)
    ]
    if odd:
        counted.update(text.select(odd).collect().row(0, named=True))
    return {
        name: (*_decide(counted, place), counted[f"{place}:values"])
        for place, name in enumerate(checks)
    }


def given_types(overrides: Any, names: Sequence[str]) -> dict[str, Any]:
    """Name the columns whose type `schema_overrides` gives: by name, or in the file's order."""
    if overrides is None:
        return {}
    if isinstance(overrides, Mapping):
        return dict(cast("Mapping[str, Any]", overrides))
    return dict(zip(names, overrides, strict=False))
