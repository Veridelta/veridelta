# Copyright 2026 The Veridelta Contributors
# SPDX-License-Identifier: Apache-2.0

"""Decide the type of each column of a CSV file, so that reading it loses no text.

A CSV file holds text, and a reader that takes `007` for the number 7 has
erased what tells it from `7` before any comparison runs. `column_types` reads
the whole file as text once and gives a column a number or a boolean type only
when every value in it would come back from that type as the text the file
holds, apart from the ways one number is written. `_reading.CSVLoader` calls it.
"""

from collections.abc import Mapping, Sequence
from typing import Any, Final, Literal, NamedTuple, cast

import polars as pl

HEAD_ROWS: Final = 100
"""How many rows are typed first, to leave out the checks a column has already failed."""

_PLAIN_DECIMAL: Final = r"^-?(?:(?:0|[1-9][0-9]*)(?:[.][0-9]*)?|[.][0-9]+)(?:[eE][+-]?[0-9]+)?$"
"""A decimal number with no plus sign, no space, and no zero before its first digit.

It may end in zeros, leave out the digits before or after its point, or carry
an exponent: those are ways to write one number, and no text of another.
"""

_CODE_WITH_AN_E: Final = r"^-?[0-9]+E[0-9]+$"
"""Digits, a capital `E`, and digits, such as the part number `1E5`.

No program writes a float this way: each one that writes a capital `E` also
writes a point before it or a sign after it. So the value is taken for a code,
and its column stays text.
"""

_EXACT_DECIMAL: Final = r"^-?(?:(?:0|[1-9][0-9]*)(?:[.][0-9]*)?|[.][0-9]+)$"
"""A decimal number written with digits and a point alone, which a decimal type holds exactly."""

_MINUS_ZERO: Final = r"^-[0.]*$"
"""A zero with a minus sign, which a decimal type would write back without the sign."""

DECIMAL_DIGITS: Final = 38
"""The digits a Polars decimal holds, before and after its point together."""

_BOOLEANS: Final = ("true", "false")
"""The words Polars reads as a boolean, in any case."""


class ColumnTypes(NamedTuple):
    """What `column_types` decided for the columns of one file."""

    types: dict[str, pl.DataType]
    """Each column's type, by its name."""
    kept_as_text: list[str]
    """The columns whose every value reads as a number, and that stay text all the same."""


class _Check(NamedTuple):
    """What one column can still be, which says what a pass counts in it."""

    numbers: Literal["none", "integers", "floats", "all"]
    """Which values to count: none, the 64-bit integers alone, the floats alone, or every kind.

    One kind alone is the cheap count for a column whose first rows hold that
    kind, and `_typed` counts every kind once a later value is of another.
    """
    booleans: bool
    """Whether to count the values that are booleans."""


_EVERYTHING: Final = _Check("all", booleans=True)
_NOTHING: Final = _Check("none", booleans=False)

_ONE_KIND: Final = {"integers": "integers", "floats": "same"}
"""The count each cheap check makes, which equals the column's values when the check holds."""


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
    """Say of each value whether the float read from it is written back as the same text.

    The zeros that end either text are left out first, so an amount written
    `10.50` is settled here, and not by `_odd_counts`, which costs far more.
    That makes no other value the same: Polars ends a float's text in a zero
    only after a point or in an exponent, and a value whose exponent has
    other zeros is another number, whose float is written another way.
    """
    written = _float_text(number).str.strip_chars_end("0")
    return (written == number.str.strip_chars_end("0")).fill_null(value=False)


def _counts(text: pl.Expr, place: int, check: _Check, *, comma: bool) -> list[pl.Expr]:
    """Build the counts that decide one column's type, over the rows a frame holds.

    A value is an integer when the integer read from it is written back as
    the same text, so `007`, `+7`, and `-0` are none. It is a float when
    Polars writes the float read from it back as the same text. An integer is
    also a float when the float nearest to it is that integer. A value that
    reads as a number and is neither is counted as `odd`, for `_odd_counts`.

    Args:
        text (pl.Expr): The column, which holds text.
        place (int): The column's place in the frame, which labels its counts.
        check (_Check): What the column can still be.
        comma (bool): Whether a comma is the decimal separator, as `decimal_comma` sets it.

    Returns:
        list[pl.Expr]: The counts, each labeled with the place and what it counts.
    """
    counts = [text.count().alias(f"{place}:values")]
    if check.numbers == "integers":
        counts.append(_is_whole(text).sum().alias(f"{place}:integers"))
    elif check.numbers == "floats":
        same = _is_same(_number_text(text, comma=comma))
        counts.append(same.sum().alias(f"{place}:same"))
    elif check.numbers == "all":
        counts += _number_counts(text, place, comma=comma)
    if check.booleans:
        counts.append(text.str.to_lowercase().is_in(_BOOLEANS).sum().alias(f"{place}:booleans"))
    return counts


def _number_counts(text: pl.Expr, place: int, *, comma: bool) -> list[pl.Expr]:
    """Build the counts of every kind of number, for a column that may hold more than one."""
    whole = text.cast(pl.Int64, strict=False)
    is_whole = _is_whole(text)
    exact = whole.cast(pl.Float64).cast(pl.Int64, strict=False) == whole
    number = _number_text(text, comma=comma)
    return [
        is_whole.sum().alias(f"{place}:integers"),
        (is_whole & exact).sum().alias(f"{place}:exact"),
        (_is_same(number) & ~is_whole).sum().alias(f"{place}:same"),
        _float_text(number).count().alias(f"{place}:numeric"),
    ]


def _odd_counts(text: pl.Expr, place: int, *, comma: bool) -> list[pl.Expr]:
    """Build the counts for the values of a column that read as numbers and are written another way.

    Such a value is an integer too wide for 64 bits when the 128-bit integer
    read from it is written back as the same text. It is a float when it is a
    plain decimal whose significant digits are those of the float read from
    it: `.5` and `1e3` are, and a number of 20 digits is not, since the
    float nearest to it is also the float of other numbers. Digits around a
    capital `E` alone, such as `1E5`, are a code and no float.

    A number of 20 digits is still a number, which a decimal type holds
    exactly. So three more counts say whether one decimal type holds every
    value of the column: how many values are digits and a point alone, the
    most digits any holds before its point, and the most after it.

    Args:
        text (pl.Expr): The column, which holds text.
        place (int): The column's place in the frame, which labels its counts.
        comma (bool): Whether a comma is the decimal separator.

    Returns:
        list[pl.Expr]: The counts, labeled `wide`, `loose`, `decimal`,
            `whole_digits`, and `scale`.
    """
    number = _number_text(text, comma=comma)
    odd = ~_is_whole(text) & ~_is_same(number)
    as_written = text.filter(odd)
    other = number.filter(odd)
    wide = as_written.cast(pl.Int128, strict=False).cast(pl.String) == as_written
    loose = (
        other.str.contains(_PLAIN_DECIMAL)
        & ~other.str.contains(_CODE_WITH_AN_E)
        & (_digits(other) == _digits(_float_text(other)))
    )
    exact = number.str.contains(_EXACT_DECIMAL) & ~number.str.contains(_MINUS_ZERO)
    whole_digits = number.str.replace(r"[.].*$", "").str.replace_all(r"[^0-9]", "")
    scale = number.str.replace(r"^[^.]*[.]?", "")
    return [
        wide.sum().alias(f"{place}:wide"),
        loose.sum().alias(f"{place}:loose"),
        exact.sum().alias(f"{place}:decimal"),
        whole_digits.str.len_chars().max().alias(f"{place}:whole_digits"),
        scale.str.len_chars().max().alias(f"{place}:scale"),
    ]


def _decide(counted: Mapping[str, int], place: int) -> tuple[pl.DataType, bool]:
    """Choose one column's type from its counts, and say whether numbers were kept as text."""
    values = counted[f"{place}:values"]
    if values == 0:
        return pl.String(), False
    integers = counted.get(f"{place}:integers", 0)
    if integers == values:
        return pl.Int64(), False
    if counted.get(f"{place}:same", 0) == values:
        return pl.Float64(), False
    if counted.get(f"{place}:numeric", 0) == values:
        if integers + counted.get(f"{place}:wide", 0) == values:
            return pl.Int128(), False
        fitting = counted[f"{place}:exact"] + counted[f"{place}:same"]
        if fitting + counted.get(f"{place}:loose", 0) == values:
            return pl.Float64(), False
        scale = counted[f"{place}:scale"]
        if (
            counted[f"{place}:decimal"] == values
            and counted[f"{place}:whole_digits"] + scale <= DECIMAL_DIGITS
        ):
            return pl.Decimal(DECIMAL_DIGITS, scale), False
        return pl.String(), True
    if counted.get(f"{place}:booleans", 0) == values:
        return pl.Boolean(), False
    return pl.String(), False


def _still(dtype: pl.DataType, values: int) -> _Check:
    """Say what a column can still be in the whole file, from its type in the first rows.

    Text there is text everywhere. A number there cannot be a boolean, nor a
    boolean a number. Integers there are counted as integers alone, and floats
    as floats alone, which are the cheap counts.
    """
    if not values:
        return _EVERYTHING
    if dtype == pl.String:
        return _NOTHING
    if dtype == pl.Boolean:
        return _Check("none", booleans=True)
    if dtype == pl.Int64:
        return _Check("integers", booleans=False)
    return _Check("floats" if dtype == pl.Float64 else "all", booleans=False)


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
    first = _typed(head, dict.fromkeys(names, _EVERYTHING), comma=comma)
    checks = {name: _still(dtype, values) for name, (dtype, _, values) in first.items()}
    whole = _typed(text, checks, comma=comma)
    settled = {name: first[name] if checks[name] == _NOTHING else whole[name] for name in names}
    return ColumnTypes(
        {name: settled[name][0] for name in names},
        [name for name in names if settled[name][1]],
    )


def _counted(text: pl.LazyFrame, counts: Sequence[pl.Expr]) -> dict[str, int]:
    """Collect counts over a frame's rows in one pass, or none when there is nothing to count."""
    return text.select(counts).collect().row(0, named=True) if counts else {}


def _typed(
    text: pl.LazyFrame, checks: Mapping[str, _Check], *, comma: bool
) -> dict[str, tuple[pl.DataType, bool, int]]:
    """Type columns over a frame's rows: each one's type, whether numbers stayed text, and its values.

    One pass counts every column. A second counts every kind of number in the
    columns that were counted for one kind alone and hold another. A third reads only
    the columns that hold a number written another way than Polars writes it,
    or one a float does not hold, which the counts before cannot settle. A
    column is read by its place in the frame and never by its name, which
    Polars would take for a pattern when it is written like one, such as
    `^b$` or `*`.
    """
    stored = text.collect_schema().names()
    places = {name: stored.index(name) for name in checks}
    counted = _counted(
        text,
        [
            count
            for name, check in checks.items()
            for count in _counts(pl.nth(places[name]), places[name], check, comma=comma)
        ],
    )
    counted.update(
        _counted(
            text,
            [
                count
                for name, check in checks.items()
                if check.numbers in _ONE_KIND
                and counted[f"{places[name]}:values"]
                != counted[f"{places[name]}:{_ONE_KIND[check.numbers]}"]
                for count in _number_counts(pl.nth(places[name]), places[name], comma=comma)
            ],
        )
    )
    counted.update(
        _counted(
            text,
            [
                count
                for place in places.values()
                if _unsettled(counted, place)
                for count in _odd_counts(pl.nth(place), place, comma=comma)
            ],
        )
    )
    return {
        name: (*_decide(counted, place), counted[f"{place}:values"])
        for name, place in places.items()
    }


def _unsettled(counted: Mapping[str, int], place: int) -> bool:
    """Say whether a column of numbers holds one that neither a 64-bit integer nor a float holds."""
    values = counted[f"{place}:values"]
    if values != counted.get(f"{place}:numeric", 0) or values == counted[f"{place}:integers"]:
        return False
    return values != counted[f"{place}:exact"] + counted[f"{place}:same"]


def given_types(overrides: Any, names: Sequence[str]) -> dict[str, Any]:
    """Name the columns whose type `schema_overrides` gives: by name, or in the file's order."""
    if overrides is None:
        return {}
    if isinstance(overrides, Mapping):
        return dict(cast("Mapping[str, Any]", overrides))
    return dict(zip(names, overrides, strict=False))
