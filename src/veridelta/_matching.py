# Copyright 2026 The Veridelta Contributors
# SPDX-License-Identifier: Apache-2.0

"""Build the expressions that decide whether two values match in a local run.

Numbers match within a tolerance, text within a similarity limit when the `fuzzy`
extra is installed, and nulls by `treat_null_as_equal`. Pushdown compiles the same
rules to SQL in `veridelta.connectors.sql`.
"""

from collections.abc import Callable
from datetime import date, datetime, time, timedelta
from functools import partial
from types import ModuleType
from typing import Final, cast

import polars as pl

from veridelta._resolution import EffectiveRule, cast_expr, entries_type
from veridelta.connectors.base import optional_module
from veridelta.connectors.sql import ROUNDING_SLACK
from veridelta.exceptions import ConfigError, missing_extra

rapidfuzz_distance = optional_module("rapidfuzz.distance")
"""Presence probe for the `fuzzy` extra, whose scorers evaluate
`max_levenshtein_distance` and `min_jaro_winkler_similarity` locally."""


_SAMPLES: Final[dict[type[pl.DataType], object]] = {
    pl.String: "0",
    pl.Binary: b"0",
    pl.Boolean: False,
    pl.Categorical: "0",
    pl.Date: date(1970, 1, 1),
    pl.Datetime: datetime(1970, 1, 1),
    pl.Time: time(0),
    pl.Duration: timedelta(0),
}
"""One value of each type that is no number, for `_converts` to try a conversion on."""


def _sample(dtype: pl.DataType) -> object:
    """Return one value `dtype` holds, or None for a type with no value to try."""
    if dtype.is_numeric():
        return 0
    if isinstance(dtype, pl.Enum):
        return next(iter(dtype.categories), None)
    return _SAMPLES.get(dtype.base_type())


def _converts(dtype: pl.DataType, target: pl.DataType) -> bool:
    """Whether Polars has a conversion from `dtype` to `target`, whatever the values.

    Polars refuses a pair it cannot convert, such as a time into a timestamp,
    only once a value reaches the cast, which in a run is mid-comparison. So
    one value of `dtype` is converted here, before any row is read. A type
    with no value to try, such as an object, is left for the run to find out.
    A list, an array, or a struct is never converted whole: `nested_match`
    reads the pair value by value.
    """
    value = _sample(dtype)
    if value is None:
        return True
    sample = pl.LazyFrame({"value": [value]}, schema={"value": dtype})
    try:
        sample.select(cast_expr(pl.col("value"), dtype, target, strict=False)).collect()
    except pl.exceptions.PolarsError:
        return False
    return True


def same_value(left: pl.Expr, right: pl.Expr, dtype: pl.DataType) -> pl.Expr:
    """Compare two columns of one type that a conversion made, where the two zeros differ.

    Polars calls `0.0` and `-0.0` equal, and they write as two texts and read
    from two. So the text `-0.0` would match the float `0.0` on one side and
    differ from it on the other. Floats compare here by the text they write.
    """
    if dtype.is_float():
        return left.cast(pl.String) == right.cast(pl.String)
    return left == right


def soft_cast(
    tgt: pl.Expr, tgt_dtype: pl.DataType, dtype: pl.DataType
) -> tuple[pl.Expr, pl.Expr] | None:
    """Convert a target column to the source's type, and say which values lose nothing.

    A value loses nothing when it converts and the result converts back to the
    value itself: the text `"10"` against an integer, but not `"0010"`, a
    timestamp at midnight against a date, but not one at noon. A value that
    does not convert becomes null, and its round trip is null with it, so it
    matches nothing.

    Neither type is a list, an array, or a struct: `nested_match` compares
    those.

    Returns:
        tuple[pl.Expr, pl.Expr] | None: The converted target, and whether each
            value survived the round trip, or None when Polars has no
            conversion between the two types in one of the two directions.
    """
    if not (_converts(tgt_dtype, dtype) and _converts(dtype, tgt_dtype)):
        return None
    converted = cast_expr(tgt, tgt_dtype, dtype, strict=False)
    back = cast_expr(converted, dtype, tgt_dtype, strict=False)
    return converted, same_value(back, tgt, tgt_dtype)


_WRITTEN_TIMESTAMPS: Final = ("%Y-%m-%dT%H:%M:%S%.9f", "%Y-%m-%d %H:%M:%S%.9f")
"""A timestamp as ISO 8601 text, with a `T` or a space between the date and the time, and
every digit a Polars timestamp can hold."""

_WRITTEN_TIMES: Final = ("%H:%M:%S%.9f",)
"""A time of day as ISO 8601 text, with every digit a Polars time can hold."""

_FRACTION_ZEROS: Final = r"(:[0-9]{2})\.0+$|(:[0-9]{2}\.[0-9]*?[1-9])0+$"
"""The zeros that end a fraction of a second, and the point of a fraction that holds no other
digit. The fraction is the one that follows the seconds, so a second point, as in
`10:30:00.5.0`, is no fraction. The groups keep the seconds and the digits before the zeros."""

_KEPT_DIGITS: Final = "${1}${2}"
"""What `_FRACTION_ZEROS` is replaced with: the group that matched."""


def _unzoned(dtype: pl.DataType) -> bool:
    """Whether a type is a timestamp that carries no timezone."""
    return isinstance(dtype, pl.Datetime) and dtype.time_zone is None


def _written_forms(dtype: pl.DataType) -> tuple[str, ...]:
    """Return the ISO 8601 forms text may write a type's values in, which is none for most types."""
    if _unzoned(dtype):
        return _WRITTEN_TIMESTAMPS
    if isinstance(dtype, pl.Time):
        return _WRITTEN_TIMES
    return ()


def written_match(
    src: pl.Expr, tgt: pl.Expr, dtype: pl.DataType, tgt_dtype: pl.DataType
) -> pl.Expr:
    """Match text against a timestamp with no timezone, or a time of day, as the text that writes it.

    Text matches a timestamp when it is the timestamp in ISO 8601 form,
    `2026-01-05T10:30:00` with an optional fraction of a second. Polars writes
    one to a CSV file that way, and with a space for the `T` when it casts one
    to text, as pandas and a database do, so either separator counts. Text
    matches a time of day the same way, as `10:30:00` with an optional
    fraction. The zeros that end a fraction say nothing, so `.5`, `.500`, and
    `.500000` are one fraction. Any other spelling differs, as `0010` differs
    from the integer `10`: a digit the timestamp does not hold, a month with
    no padding, or a time with no seconds.

    The round trip of `soft_cast` matches no text at all, since Polars casts a
    timestamp to text with a space and reads one from text with a `T`, and
    since 2.0 reads no time of day from text, so a file once failed against
    its own CSV export. Text names no zone, so a timestamp that carries one
    is left to `soft_cast`, where it matches nothing.

    Returns:
        pl.Expr: Whether each pair matches, which is never for any other pair
            of types.
    """
    if isinstance(dtype, pl.String) and (forms := _written_forms(tgt_dtype)):
        text, stamps = src, tgt
    elif isinstance(tgt_dtype, pl.String) and (forms := _written_forms(dtype)):
        text, stamps = tgt, src
    else:
        return pl.lit(False)
    text = text.str.replace(_FRACTION_ZEROS, _KEPT_DIGITS)
    return pl.any_horizontal(
        text == stamps.dt.to_string(form).str.replace(_FRACTION_ZEROS, _KEPT_DIGITS)
        for form in forms
    )


def bytes_match(
    src: pl.Expr, tgt: pl.Expr, dtype: pl.DataType, tgt_dtype: pl.DataType
) -> pl.Expr | None:
    """Match text in the source against bytes in the target, as the text's UTF-8 bytes.

    `soft_cast` would turn the bytes into text, and Polars fails the run on
    bytes that are no UTF-8, where they only differ from every text.

    Returns:
        pl.Expr | None: Whether each pair matches, or None for any other pair
            of types.
    """
    if isinstance(dtype, pl.String) and isinstance(tgt_dtype, pl.Binary):
        return src.cast(pl.Binary) == tgt
    return None


def _integer_holds(integers: pl.Expr, dtype: pl.DataType, floats: pl.Expr) -> pl.Expr:
    """Whether an integer equals a float and comes back unchanged from a trip through Float64."""
    widened = integers.cast(pl.Float64)
    return (widened == floats) & (widened.cast(dtype, strict=False) == integers)


def _decimal_holds(
    decimals: pl.Expr, dtype: pl.DataType, floats: pl.Expr, float_dtype: pl.DataType
) -> pl.Expr:
    """Whether a decimal and a float each write as text the other reads back as itself.

    A float writes with the fewest digits that tell it from its neighbors, so
    `1.1` writes as `1.1` and reads back as the decimal `1.1` at any scale. A
    decimal of more digits than a float holds reads back as another decimal.
    Both trips go through text: Polars 1.39 rounds a decimal of a large scale
    twice on its way to a float, and a float on its way to a decimal brings
    its binary tail along.
    """
    as_float = decimals.cast(pl.String).cast(float_dtype, strict=False)
    as_decimal = floats.cast(pl.String).cast(dtype, strict=False)
    return (as_float == floats) & (as_decimal == decimals)


def _holds(
    exact: pl.Expr, dtype: pl.DataType, floats: pl.Expr, float_dtype: pl.DataType
) -> pl.Expr:
    """Whether an integer or a decimal and a float hold one number, with nothing lost."""
    if dtype.is_integer():
        return _integer_holds(exact, dtype, floats)
    return _decimal_holds(exact, dtype, floats, float_dtype)


_WIDE_INTEGERS: Final = (pl.Int128, pl.UInt128)
"""The integer types that hold a number of 39 digits, which no decimal holds."""

_WIDEST_DECIMAL: Final = pl.Decimal(38, 0)
"""The decimal of the most digits Polars holds, with none after the point."""


def _beside_decimal(values: pl.Expr, dtype: pl.DataType, other: pl.DataType) -> pl.Expr:
    """Read a 128-bit integer that meets a decimal as a decimal, and leave any other value.

    Polars 2 compares an integer with a decimal as two decimals, and stops
    the run on an integer of 39 digits, which no decimal holds. Converted
    here, such an integer becomes null, so it equals no decimal, and
    `tolerance_match` measures how far it is from one by other means. A
    narrower integer has at most 20 digits.
    """
    if isinstance(dtype, _WIDE_INTEGERS) and other.is_decimal():
        return values.cast(_WIDEST_DECIMAL, strict=False)
    return values


def exact_match(src: pl.Expr, tgt: pl.Expr, dtype: pl.DataType, tgt_dtype: pl.DataType) -> pl.Expr:
    """Match two numeric columns of different types on equal values, exactly.

    Polars compares an integer or a decimal with a float as two floats, and a
    float holds every integer only up to 2**53, so `9007199254740993` would
    equal `9007199254740992.0`. The integer must also come back unchanged from
    a trip through Float64, and a decimal must be the number the float writes.
    Before 2.0, Polars compared a signed integer with an unsigned one as floats
    too, so two integer types compare as Int128, where a value past its range
    becomes null. A 128-bit integer compares with a decimal as `_beside_decimal`
    reads it.
    """
    if dtype.is_integer() and tgt_dtype.is_integer():
        return src.cast(pl.Int128, strict=False) == tgt.cast(pl.Int128, strict=False)
    if (dtype.is_integer() or dtype.is_decimal()) and tgt_dtype.is_float():
        return _holds(src, dtype, tgt, tgt_dtype)
    if dtype.is_float() and (tgt_dtype.is_integer() or tgt_dtype.is_decimal()):
        return _holds(tgt, tgt_dtype, src, dtype)
    return _beside_decimal(src, dtype, tgt_dtype) == _beside_decimal(tgt, tgt_dtype, dtype)


_Form = Callable[[pl.Expr], pl.Expr]
"""What turns one side's values into the form `nested_match` compares them in."""

_Forms = tuple[_Form, _Form]
"""The form of the source's values and the form of the target's. A source value matches a
target value where the two forms are equal, and two missing values are equal."""

_DATE_THEN_SPACE: Final = r"^([^ T]*) "
"""The start of a timestamp written with a space between the date and the time."""


def _same(values: pl.Expr) -> pl.Expr:
    """Leave values of a type both sides hold as they are."""
    return values


def _valued(values: pl.Expr, *, side: int) -> pl.Expr:
    """Form values that match nothing on the other side: a number for this side, where one is held."""
    return pl.when(values.is_not_null()).then(pl.lit(side))


_APART: Final[_Forms] = (partial(_valued, side=0), partial(_valued, side=1))
"""The forms of two types with no conversion between them, such as a list against a number.
A value matches nothing, and a missing value matches a missing value."""


def _widened(values: pl.Expr, *, dtype: pl.DataType) -> pl.Expr:
    """Read numbers as a type that holds every value of both sides."""
    return values.cast(dtype, strict=False)


def _widened_or_past(values: pl.Expr) -> pl.Expr:
    """Read integers as Int128, and tell a value past its range from a missing one.

    A UInt128 past 2**127 becomes null there, and two missing values inside a
    list or a struct match. No other integer type holds such a value, so it
    matches nothing on the other side, as it does in two columns.
    """
    widened = values.cast(pl.Int128, strict=False)
    return pl.struct(number=widened, held=widened.is_null() == values.is_null())


def _as_text(values: pl.Expr, dtype: pl.DataType) -> pl.Expr:
    """Write a float as text, as `same_value` compares one, and leave any other type."""
    return values.cast(pl.String) if dtype.is_float() else values


def _beside_floats(values: pl.Expr, *, dtype: pl.DataType, float_dtype: pl.DataType) -> pl.Expr:
    """Form an integer or a decimal as `_holds` compares it with a float."""
    if dtype.is_integer():
        widened = values.cast(pl.Float64)
        return pl.struct(number=widened, held=widened.cast(dtype, strict=False).eq_missing(values))
    return pl.struct(number=values.cast(pl.String).cast(float_dtype, strict=False), written=values)


def _beside_exact(values: pl.Expr, *, dtype: pl.DataType) -> pl.Expr:
    """Form a float as `_holds` compares it with an integer or a decimal of type `dtype`."""
    if dtype.is_integer():
        return pl.struct(number=values.cast(pl.Float64), held=pl.lit(True))
    return pl.struct(number=values, written=values.cast(pl.String).cast(dtype, strict=False))


def _number_forms(source: pl.DataType, target: pl.DataType) -> _Forms:
    """Return the forms two numeric types compare in, as `exact_match` compares them."""
    if source.is_integer() and target.is_integer():
        if pl.UInt128 in (source, target):
            return _widened_or_past, _widened_or_past
        wide = partial(_widened, dtype=pl.Int128())
        return wide, wide
    if source.is_float() and target.is_float():
        wide = partial(_widened, dtype=pl.Float64())
        return wide, wide
    if source.is_float():
        return (
            partial(_beside_exact, dtype=target),
            partial(_beside_floats, dtype=target, float_dtype=source),
        )
    if target.is_float():
        return (
            partial(_beside_floats, dtype=source, float_dtype=target),
            partial(_beside_exact, dtype=source),
        )
    # A decimal against an integer, or against a decimal of another scale, converts exactly.
    return _round_trip_forms(source, target)


def _stamp_text(values: pl.Expr, *, form: str) -> pl.Expr:
    """Write a timestamp or a time of day as `written_match` compares it with text."""
    return values.dt.to_string(form).str.replace(_FRACTION_ZEROS, _KEPT_DIGITS)


def _text_of_a_stamp(values: pl.Expr, *, spaced: bool) -> pl.Expr:
    """Read text as `written_match` compares it with a timestamp or a time of day.

    A timestamp is written with a `T` or a space after the date, so a space
    there reads as the `T`.
    """
    text = values.str.replace(_FRACTION_ZEROS, _KEPT_DIGITS)
    return text.str.replace(_DATE_THEN_SPACE, "${1}T") if spaced else text


def _written_pair(source: pl.DataType, target: pl.DataType) -> _Forms | None:
    """Return the forms of text against a timestamp or a time of day it may write, if this is one.

    The round trip of `soft_cast` matches no such text that `written_match`
    does not: Polars casts a timestamp to text with a space and reads one
    with a `T`, and casts a time of day to text without its fraction.
    """
    if isinstance(source, pl.String) and (forms := _written_forms(target)):
        return (
            partial(_text_of_a_stamp, spaced=_unzoned(target)),
            partial(_stamp_text, form=forms[0]),
        )
    if isinstance(target, pl.String) and (forms := _written_forms(source)):
        return (
            partial(_stamp_text, form=forms[0]),
            partial(_text_of_a_stamp, spaced=_unzoned(source)),
        )
    return None


def _kept(values: pl.Expr, *, dtype: pl.DataType) -> pl.Expr:
    """Form the source of a round trip: its value, beside a target value that lost nothing."""
    return pl.struct(value=_as_text(values, dtype), lossless=pl.lit(True))


def _converted(values: pl.Expr, *, dtype: pl.DataType, target: pl.DataType) -> pl.Expr:
    """Form the target of a round trip: converted to `target`, and whether it came back as itself."""
    converted = cast_expr(values, dtype, target, strict=False)
    back = cast_expr(converted, target, dtype, strict=False)
    return pl.struct(
        value=_as_text(converted, target),
        lossless=_as_text(back, dtype).eq_missing(_as_text(values, dtype)),
    )


def _round_trip_forms(source: pl.DataType, target: pl.DataType) -> _Forms:
    """Return the forms of `soft_cast`, which hold the two apart where Polars has no conversion."""
    if not (_converts(target, source) and _converts(source, target)):
        return _APART
    return partial(_kept, dtype=source), partial(_converted, dtype=target, target=source)


def _scalar_forms(source: pl.DataType, target: pl.DataType) -> _Forms:
    """Return the forms two plain types compare in, by the rules a column of each follows.

    Numbers follow `exact_match`, text against bytes `bytes_match`, text
    against a timestamp with no zone or a time of day `written_match`, and
    any other pair the round trip of `soft_cast`.
    """
    if source.is_numeric() and target.is_numeric():
        return _number_forms(source, target)
    if isinstance(source, pl.String) and isinstance(target, pl.Binary):
        return partial(_widened, dtype=pl.Binary()), _same
    return _written_pair(source, target) or _round_trip_forms(source, target)


def _each(values: pl.Expr, *, form: _Form, array: bool) -> pl.Expr:
    """Form each value of a list, or of an array read as a list."""
    lists = values.arr.to_list() if array else values
    return lists.list.eval(form(pl.element()))


def _members(values: pl.Expr, *, parts: tuple[tuple[str, _Form] | pl.DataType, ...]) -> pl.Expr:
    """Form each field of a struct, with a missing value for a field this side lacks.

    The fields go by their place, so the two sides hold them under one name,
    and the last member says whether the struct itself is missing.
    """
    fields = [
        (
            part[1](values.struct.field(part[0]))
            if isinstance(part, tuple)
            else pl.lit(None, dtype=part)
        ).alias(str(place))
        for place, part in enumerate(parts)
    ]
    return pl.struct(*fields, values.is_null().alias("missing"))


def _member(dtype: object) -> pl.DataType:
    """Return the type of a list's values or of a struct's field, which a schema holds whole.

    Polars types such a member as an instance or a bare class, and a schema
    read from a frame holds instances.
    """
    return cast("pl.DataType", dtype)


def _struct_forms(source: pl.Struct, target: pl.Struct) -> _Forms:
    """Return the forms two structs compare in, field by field, paired by name.

    A field one side lacks is compared as a missing value there, as a cast
    of the whole struct would read it.
    """
    ours = {field.name: _member(field.dtype) for field in source.fields}
    theirs = {field.name: _member(field.dtype) for field in target.fields}
    left: list[tuple[str, _Form] | pl.DataType] = []
    right: list[tuple[str, _Form] | pl.DataType] = []
    for name in [*ours, *(name for name in theirs if name not in ours)]:
        mine, yours = ours.get(name), theirs.get(name)
        if mine is None or yours is None:
            left.append((name, _same) if yours is None else yours)
            right.append((name, _same) if mine is None else mine)
            continue
        forms = _forms(mine, yours)
        left.append((name, forms[0]))
        right.append((name, forms[1]))
    return partial(_members, parts=tuple(left)), partial(_members, parts=tuple(right))


def _as_entries(values: pl.Expr, *, form: _Form, dtype: pl.List) -> pl.Expr:
    """Form a map's values as the list of its entries, each a struct of a key and a value."""
    return form(values.cast(dtype))


def _of_entries(form: _Form, dtype: pl.List | None) -> _Form:
    """Return a form that reads a map as the list type `dtype` first, or `form` for no map."""
    return form if dtype is None else partial(_as_entries, form=form, dtype=dtype)


def _forms(source: pl.DataType, target: pl.DataType) -> _Forms:
    """Return the forms the values of two types compare in, at any depth.

    A list or an array pairs with either, value by value, and a struct with
    a struct, field by field. A map is the list of its entries, each a struct
    of a key and a value, as a Polars before 2.0 reads one. A value inside
    follows the rules a column of its type follows. Any other pair of shapes,
    such as a list against a number, has no conversion.
    """
    if source == target:
        return _same, _same
    ours, theirs = entries_type(source), entries_type(target)
    if ours is not None or theirs is not None:
        inner = _forms(ours or source, theirs or target)
        return _of_entries(inner[0], ours), _of_entries(inner[1], theirs)
    sequences = (pl.List, pl.Array)
    if isinstance(source, sequences) and isinstance(target, sequences):
        inner = _forms(_member(source.inner), _member(target.inner))
        return (
            partial(_each, form=inner[0], array=isinstance(source, pl.Array)),
            partial(_each, form=inner[1], array=isinstance(target, pl.Array)),
        )
    if isinstance(source, pl.Struct) and isinstance(target, pl.Struct):
        return _struct_forms(source, target)
    if source.is_nested() or target.is_nested():
        return _APART
    return _scalar_forms(source, target)


def nested_match(src: pl.Expr, tgt: pl.Expr, dtype: pl.DataType, tgt_dtype: pl.DataType) -> pl.Expr:
    """Match two columns of different types, one of them a list, an array, a struct, or a map.

    Polars converts a list or a struct whole, by its own casts: it refuses a
    list of text as a list of dates, and reads a list of decimals as floats
    with digits a float does not write. So each side is formed value by
    value, and the two forms are equal where every value inside matches by
    the rule a column of its type follows: numbers by exact value, text
    against a timestamp as its ISO 8601 form, and any other pair through a
    conversion that loses nothing. Two missing values inside match, as they
    do in two columns of one nested type. Where two types inside have no
    conversion between them, such as a list against a number, a value
    matches nothing.

    Returns:
        pl.Expr: Whether each pair matches, which is null where a side is
            missing.
    """
    forms = _forms(dtype, tgt_dtype)
    return pl.when(src.is_not_null() & tgt.is_not_null()).then(forms[0](src) == forms[1](tgt))


def _size(values: pl.Expr, dtype: pl.DataType) -> tuple[pl.Expr, pl.Expr]:
    """Split integers into whether each is below zero, and how far it is from zero.

    A UInt128 holds how far any integer is from zero, the least Int128
    included, whose own `abs` wraps. A negative `n` is `-1 - n`, plus one, from
    zero, and neither step wraps.
    """
    if dtype.is_unsigned_integer():
        return pl.lit(False), values.cast(pl.UInt128)
    wide = values.cast(pl.Int128)
    below = wide < 0
    size = (
        pl.when(below)
        .then((-1 - wide).cast(pl.UInt128, strict=False) + 1)
        .otherwise(wide.cast(pl.UInt128, strict=False))
    )
    return below, size


def _integer_gap(src: pl.Expr, tgt: pl.Expr, dtype: pl.DataType, tgt_dtype: pl.DataType) -> pl.Expr:
    """Measure how far apart two integers are, as a Float64, with no subtraction that wraps.

    Polars wraps an integer subtraction past its type, so `0 - (-2**127)` as
    Int128 is `-2**127`, which is within any tolerance. An Int128 holds the
    difference of any two integers of at most 64 bits. Beside a 128-bit
    integer, two integers on one side of zero are apart by the larger size
    less the smaller, which a UInt128 holds exactly. Two on either side of
    zero are apart by the sum of their sizes. That sum wraps only past
    `2**128`, where it comes out below its own first term, and is then taken
    in floats, which hold a sum of that size to 16 digits.
    """
    if not isinstance(dtype, _WIDE_INTEGERS) and not isinstance(tgt_dtype, _WIDE_INTEGERS):
        src, tgt = src.cast(pl.Int128), tgt.cast(pl.Int128)
        # Subtract the smaller value from the larger, so the difference is never negative.
        return pl.when(tgt >= src).then(tgt - src).otherwise(src - tgt).cast(pl.Float64)
    src_below, src_size = _size(src, dtype)
    tgt_below, tgt_size = _size(tgt, tgt_dtype)
    between = pl.when(tgt_size >= src_size).then(tgt_size - src_size).otherwise(src_size - tgt_size)
    across = src_size + tgt_size
    return (
        pl.when(src_below == tgt_below)
        .then(between.cast(pl.Float64))
        .when(across >= src_size)
        .then(across.cast(pl.Float64))
        .otherwise(src_size.cast(pl.Float64) + tgt_size.cast(pl.Float64))
    )


def tolerance_match(
    src: pl.Expr,
    tgt: pl.Expr,
    rule: EffectiveRule,
    dtype: pl.DataType,
    tgt_dtype: pl.DataType,
) -> pl.Expr:
    """Match two numeric values within a rule's absolute and relative tolerance.

    Two integers are measured by `_integer_gap`, whatever their types. So is
    a 128-bit integer of 39 digits beside a decimal, against the decimal's
    whole number: no decimal holds such an integer, the two are at least
    `9e37` apart unless the decimal has no digit after the point, and a
    Float64 tells no fraction at that size.
    """
    # An integer's own `abs` wraps at its minimum: `abs(-128)` on Int8 is -128.
    magnitude = src.cast(pl.Float64).abs() if dtype.is_integer() else src.abs()
    threshold = rule["abs_tol"] + (rule["rel_tol"] * magnitude)
    if dtype.is_integer() and tgt_dtype.is_integer():
        # Two equal integers are no way apart, which is within every tolerance.
        return _integer_gap(src, tgt, dtype, tgt_dtype) <= threshold
    # Floats round on read and on subtraction, so a difference written at the tolerance
    # can land just past it. Integers and decimals subtract exactly.
    if dtype.is_float() or tgt_dtype.is_float():
        threshold = threshold + ROUNDING_SLACK * (threshold + magnitude)
    beside_src = _beside_decimal(src, dtype, tgt_dtype)
    beside_tgt = _beside_decimal(tgt, tgt_dtype, dtype)
    # Subtract the smaller value from the larger: `tgt - src` on unsigned
    # columns wraps below zero instead of going negative.
    abs_diff = (
        pl.when(beside_tgt >= beside_src)
        .then(beside_tgt - beside_src)
        .otherwise(beside_src - beside_tgt)
    )
    within = abs_diff <= threshold
    if isinstance(dtype, _WIDE_INTEGERS) and tgt_dtype.is_decimal():
        past = src.is_not_null() & beside_src.is_null()
        gap = _integer_gap(src, tgt.cast(pl.Int128), dtype, pl.Int128())
        within = pl.when(past).then(gap <= threshold).otherwise(within)
    elif isinstance(tgt_dtype, _WIDE_INTEGERS) and dtype.is_decimal():
        past = tgt.is_not_null() & beside_tgt.is_null()
        gap = _integer_gap(src.cast(pl.Int128), tgt, pl.Int128(), tgt_dtype)
        within = pl.when(past).then(gap <= threshold).otherwise(within)
    if dtype.is_float():
        # `0 * inf` is NaN, and Polars sorts NaN above every number, so a
        # non-finite source must never reach the allowance.
        within = within & src.is_finite()
    # Equality matches outright, so NaN meets NaN and an infinity meets itself.
    return (beside_src == beside_tgt) | within


def pairable(source: pl.DataType, target: pl.DataType) -> bool:
    """Whether a join pairs rows on keys of these two types: one type, two integers, or two floats."""
    if source.is_integer() and target.is_integer():
        return True
    if source.is_float() and target.is_float():
        return True
    return source == target


def _fuzzy_measures() -> ModuleType:
    """Return rapidfuzz's distance module, or explain how to install it."""
    if rapidfuzz_distance is None:
        raise ConfigError(
            missing_extra(
                "fuzzy",
                "Comparing text locally under max_levenshtein_distance or "
                "min_jaro_winkler_similarity",
            )
        )
    return rapidfuzz_distance


def similarity_test(rule: EffectiveRule) -> Callable[[str, str], bool] | None:
    """Build the test a differing text pair must pass to match at stage 8."""
    limit = rule["max_levenshtein_distance"]
    if limit is not None:
        distance = _fuzzy_measures().Levenshtein.distance
        # Past `score_cutoff` rapidfuzz stops counting and reports limit + 1.
        return lambda left, right: bool(distance(left, right, score_cutoff=limit) <= limit)
    floor = rule["min_jaro_winkler_similarity"]
    if floor is not None:
        similarity = _fuzzy_measures().JaroWinkler.similarity
        # Below `score_cutoff` rapidfuzz reports a similarity of 0.
        return lambda left, right: bool(similarity(left, right, score_cutoff=floor) >= floor)
    return None


def null_equality(match: pl.Expr, src: pl.Expr, tgt: pl.Expr, rule: EffectiveRule) -> pl.Expr:
    """Apply stage 9: two nulls match under `treat_null`, and any other null does not."""
    if rule["treat_null"]:
        return (match | (src.is_null() & tgt.is_null())).fill_null(False)
    return match.fill_null(False)


def _score_differing_pairs(pairs: pl.Series, *, test: Callable[[str, str], bool]) -> pl.Series:
    """Mark the pairs that still differ after normalization but pass `test`."""
    differing = (
        pairs.struct.unnest()
        .with_row_index("row")
        .filter((pl.col("source") != pl.col("target")).fill_null(False))
    )
    hits = [row for row, source, target in differing.iter_rows() if test(source, target)]
    return pl.repeat(False, len(pairs), dtype=pl.Boolean, eager=True).scatter(hits, True)


def similarity_expr(src: pl.Expr, tgt: pl.Expr, test: Callable[[str, str], bool]) -> pl.Expr:
    """Evaluate a similarity test over two aligned text columns, lazily."""
    return pl.struct(src.alias("source"), tgt.alias("target")).map_batches(
        partial(_score_differing_pairs, test=test),
        return_dtype=pl.Boolean,
        is_elementwise=True,
    )
