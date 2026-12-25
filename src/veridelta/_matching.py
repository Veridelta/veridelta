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
from typing import Final

import polars as pl

from veridelta._resolution import EffectiveRule, cast_expr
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


def _same_shape(dtype: pl.DataType, target: pl.DataType) -> bool:
    """Whether two types are both sequences, a list or an array each, or both structs."""
    sequences = (pl.List, pl.Array)
    if isinstance(dtype, sequences) and isinstance(target, sequences):
        return True
    return dtype.base_type() == target.base_type()


def _converts(dtype: pl.DataType, target: pl.DataType) -> bool:
    """Whether Polars has a conversion from `dtype` to `target`, whatever the values.

    Polars refuses a pair it cannot convert, such as a time into a timestamp,
    only once a value reaches the cast, which in a run is mid-comparison. So
    one value of `dtype` is converted here, before any row is read. A list,
    an array, or a struct converts only to its own shape, which the run then
    tries: before 2.0, Polars refuses a list against text or a number even
    in a cast that is not strict. A type with no value to try, such as an
    object, is left for the run to find out.
    """
    if dtype.is_nested() or target.is_nested():
        return _same_shape(dtype, target)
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


def exact_match(src: pl.Expr, tgt: pl.Expr, dtype: pl.DataType, tgt_dtype: pl.DataType) -> pl.Expr:
    """Match two numeric columns of different types on equal values, exactly.

    Polars compares an integer or a decimal with a float as two floats, and a
    float holds every integer only up to 2**53, so `9007199254740993` would
    equal `9007199254740992.0`. The integer must also come back unchanged from
    a trip through Float64, and a decimal must be the number the float writes.
    Before 2.0, Polars compared a signed integer with an unsigned one as floats
    too, so two integer types compare as Int128, where a value past its range
    becomes null.
    """
    if dtype.is_integer() and tgt_dtype.is_integer():
        return src.cast(pl.Int128, strict=False) == tgt.cast(pl.Int128, strict=False)
    if (dtype.is_integer() or dtype.is_decimal()) and tgt_dtype.is_float():
        return _holds(src, dtype, tgt, tgt_dtype)
    if dtype.is_float() and (tgt_dtype.is_integer() or tgt_dtype.is_decimal()):
        return _holds(tgt, tgt_dtype, src, dtype)
    return src == tgt


def tolerance_match(
    src: pl.Expr,
    tgt: pl.Expr,
    rule: EffectiveRule,
    dtype: pl.DataType,
    tgt_dtype: pl.DataType,
) -> pl.Expr:
    """Match two numeric values within a rule's absolute and relative tolerance."""
    magnitude = src.abs()
    if dtype.is_integer():
        if tgt_dtype.is_integer():
            src = src.cast(pl.Int128)
            tgt = tgt.cast(pl.Int128)
            magnitude = src.abs()
        else:
            # An integer's own `abs` wraps at its minimum: `abs(-128)` on Int8 is -128.
            magnitude = src.cast(pl.Float64).abs()
    # Subtract the smaller value from the larger: `tgt - src` on unsigned
    # columns wraps below zero instead of going negative.
    abs_diff = pl.when(tgt >= src).then(tgt - src).otherwise(src - tgt)
    threshold = rule["abs_tol"] + (rule["rel_tol"] * magnitude)
    # Floats round on read and on subtraction, so a difference written at the tolerance
    # can land just past it. Integers and decimals subtract exactly.
    if dtype.is_float() or tgt_dtype.is_float():
        threshold = threshold + ROUNDING_SLACK * (threshold + magnitude)
    within = abs_diff <= threshold
    if dtype.is_float():
        # `0 * inf` is NaN, and Polars sorts NaN above every number, so a
        # non-finite source must never reach the allowance.
        within = within & src.is_finite()
    # Equality matches outright, so NaN meets NaN and an infinity meets itself.
    return (src == tgt) | within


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
