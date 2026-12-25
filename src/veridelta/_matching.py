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


def _converts(dtype: pl.DataType, target: pl.DataType) -> bool:
    """Whether Polars has a conversion from `dtype` to `target`, whatever the values.

    Polars refuses a pair it cannot convert, such as a time into a timestamp,
    only once a value reaches the cast, which in a run is mid-comparison. So
    one value of `dtype` is converted here, before any row is read. A type
    with no value to try, such as a list, is left for the run to find out.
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
    return converted, cast_expr(converted, dtype, tgt_dtype, strict=False) == tgt


def _exact(dtype: pl.DataType) -> bool:
    """Whether a numeric type holds every value it reads exactly: an integer or a decimal."""
    return dtype.is_integer() or dtype.is_decimal()


def _survives_float(expr: pl.Expr, dtype: pl.DataType) -> pl.Expr:
    """Whether an integer or a decimal comes back unchanged from a trip through Float64."""
    return expr.cast(pl.Float64).cast(dtype, strict=False) == expr


def exact_match(src: pl.Expr, tgt: pl.Expr, dtype: pl.DataType, tgt_dtype: pl.DataType) -> pl.Expr:
    """Match two numeric columns of different types on equal values, exactly.

    Polars compares an integer or a decimal with a float as two floats, and a
    float holds every integer only up to 2**53, so `9007199254740993` would
    equal `9007199254740992.0`. The integer or decimal side must also come
    back unchanged from a trip through Float64. Before 2.0, Polars compared a
    signed integer with an unsigned one as floats too, so two integer types
    compare as Int128, where a value past its range becomes null.
    """
    if dtype.is_integer() and tgt_dtype.is_integer():
        return src.cast(pl.Int128, strict=False) == tgt.cast(pl.Int128, strict=False)
    if _exact(dtype) and tgt_dtype.is_float():
        return (src.cast(pl.Float64) == tgt) & _survives_float(src, dtype)
    if dtype.is_float() and _exact(tgt_dtype):
        return (src == tgt.cast(pl.Float64)) & _survives_float(tgt, tgt_dtype)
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
