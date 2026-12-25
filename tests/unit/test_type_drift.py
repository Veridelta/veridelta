# Copyright 2026 The Veridelta Contributors
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for a column whose two sides hold different types.

A conversion counts only when it loses nothing, so each case here runs in both
directions: the verdict must not depend on which side is named the source.
"""

from datetime import date, datetime, time, timedelta
from decimal import Decimal
from fractions import Fraction
from functools import cache

import polars as pl
import pytest

from veridelta._matching import soft_cast
from veridelta._pushdown import refuse_mixed_pushdown_types, resolve_pushdown_rules
from veridelta.engine import DiffEngine
from veridelta.exceptions import ConfigError
from veridelta.models import DiffConfig, DiffRule

pytestmark = [pytest.mark.unit, pytest.mark.fast]


def _changed(source: pl.Series, target: pl.Series, **settings: object) -> int:
    """Count the rows a run reports as changed in one column, paired by position."""
    ids = pl.Series("id", range(len(source)))
    config = DiffConfig.model_validate({"primary_keys": ["id"], **settings})
    result = DiffEngine(
        config,
        pl.DataFrame([ids, source.alias("value")]).lazy(),
        pl.DataFrame([ids, target.alias("value")]).lazy(),
    ).run()
    return result.summary.changed_count


def _both_ways(source: pl.Series, target: pl.Series, **settings: object) -> tuple[int, int]:
    """Count the changed rows with the sides as given, then swapped."""
    return _changed(source, target, **settings), _changed(target, source, **settings)


_needs_maps = pytest.mark.skipif(
    not hasattr(pl, "Map"), reason="Polars has a map type from 2.0, and reads a list before."
)

_NOON = datetime(2026, 1, 1, 12, 30)
_MIDNIGHT = datetime(2026, 1, 2)


class TestLosslessSoftCasts:
    """A value matches through a conversion only when it converts back to itself."""

    @pytest.mark.parametrize(
        ("source", "target", "changed"),
        [
            pytest.param(
                pl.Series([100, None, 250], dtype=pl.Int64),
                pl.Series(["0100", "CORRUPT", "250"]),
                2,
                id="text-that-fails-against-a-null",
            ),
            pytest.param(
                pl.Series([None, None], dtype=pl.Null),
                pl.Series([1500.25, -3.0]),
                2,
                id="all-null-column-against-values",
            ),
            pytest.param(
                pl.Series([date(2026, 1, 1), date(2026, 1, 2)]),
                pl.Series([_NOON, _MIDNIGHT]),
                1,
                id="date-against-a-time-of-day",
            ),
            pytest.param(
                pl.Series([datetime(2026, 1, 1, 10, 30, 0, 123000)] * 2, dtype=pl.Datetime("ms")),
                pl.Series(
                    [
                        datetime(2026, 1, 1, 10, 30, 0, 123456),
                        datetime(2026, 1, 1, 10, 30, 0, 123000),
                    ],
                    dtype=pl.Datetime("us"),
                ),
                1,
                id="milliseconds-against-microseconds",
            ),
            pytest.param(
                pl.Series([123, 10]), pl.Series(["00123", "10"]), 1, id="integer-against-padding"
            ),
            pytest.param(
                pl.Series([True, True, False]), pl.Series([5, 1, 0]), 1, id="boolean-against-five"
            ),
            pytest.param(
                pl.Series([100.0, float("nan"), float("inf"), None]),
                pl.Series(["1e2", "NaN", "inf", "garbage"]),
                2,
                id="float-against-another-spelling",
            ),
            pytest.param(
                pl.Series([None, "a"], dtype=pl.Enum(["a", "b"])),
                pl.Series(["z", "a"]),
                1,
                id="text-outside-an-enum",
            ),
            pytest.param(
                pl.Series([0.0, -0.0, 0.0, -0.0]),
                pl.Series(["-0.0", "0.0", "0.0", "-0.0"]),
                2,
                id="zero-against-the-other-zero-as-text",
            ),
            pytest.param(
                pl.Series([-0.0, 0.0]),
                pl.Series([False, False]),
                1,
                id="the-other-zero-against-a-boolean",
            ),
            pytest.param(
                pl.Series([0.0, 1.5], dtype=pl.Float32),
                pl.Series(["-0.0", "1.5"]),
                1,
                id="narrow-zero-against-the-other-zero-as-text",
            ),
            pytest.param(
                pl.Series(["abc", "é", "x"]),
                pl.Series([b"abc", "é".encode(), b"\xff"], dtype=pl.Binary),
                1,
                id="text-against-bytes-that-are-no-text",
            ),
        ],
    )
    def test_a_lossy_conversion_is_a_mismatch_in_both_directions(
        self, source: pl.Series, target: pl.Series, changed: int
    ) -> None:
        """Ensure a value that fails to convert, or loses something, differs whichever side holds it."""
        assert _both_ways(source, target) == (changed, changed)

    @pytest.mark.parametrize(
        ("source", "target"),
        [
            pytest.param(pl.Series([10, -7]), pl.Series(["10", "-7"]), id="integer-as-text"),
            pytest.param(pl.Series([10.5]), pl.Series(["10.5"]), id="float-as-text"),
            pytest.param(pl.Series([date(2026, 1, 2)]), pl.Series([_MIDNIGHT]), id="midnight"),
            pytest.param(
                pl.Series([date(2026, 1, 2)]), pl.Series(["2026-01-02"]), id="date-as-text"
            ),
            pytest.param(
                pl.Series(["a", None], dtype=pl.Categorical),
                pl.Series(["a", None], dtype=pl.String),
                id="categorical-as-text",
            ),
            pytest.param(
                pl.Series([None], dtype=pl.Null), pl.Series([None], dtype=pl.Int64), id="nulls"
            ),
        ],
    )
    def test_a_conversion_that_loses_nothing_still_matches(
        self, source: pl.Series, target: pl.Series
    ) -> None:
        """Ensure equal values stored as two types match in both directions."""
        assert _both_ways(source, target) == (0, 0)

    @pytest.mark.parametrize(
        ("stamps", "text"),
        [
            pytest.param(
                pl.Series([datetime(2026, 1, 5, 10, 30), _MIDNIGHT, None]),
                pl.Series(["2026-01-05T10:30:00", "2026-01-02T00:00:00", None]),
                id="to-the-second",
            ),
            pytest.param(
                pl.Series([datetime(2026, 1, 5, 10, 30), datetime(2026, 1, 5, 10, 30, 0, 500000)]),
                pl.Series(["2026-01-05T10:30:00.000000", "2026-01-05T10:30:00.500000"]),
                id="as-polars-writes-a-csv-file",
            ),
            pytest.param(
                pl.Series([datetime(2026, 1, 5, 10, 30, 0, 500000)] * 2),
                pl.Series(["2026-01-05T10:30:00.5", "2026-01-05T10:30:00.50000000"]),
                id="with-a-fraction-of-any-width",
            ),
            pytest.param(
                pl.Series([datetime(2026, 1, 5, 10, 30, 0, 123000)], dtype=pl.Datetime("ms")),
                pl.Series(["2026-01-05T10:30:00.123"]),
                id="in-milliseconds",
            ),
            pytest.param(
                pl.Series([datetime(999, 1, 5), datetime(9999, 12, 31, 23, 59, 59)]),
                pl.Series(["0999-01-05T00:00:00", "9999-12-31T23:59:59"]),
                id="in-a-far-year",
            ),
            pytest.param(
                pl.Series([datetime(2026, 1, 5, 10, 30), datetime(2026, 1, 5, 10, 30, 0, 500000)]),
                pl.Series(["2026-01-05 10:30:00", "2026-01-05 10:30:00.5"]),
                id="with-a-space-as-pandas-and-a-database-write-it",
            ),
            pytest.param(
                pl.Series([datetime(2026, 1, 5, 10, 30), datetime(2026, 1, 5, 10, 30, 0, 500000)]),
                pl.Series(["2026-01-05 10:30:00.000000", "2026-01-05 10:30:00.500000"]),
                id="as-polars-casts-one-to-text",
            ),
        ],
    )
    def test_text_matches_the_timestamp_it_writes_out(
        self, stamps: pl.Series, text: pl.Series
    ) -> None:
        """Ensure ISO 8601 text matches a stored timestamp, whichever side holds the text.

        A `T` or a space parts the date from the time, and a fraction's
        trailing zeros say nothing. A Parquet file once failed against its own
        CSV export on every row.
        """
        assert _both_ways(stamps, text) == (0, 0)

    @pytest.mark.parametrize(
        "text",
        [
            pytest.param("2026-01-05  10:30:00.123456", id="two-spaces"),
            pytest.param("2026-01-05t10:30:00.123456", id="a-small-t"),
            pytest.param("2026-01-05 10:30:00.123456Z", id="a-zone"),
            pytest.param("2026-01-05T10:30:00.1234567", id="a-digit-the-timestamp-does-not-hold"),
            pytest.param("2026-1-5T10:30:00.123456", id="no-padding"),
            pytest.param("2026-01-05T10:30:00.", id="a-point-and-no-fraction"),
            pytest.param("2026-01-05T10:30:00.123456.0", id="a-second-fraction"),
            pytest.param("2026-01-05T10:30:00.123456.000", id="a-second-fraction-of-zeros"),
            pytest.param("2026-01-05T10:30.0:00.123456", id="a-fraction-of-the-minutes"),
            pytest.param("2026-01-05T10:30:01.123456", id="another-second"),
            pytest.param("2026-01-05T10:30", id="no-seconds"),
            pytest.param("yesterday", id="no-timestamp"),
        ],
    )
    def test_text_that_writes_a_timestamp_another_way_differs(self, text: str) -> None:
        """Ensure text that is not the timestamp's own ISO 8601 form differs, in both directions."""
        stamps = pl.Series([datetime(2026, 1, 5, 10, 30, 0, 123456)])

        assert _both_ways(stamps, pl.Series([text])) == (1, 1)

    @pytest.mark.parametrize("text", ["2026-01-05 10:30:00.0.0", "2026-01-05 10:30:00.5.0"])
    def test_a_second_point_is_no_fraction_of_a_whole_second(self, text: str) -> None:
        """Ensure `.0` after a fraction is not dropped as the zeros of the fraction are.

        `10:30:00.5.0` once matched the timestamp `10:30:00.5`.
        """
        stamps = pl.Series([datetime(2026, 1, 5, 10, 30, 0, 500000 if ".5." in text else 0)])

        assert _both_ways(stamps, pl.Series([text])) == (1, 1)

    @pytest.mark.parametrize(
        "text",
        [
            pytest.param(["10:30:00", "23:59:59.5", None], id="to-the-second"),
            pytest.param(
                ["10:30:00.000000000", "23:59:59.500000000", None], id="as-polars-writes-a-csv"
            ),
            pytest.param(["10:30:00.0", "23:59:59.50", None], id="with-a-fraction-of-any-width"),
        ],
    )
    def test_text_matches_the_time_of_day_it_writes_out(self, text: list[str | None]) -> None:
        """Ensure ISO 8601 text matches a stored time of day, whichever side holds the text.

        Polars reads no time of day from text since 2.0, so a Parquet file
        failed against its own CSV export on every row, and no rule helped.
        """
        times = pl.Series([time(10, 30), time(23, 59, 59, 500000), None])

        assert _both_ways(times, pl.Series(text, dtype=pl.String)) == (0, 0)

    @pytest.mark.parametrize(
        "text",
        [
            pytest.param("10:30", id="no-seconds"),
            pytest.param("10:30:00.5.0", id="a-second-fraction"),
            pytest.param("10:30:01", id="another-second"),
            pytest.param("10:30:00.5000000001", id="a-digit-the-time-does-not-hold"),
            pytest.param("1970-01-01T10:30:00.5", id="a-timestamp"),
            pytest.param("T10:30:00.5", id="a-t"),
            pytest.param("half past ten", id="no-time"),
        ],
    )
    def test_text_that_writes_a_time_of_day_another_way_differs(self, text: str) -> None:
        """Ensure text that is not the time's own ISO 8601 form differs, in both directions."""
        times = pl.Series([time(10, 30, 0, 500000)])

        assert _both_ways(times, pl.Series([text])) == (1, 1)

    @pytest.mark.parametrize(
        ("nested", "other"),
        [
            pytest.param(pl.Series([[1, 2]]), pl.Series(["[1, 2]"]), id="list-against-text"),
            pytest.param(pl.Series([[1, 2]]), pl.Series([1]), id="list-against-integer"),
            pytest.param(
                pl.Series([[1, 2]], dtype=pl.Array(pl.Int64, 2)),
                pl.Series(["[1, 2]"]),
                id="array-against-text",
            ),
            pytest.param(pl.Series([{"a": 1}]), pl.Series(["{1}"]), id="struct-against-text"),
            pytest.param(pl.Series([[1, 2]]), pl.Series([{"a": 1}]), id="list-against-struct"),
        ],
    )
    def test_a_list_or_a_struct_against_another_shape_differs_instead_of_failing(
        self, nested: pl.Series, other: pl.Series
    ) -> None:
        """Ensure a nested value against a flat one reports its row, on every Polars.

        Before 2.0, Polars refuses a list against text or a number even in a
        cast that is not strict, so the run ended in an unexpected error.
        """
        assert _both_ways(nested, other) == (1, 1)

    def test_a_list_against_a_list_of_lists_fails_a_row_that_holds_a_value_inside(self) -> None:
        """Ensure two lists whose values hold two shapes pair as lists, value by value.

        Two empty lists match, and so do two lists of as many missing
        values. A value against a list inside fails, as does another length.
        """
        flat = pl.Series([[], [None], [None, None], None, [None], [1], []], dtype=pl.List(pl.Int32))
        nested = pl.Series(
            [[], [None], [None, None], None, [None, None], [[1]], [[]]],
            dtype=pl.List(pl.List(pl.Int32)),
        )

        assert _both_ways(flat, nested) == (3, 3)
        assert _both_ways(flat.head(4), nested.head(4)) == (0, 0)

    def test_a_list_still_matches_an_array_of_the_same_values(self) -> None:
        """Ensure the two sequence types still convert, so equal values match."""
        lists = pl.Series([[1, 2], [3, 4]])
        arrays = pl.Series([[1, 2], [3, 5]], dtype=pl.Array(pl.Int64, 2))

        assert _both_ways(lists, arrays) == (1, 1)

    @pytest.mark.parametrize("text", ["20", "20.00", "2e1"])
    def test_text_that_writes_a_float_another_way_differs(self, text: str) -> None:
        """Ensure text matches a float only as the float writes itself: `20.0`, and not `20`.

        The float read from `20` is written `20.0`, which is other text, as
        `0010` is other text than the integer `10`. A CSV file is spared this
        against a column of text, where its own column is read as text.
        """
        assert _both_ways(pl.Series([20.0]), pl.Series(["20.0"])) == (0, 0)
        assert _both_ways(pl.Series([20.0]), pl.Series([text])) == (1, 1)

    def test_text_never_matches_a_timestamp_with_a_zone(self) -> None:
        """Ensure text, which names no zone, is not read in the zone the other side carries."""
        text = pl.Series(["2026-01-05T10:30:00"])

        assert _both_ways(_zoned(datetime(2026, 1, 5, 10, 30)), text) == (1, 1)
        assert _both_ways(_zoned(datetime(2026, 1, 5, 10, 30), "UTC"), text) == (1, 1)

    def test_two_nulls_differ_when_null_equality_is_off(self) -> None:
        """Ensure a NULL on both sides of a converted column follows `treat_null_as_equal`."""
        source = pl.Series([None, 1], dtype=pl.Int64)
        target = pl.Series([None, "1"], dtype=pl.String)

        assert _both_ways(source, target, default_treat_null_as_equal=False) == (1, 1)

    @pytest.mark.parametrize(
        ("source", "target"),
        [
            pytest.param(
                pl.Series([time(10, 0)]), pl.Series([datetime(1999, 5, 5, 10)]), id="time"
            ),
            pytest.param(pl.Series([True]), pl.Series(["true"]), id="boolean-against-text"),
            pytest.param(
                pl.Series(["a"], dtype=pl.Enum(["a"])), pl.Series([timedelta(0)]), id="enum"
            ),
        ],
    )
    def test_two_types_polars_cannot_convert_differ_instead_of_failing(
        self, source: pl.Series, target: pl.Series
    ) -> None:
        """Ensure a pair with no conversion one way reports its values instead of a Polars error."""
        assert _both_ways(source, target) == (1, 1)

    def test_two_types_polars_cannot_convert_still_match_on_nulls(self) -> None:
        """Ensure a NULL on both sides matches where no value could convert."""
        source = pl.Series([None, time(10, 0)], dtype=pl.Time)
        target = pl.Series([None, _NOON], dtype=pl.Datetime("us"))

        assert _both_ways(source, target) == (1, 1)

    def test_a_type_with_no_value_to_try_is_left_to_the_run(self) -> None:
        """Ensure an enum of no categories, which holds only NULL, is converted without a trial."""
        assert soft_cast(pl.col("value"), pl.Enum([]), pl.String()) is not None

    def test_a_tolerance_measures_the_converted_value(self) -> None:
        """Ensure a text number within the tolerance matches, and text that is no number differs."""
        source = pl.Series([10, 10, 10])
        target = pl.Series(["12", "20", "ten"])

        assert _changed(source, target, default_absolute_tolerance=3.0) == 2

    def test_a_similarity_limit_still_scores_text_against_bytes(self) -> None:
        """Ensure text within the limit of the text the bytes hold matches, as before."""
        rules = [DiffRule(column_names=["value"], max_levenshtein_distance=1)]

        assert _changed(pl.Series(["abc", "abc"]), pl.Series([b"abd", b"xyz"]), rules=rules) == 1

    def test_strict_types_still_fails_every_value(self) -> None:
        """Ensure `strict_types` reports a pair of types whatever the values."""
        assert _both_ways(pl.Series([10]), pl.Series(["10"]), strict_types=True) == (1, 1)


_AMOUNTS = ("1234.56", "19.99", "0.07", "1.1", "123456.78", "99999999.99", "1234567.891", "-3")
"""Amounts a float holds, which the Spark and Hive default `decimal(38,18)` pads with zeros."""


_DAY = date(2026, 1, 5)
_STAMP = datetime(2026, 1, 5, 10, 30, 0, 500000)

_PLAIN: dict[str, pl.Series] = {
    "int64": pl.Series([1, 0, -5, 9007199254740993, None, 300, 2**62, 2**63 - 1], dtype=pl.Int64),
    "int8": pl.Series([1, 0, -5, 127, None, 44, 7], dtype=pl.Int8),
    "uint64": pl.Series(
        [1, 0, 5, 2**63 + 1, None, 300, 2**62, 9007199254740992, 2**63], dtype=pl.UInt64
    ),
    "int128": pl.Series([1, 0, -5, 2**127 - 1, None, 300, 2**64], dtype=pl.Int128),
    "uint128": pl.Series([1, 0, 5, 2**127 + 5, None, 300, 2**63], dtype=pl.UInt128),
    "float64": pl.Series(
        [1.0, -0.0, -5.0, 9007199254740992.0, None, 300.5, float("nan"), 0.1], dtype=pl.Float64
    ),
    "float32": pl.Series([1.0, 0.0, 0.1, 1.1, None, 300.5, float("inf")], dtype=pl.Float32),
    "decimal-2": pl.Series(
        [Decimal(text) for text in ("1.00", "0.00", "0.10", "1.10")]
        + [None, Decimal("300.50"), Decimal("7.00")],
        dtype=pl.Decimal(10, 2),
    ),
    "decimal-18": pl.Series(
        [Decimal(text) for text in ("1", "0", "0.1", "1.100000000000000128")]
        + [None, Decimal("300.5"), Decimal("0.1234567890123456789")],
        dtype=pl.Decimal(38, 18),
    ),
    "numbers-as-text": pl.Series(["1", "0", "-5", "01", None, "300.5", "x"]),
    "floats-as-text": pl.Series(["1.0", "-0.0", "0.1", "1.10", None, "300.5", "NaN"]),
    "booleans-as-text": pl.Series(["true", "false", "True", "1", None, "0", "x"]),
    "boolean": pl.Series([True, False, True, True, None, False, True]),
    "date": pl.Series([_DAY, date(2026, 1, 6), date(1970, 1, 1), _DAY, None, _DAY, _DAY]),
    "dates-as-text": pl.Series(
        ["2026-01-05", "2026-1-6", "1970-01-01", "05/01/2026", None, "2026-01-05T00:00:00", "x"]
    ),
    "timestamp": pl.Series(
        [datetime(2026, 1, 5), _STAMP, datetime(1970, 1, 1), _STAMP, None, _STAMP, _STAMP],
        dtype=pl.Datetime("us"),
    ),
    "timestamp-ms": pl.Series(
        [datetime(2026, 1, 5), _STAMP, datetime(1970, 1, 1), _STAMP, None, _STAMP, _STAMP],
        dtype=pl.Datetime("ms"),
    ),
    "timestamps-as-text": pl.Series(
        [
            "2026-01-05T00:00:00",
            "2026-01-05 10:30:00.500",
            "1970-01-01",
            "2026-01-05T10:30:00.5",
            None,
            "2026-01-05T10:30",
            "2026-01-05 10:30:00.5.0",
        ]
    ),
    "timestamp-utc": pl.Series(
        [datetime(2026, 1, 5), _STAMP, datetime(1970, 1, 1), _STAMP, None, _STAMP, _STAMP],
        dtype=pl.Datetime("us", "UTC"),
    ),
    "timestamp-paris": pl.Series(
        [datetime(2026, 1, 5, 1), _STAMP, datetime(1970, 1, 1, 1), _STAMP, None, _STAMP, _STAMP],
        dtype=pl.Datetime("us"),
    ).dt.replace_time_zone("Europe/Paris"),
    "time": pl.Series(
        [time(0), time(10, 30), time(10, 30, 0, 500000), time(23, 59, 59), None, time(1), time(2)]
    ),
    "times-as-text": pl.Series(
        ["00:00:00", "10:30", "10:30:00.500", "23:59:59.000000000", None, "01:00:00.0.0", "x"]
    ),
    "duration": pl.Series([timedelta(days) for days in range(4)] + [None, timedelta(5)] * 2)[:7],
    "bytes": pl.Series([b"1", b"0", b"-5", b"\xff", None, b"300.5", b"x"]),
    "categories": pl.Series(["1", "0", "-5", "01", None, "300.5", "x"], dtype=pl.Categorical),
    "enum": pl.Series(
        ["1", "0", "-5", "01", None, "1", "0"], dtype=pl.Enum(["1", "0", "-5", "01"])
    ),
    "no-type": pl.Series([None] * 7, dtype=pl.Null),
}
"""Values of each plain type, with a missing one fifth, to compare with each other type's.

They hold the numbers that tell one rule from another: `9007199254740993` beside
`9007199254740992`, which are one float, `2**63 - 1` beside `2**63`, which no signed
64-bit integer tells apart, `0.1` as a 32-bit and as a 64-bit float, and an integer
of 39 digits, which no decimal holds.
"""


def _one_item(values: pl.Expr) -> pl.Expr:
    """Hold each value as the one item of an array."""
    return values.reshape((-1, 1))


_ENTRIES = _one_item(pl.struct(key=pl.lit("k"), value=pl.col("value"))).arr.to_list()
"""Each value as the one entry of a map, as a Polars before 2.0 reads a map: a list of structs."""

_NESTINGS: dict[str, tuple[pl.Expr, pl.Expr]] = {
    "list": (_one_item(pl.col("value")).arr.to_list(), _one_item(pl.col("value")).arr.to_list()),
    "array-against-list": (_one_item(pl.col("value")), _one_item(pl.col("value")).arr.to_list()),
    "struct": (
        pl.struct(held=pl.col("value"), beside=pl.lit("k")),
        pl.struct(beside=pl.lit("k"), held=pl.col("value")),
    ),
    "list-of-structs-of-lists": (
        _one_item(pl.struct(held=_one_item(pl.col("value")).arr.to_list())).arr.to_list(),
        _one_item(pl.struct(held=_one_item(pl.col("value")).arr.to_list())).arr.to_list(),
    ),
}
"""How a value is held on each side: as the one value of a list, of a struct, and deeper."""

if hasattr(pl, "Map"):
    # Polars has a map type from 2.0, and reads a map of a Parquet file or a table as one.
    _NESTINGS["map"] = (_ENTRIES.list.to_map(), _ENTRIES.list.to_map())
    _NESTINGS["map-against-its-entries"] = (_ENTRIES.list.to_map(), _ENTRIES)


_PAIRS = max(len(values) for values in _PLAIN.values()) ** 2
"""The most pairs two plain types' values make, which is the rows of each run of the catalog."""


def _crossed(source: str, target: str) -> tuple[pl.Series, pl.Series]:
    """Pair every value of one plain type with every value of another, a row for each pair.

    Rows of two missing values follow, up to `_PAIRS` rows, so one frame holds every type.
    """
    ours, theirs = _PLAIN[source], _PLAIN[target]
    places = [(mine, yours) for mine in range(len(ours)) for yours in range(len(theirs))]
    padding = _PAIRS - len(places)
    return (
        ours[[mine for mine, _ in places]].extend_constant(None, padding),
        theirs[[yours for _, yours in places]].extend_constant(None, padding),
    )


@cache
def _verdicts(source: str, held: str | None) -> dict[str, tuple[bool, ...] | str]:
    """Compare a type's values with every type's in one run, with a column for each type.

    With `held`, each value is held as that nesting holds it. A run refused
    for one column's timezone is run again without the column.

    Returns:
        dict[str, tuple[bool, ...] | str]: By the other type's name, whether each
            pair of values matches, or `ConfigError` for a pair a run refuses.
            As two columns, two missing values count as a match, as they
            match inside a list or a struct whatever `treat_null_as_equal` says.
    """
    ids = pl.Series("id", range(_PAIRS))
    sides: tuple[list[pl.Series], list[pl.Series]] = ([ids], [ids])
    missing: dict[str, list[bool]] = {}
    for name in _PLAIN:
        ours, theirs = _crossed(source, name)
        missing[name] = (ours.is_null() & theirs.is_null()).to_list()
        if held is not None:
            ours = ours.to_frame("value").select(_NESTINGS[held][0]).to_series()
            theirs = theirs.to_frame("value").select(_NESTINGS[held][1]).to_series()
        sides[0].append(ours.alias(name))
        sides[1].append(theirs.alias(name))
    frames = pl.DataFrame(sides[0]), pl.DataFrame(sides[1])
    verdicts: dict[str, tuple[bool, ...] | str] = {}
    while True:
        compared = [name for name in _PLAIN if name not in verdicts]
        try:
            result = DiffEngine(
                DiffConfig(primary_keys=["id"]),
                frames[0].select("id", *compared).lazy(),
                frames[1].select("id", *compared).lazy(),
            ).run()
        except ConfigError as refused:
            # The refusal opens with the column it refuses, between quotes.
            verdicts[str(refused).split("'")[1]] = "ConfigError"
        else:
            break
    for name in compared:
        changed = set(result.get_mismatches(name)["id"].to_list())
        verdicts[name] = tuple(
            row not in changed or (held is None and both) for row, both in enumerate(missing[name])
        )
    return verdicts


class TestNestedValues:
    """A list, an array, or a struct of two types matches value by value, as two columns do."""

    @pytest.mark.parametrize("held", list(_NESTINGS))
    @pytest.mark.parametrize("source", list(_PLAIN))
    def test_a_value_inside_matches_as_it_matches_in_a_column(self, source: str, held: str) -> None:
        """Ensure every pair of plain types reaches one verdict in a column and inside a nesting.

        Every value of a type is compared with every value of each other
        type, first as two columns, then with each value held in a list, an
        array, a struct, or a map. A missing value inside a list or a struct
        matches a missing value, as it does in two lists of one type. A run
        refused for a timezone on one side only is refused both ways.
        """
        flat, nested = _verdicts(source, None), _verdicts(source, held)
        differing = {
            name: (flat[name], nested[name]) for name in _PLAIN if nested[name] != flat[name]
        }

        assert differing == {}

    @pytest.mark.parametrize(
        ("typed", "text"),
        [
            pytest.param(
                pl.Series([[_DAY], [_DAY, None], []]),
                pl.Series([["2026-01-05"], ["2026-1-5", None], []]),
                id="dates",
            ),
            pytest.param(
                pl.Series([[_STAMP], [_STAMP], [None]]),
                pl.Series([["2026-01-05 10:30:00.500"], ["2026-01-05 10:30:00.5.0"], [None]]),
                id="timestamps",
            ),
            pytest.param(
                pl.Series([[time(10, 30)], [time(10, 30)], []]),
                pl.Series([["10:30:00"], ["10:30"], []]),
                id="times-of-day",
            ),
            pytest.param(
                pl.Series([[], [True], [None]]),
                pl.Series([[], ["true"], [None]], dtype=pl.List(pl.String)),
                id="booleans",
            ),
            pytest.param(
                pl.Series([[_DAY], [_DAY], [None]], dtype=pl.Array(pl.Date, 1)),
                pl.Series([["2026-01-05"], ["05/01/2026"], [None]]),
                id="an-array-of-dates",
            ),
            pytest.param(
                pl.Series([{"on": _DAY, "n": 1}, {"on": _DAY, "n": 2}, {"on": None, "n": 3}]),
                pl.Series(
                    [
                        {"n": 1, "on": "2026-01-05"},
                        {"n": 2, "on": "2026-01-05T00:00:00"},
                        {"n": 3, "on": None},
                    ]
                ),
                id="a-struct-with-a-date",
            ),
            pytest.param(
                pl.Series([[{"at": [_STAMP]}], [{"at": [_STAMP]}], []]),
                pl.Series(
                    [[{"at": ["2026-01-05T10:30:00.5"]}], [{"at": ["2026-01-05T10:30:01"]}], []]
                ),
                id="timestamps-three-deep",
            ),
        ],
    )
    def test_values_inside_match_the_text_that_writes_them(
        self, typed: pl.Series, text: pl.Series
    ) -> None:
        """Ensure a nested column against text of the same shape reports the one row that differs.

        A Parquet file's list of dates is a list of text in the JSON Lines
        file written from it. Polars 2 casts no text to a date, a timestamp,
        or a time, and no release casts text to a boolean, so the cast of
        the whole list ended the run with an unexpected error. A boolean has
        no conversion from text, so there a value matches nothing.
        """
        assert _both_ways(typed, text) == (1, 1)

    @pytest.mark.parametrize(
        ("source", "target"),
        [
            pytest.param(pl.Series([[1, 2], []]), pl.Series([[[1, 2]], []]), id="list-of-lists"),
            pytest.param(
                pl.Series([[{"a": 1}], []]), pl.Series([[[1]], []]), id="structs-against-lists"
            ),
            pytest.param(
                pl.Series([{"a": [1]}, {"a": None}]),
                pl.Series([{"a": 1}, {"a": None}]),
                id="a-field-of-another-shape",
            ),
        ],
    )
    def test_two_shapes_inside_differ_where_a_value_is_held(
        self, source: pl.Series, target: pl.Series
    ) -> None:
        """Ensure a list against a list of lists reports each row that holds a value, and no other."""
        assert _both_ways(source, target) == (1, 1)

    def test_a_decimal_inside_a_list_matches_a_float_by_the_text_each_writes(self) -> None:
        """Ensure a decimal of more digits than a float writes matches no float inside a list.

        Cast whole, Polars 2 reads the float `1.1` as the decimal
        `1.100000000000000128`, so the two matched in a list where they
        differ in a column.
        """
        decimals = pl.Series(
            [[Decimal("1.1")], [Decimal("1.100000000000000128")]],
            dtype=pl.List(pl.Decimal(38, 18)),
        )

        assert _both_ways(decimals, pl.Series([[1.1], [1.1]])) == (1, 1)

    def test_an_integer_inside_a_list_matches_a_float_only_as_that_exact_number(self) -> None:
        """Ensure the float nearest an integer past 2**53 differs from it inside a list too."""
        integers = pl.Series([[1], [9007199254740993]])

        assert _both_ways(integers, pl.Series([[1.0], [9007199254740992.0]])) == (1, 1)

    @pytest.mark.parametrize(
        "other",
        [pl.Int64, pl.UInt64, pl.Int128, pl.Int8],
        ids=["int64", "uint64", "int128", "int8"],
    )
    def test_an_integer_past_every_other_type_matches_no_missing_value_inside(
        self, other: type[pl.DataType]
    ) -> None:
        """Ensure a UInt128 past 2**127 differs from a missing value in a list and in a struct.

        Two integer types compare as Int128, where such a value becomes
        null, and inside a list or a struct two nulls match. So `[2**127 + 5]`
        matched `[null]`, where the two differ as columns.
        """
        past = 2**127 + 5
        lists = pl.Series([[past], [7], [None]], dtype=pl.List(pl.UInt128))
        structs = pl.Series(
            [{"n": past}, {"n": 7}, {"n": None}], dtype=pl.Struct({"n": pl.UInt128})
        )

        assert _both_ways(lists, pl.Series([[None], [7], [None]], dtype=pl.List(other))) == (1, 1)
        assert _both_ways(
            structs,
            pl.Series([{"n": None}, {"n": 7}, {"n": None}], dtype=pl.Struct({"n": other})),
        ) == (1, 1)

    @_needs_maps
    def test_a_map_of_two_value_types_matches_entry_by_entry(self) -> None:
        """Ensure two maps report the one row whose entry differs, whatever type holds the values.

        Polars 2 reads a map of a Parquet file or a table as `Map`. Taken for
        a type with no conversion, two maps of the same entries differed on
        every row that held one, where an older Polars, which reads a list of
        key and value structs, matched them.
        """
        entries = [{"a": 1}, {"b": 2, "c": 3}, None, {}, {"d": 4}]
        other = [{"a": 1}, {"b": 2, "c": 3}, None, {}, {"d": 5}]
        narrow = pl.Series(entries, dtype=pl.Map(pl.String, pl.Int32))

        for dtype in (pl.Int64, pl.Float64, pl.String):
            held = pl.Map(pl.String, dtype)
            assert _both_ways(narrow, narrow.cast(held)) == (0, 0)
            assert _both_ways(narrow, pl.Series(other, dtype=narrow.dtype).cast(held)) == (1, 1)

    @_needs_maps
    def test_a_map_matches_the_list_of_its_entries(self) -> None:
        """Ensure a map compares with a list of key and value structs, as Polars 1 reads a map."""
        maps = pl.Series([{"a": _DAY}, {"b": _DAY, "c": None}], dtype=pl.Map(pl.String, pl.Date))
        lists = pl.Series(
            [
                [{"key": "a", "value": "2026-01-05"}],
                [{"key": "b", "value": "2026-01-05"}, {"key": "x", "value": None}],
            ]
        )

        assert _both_ways(maps, lists) == (1, 1)

    @_needs_maps
    def test_two_maps_whose_entries_are_in_another_order_differ(self) -> None:
        """Ensure the order of a map's entries counts, as it does in two maps of one type."""
        ordered = pl.Series([{"b": 2, "c": 3}], dtype=pl.Map(pl.String, pl.Int32))
        swapped = pl.Series([{"c": 3, "b": 2}], dtype=pl.Map(pl.String, pl.Int32))

        assert _both_ways(ordered, swapped) == (1, 1)
        assert _both_ways(ordered, swapped.cast(pl.Map(pl.String, pl.Int64))) == (1, 1)

    @_needs_maps
    def test_a_map_inside_a_list_or_a_struct_matches_entry_by_entry(self) -> None:
        """Ensure a map is read as its entries at any depth, and against a struct differs."""
        days = pl.Map(pl.String, pl.Date)
        text = pl.Map(pl.String, pl.String)
        held = [{"a": _DAY}]
        written = [{"a": "2026-01-05"}]
        other = [{"a": "2026-01-06"}]

        assert _both_ways(
            pl.Series([held, held, []], dtype=pl.List(days)),
            pl.Series([written, other, []], dtype=pl.List(text)),
        ) == (1, 1)
        assert _both_ways(
            pl.Series([{"m": held[0]}, {"m": held[0]}], dtype=pl.Struct({"m": days})),
            pl.Series([{"m": written[0]}, {"m": other[0]}], dtype=pl.Struct({"m": text})),
        ) == (1, 1)
        assert _both_ways(
            pl.Series([held[0], None], dtype=days), pl.Series([{"a": "2026-01-05"}, None])
        ) == (1, 1)

    def test_a_field_one_struct_lacks_matches_only_a_missing_value(self) -> None:
        """Ensure a struct compares a field the other side lacks as a missing value there."""
        short = pl.Series([{"a": 1}, {"a": 2}])
        long = pl.Series([{"a": 1, "b": None}, {"a": 2, "b": "x"}])

        assert _both_ways(short, long) == (1, 1)

    @pytest.mark.parametrize(("treat_null", "changed"), [(True, 0), (False, 1)])
    def test_a_missing_struct_matches_a_missing_struct_only_under_the_null_setting(
        self, treat_null: bool, changed: int
    ) -> None:
        """Ensure two missing structs of two types follow `treat_null_as_equal`, as two cells do."""
        dates = pl.Series([None], dtype=pl.Struct({"on": pl.Date}))
        text = pl.Series([None], dtype=pl.Struct({"on": pl.String}))

        assert _both_ways(dates, text, default_treat_null_as_equal=treat_null) == (changed, changed)

    def test_a_missing_struct_differs_from_a_struct_of_missing_values(self) -> None:
        """Ensure a struct that is missing is not taken for one whose fields are."""
        missing = pl.Series([[None]], dtype=pl.List(pl.Struct({"on": pl.Date})))
        empty = pl.Series([[{"on": None}]], dtype=pl.List(pl.Struct({"on": pl.String})))

        assert _both_ways(missing, empty) == (1, 1)

    def test_an_empty_list_of_no_type_matches_an_empty_list_of_any_type(self) -> None:
        """Ensure a list field that a JSON Lines file never fills matches the typed column it left.

        Such a field is read as a list of no type. A value on the other side
        differs from it, and an empty list or a missing value does not.
        """
        untyped = pl.Series([[], [None], []], dtype=pl.List(pl.Null))
        dates = pl.Series([[], [None], [_DAY]])
        structs = pl.Series([[], [None], [{"a": 1}]])

        assert _both_ways(untyped, dates) == (1, 1)
        assert _both_ways(untyped, structs) == (1, 1)


_WIDTHS = [pl.Int8, pl.Int64, pl.UInt64, pl.Int128, pl.UInt128]
"""A narrow integer type, the two of 64 bits, and the two of 128, signed and unsigned."""

_WHOLE_NUMBERS = [
    0,
    1,
    -5,
    100,
    -128,
    2**53 + 1,
    2**62,
    2**63 - 1,
    -(2**63),
    2**63,
    2**64 - 1,
    10**37,
    10**38,
    2**126,
    -(2**126),
    2**127 - 1,
    -(2**127),
    2**127,
    2**127 + 5,
    2**128 - 1,
]
"""Integers at the edge of each type, and pairs of them that are `2**127` or more apart."""

_TOLERANCES = [(0.5, 0.0), (1.0, 0.0), (0.0, 0.01), (2.0, 0.5), (0.0, 2.0), (1e39, 0.0)]
"""An absolute and a relative tolerance, from one that forgives a half to one that forgives all."""

_NINES = Decimal(10**38 - 1)
"""The largest decimal of 38 digits, one below the least integer of 39."""

_MINUS_NINES = Decimal(1 - 10**38)
"""The least decimal of 38 digits. Negating `_NINES` would round it to 28 digits."""

_LONG_SCALE = Decimal("9999999999999999999999999999.9999999999")
"""The largest decimal of 38 digits with ten after the point."""


def _fits(number: int, dtype: type[pl.DataType]) -> bool:
    """Say whether an integer type holds a number."""
    bits = int(str(dtype).removeprefix("U").removeprefix("Int"))
    if str(dtype).startswith("U"):
        return 0 <= number < 2**bits
    return -(2 ** (bits - 1)) <= number < 2 ** (bits - 1)


class TestExactNumbers:
    """Two numeric types compare by value, and a float never stands in for a wider number."""

    @pytest.mark.parametrize(
        ("source", "target", "changed"),
        [
            pytest.param(
                pl.Series([2**53 + 1, 2**53, 10]),
                pl.Series([float(2**53), float(2**53), 10.0]),
                1,
                id="integer-past-the-floats",
            ),
            pytest.param(
                pl.Series([1234567890123456789]),
                pl.Series([1234567890123456768.0]),
                1,
                id="rounded-identifier",
            ),
            pytest.param(
                pl.Series([2**63 - 1]), pl.Series([float(2**63)]), 1, id="integer-at-its-maximum"
            ),
            pytest.param(
                pl.Series(
                    [Decimal("0.1"), Decimal("0.1234567890123456789012")], dtype=pl.Decimal(38, 22)
                ),
                pl.Series([0.1, 0.12345678901234568]),
                1,
                id="decimal-past-the-floats",
            ),
            pytest.param(
                pl.Series([Decimal("10.70"), Decimal("0.10")], dtype=pl.Decimal(10, 2)),
                pl.Series([10.7, 0.1]),
                0,
                id="decimal-a-float-holds",
            ),
            pytest.param(
                pl.Series([Decimal(amount) for amount in _AMOUNTS], dtype=pl.Decimal(38, 18)),
                pl.Series([float(amount) for amount in _AMOUNTS]),
                0,
                id="decimal-of-a-large-scale-a-float-holds",
            ),
            pytest.param(
                pl.Series(
                    [Decimal("0.30000000000000004"), Decimal("1.100000000000000089")],
                    dtype=pl.Decimal(38, 18),
                ),
                pl.Series([0.1 + 0.2, 1.1]),
                1,
                id="decimal-with-more-digits-than-the-float-writes",
            ),
            pytest.param(
                pl.Series([Decimal("0.12"), Decimal("0.25")], dtype=pl.Decimal(10, 2)),
                pl.Series([0.12345678901234568, 0.25]),
                1,
                id="float-with-more-digits-than-the-decimal-holds",
            ),
            pytest.param(
                pl.Series([Decimal("0.10"), Decimal("0.10")], dtype=pl.Decimal(10, 2)),
                pl.Series([0.1, 0.1000001], dtype=pl.Float32),
                1,
                id="decimal-against-a-narrow-float",
            ),
            pytest.param(
                pl.Series([Decimal(0), Decimal(1)], dtype=pl.Decimal(10, 2)),
                pl.Series([-0.0, float("nan")]),
                1,
                id="decimal-against-a-float-that-is-no-number",
            ),
            pytest.param(
                pl.Series([16777217, 5], dtype=pl.Int32),
                pl.Series([16777216.0, 5.0], dtype=pl.Float32),
                1,
                id="integer-past-the-narrow-floats",
            ),
            pytest.param(
                pl.Series([2**53 + 1, 7], dtype=pl.Int64),
                pl.Series([2**53, 7], dtype=pl.UInt64),
                1,
                id="signed-against-unsigned",
            ),
            pytest.param(
                pl.Series([-1], dtype=pl.Int64),
                pl.Series([2**64 - 1], dtype=pl.UInt64),
                1,
                id="unsigned-maximum",
            ),
            pytest.param(
                pl.Series([2**127], dtype=pl.UInt128),
                pl.Series([-1], dtype=pl.Int64),
                1,
                id="past-the-widest-signed-integer",
            ),
            pytest.param(
                pl.Series([Decimal("10.00")], dtype=pl.Decimal(10, 2)),
                pl.Series([10], dtype=pl.Int8),
                0,
                id="decimal-against-integer",
            ),
        ],
    )
    def test_numbers_of_two_types_match_only_on_the_same_value(
        self, source: pl.Series, target: pl.Series, changed: int
    ) -> None:
        """Ensure a value one side's type cannot hold exactly differs, in both directions."""
        assert _both_ways(source, target) == (changed, changed)

    @pytest.mark.parametrize("wide", [pl.Int128, pl.UInt128], ids=["int128", "uint128"])
    @pytest.mark.parametrize("scale", [0, 1, 18])
    @pytest.mark.parametrize("tolerance", [0.0, 0.5])
    def test_an_integer_of_39_digits_differs_from_every_decimal(
        self, wide: type[pl.DataType], scale: int, tolerance: float
    ) -> None:
        """Ensure a 128-bit integer no decimal holds is a difference a small tolerance leaves.

        Polars 2 compares the two as decimals and stopped the run on the
        integer, which a CSV file's whole number past 64 bits is read as.
        """
        integers = pl.Series([2**127 - 1, 5, None], dtype=wide)
        decimals = pl.Series([Decimal(7), Decimal(5), None], dtype=pl.Decimal(38, scale))

        assert _both_ways(integers, decimals, default_absolute_tolerance=tolerance) == (1, 1)

    @pytest.mark.parametrize("source", _WIDTHS, ids=str)
    @pytest.mark.parametrize("target", _WIDTHS, ids=str)
    def test_a_tolerance_measures_two_integers_by_their_exact_difference(
        self, source: type[pl.DataType], target: type[pl.DataType]
    ) -> None:
        """Ensure no integer subtraction wraps, whatever the two types and however far apart.

        Polars wraps a difference past its type, so `0` was within any
        tolerance of `-2**127`, and a UInt128 past `2**127` stopped the run.
        Each pair is held to Python's own integers. The limit is a float, as
        the tolerance is, and the exact difference is rounded to one once.
        """
        pairs = [
            (ours, theirs)
            for ours in _WHOLE_NUMBERS
            for theirs in _WHOLE_NUMBERS
            if _fits(ours, source) and _fits(theirs, target)
        ]
        ids = pl.Series("id", range(len(pairs)))
        ours = pl.DataFrame([ids, pl.Series("value", [pair[0] for pair in pairs], dtype=source)])
        theirs = pl.DataFrame([ids, pl.Series("value", [pair[1] for pair in pairs], dtype=target)])

        for absolute, relative in _TOLERANCES:
            config = DiffConfig(
                primary_keys=["id"],
                default_absolute_tolerance=absolute,
                default_relative_tolerance=relative,
            )
            reported = DiffEngine(config, ours.lazy(), theirs.lazy()).run().changed["id"].to_list()

            assert reported == [
                row
                for row, (left, right) in enumerate(pairs)
                if float(abs(left - right)) > absolute + relative * float(abs(left))
            ]

    @pytest.mark.parametrize(
        ("integer", "decimal", "absolute", "relative", "changed"),
        [
            pytest.param(10**38, _NINES, 1.0, 0.0, (0, 0), id="one-apart-within-one"),
            pytest.param(10**38, _NINES, 0.5, 0.0, (1, 1), id="one-apart-past-a-half"),
            pytest.param(2**127 - 1, _NINES, 0.0, 0.5, (0, 1), id="within-half-the-larger"),
            pytest.param(2**127 - 1, _NINES, 0.0, 0.01, (1, 1), id="past-a-hundredth"),
            pytest.param(-(2**127), _MINUS_NINES, 0.0, 0.5, (0, 1), id="both-below-zero"),
            pytest.param(-(2**127), _NINES, 0.0, 2.0, (0, 1), id="either-side-of-zero"),
            pytest.param(-(2**127), _NINES, 0.0, 1.0, (1, 1), id="either-side-of-zero-too-far"),
            pytest.param(2**128 - 1, _NINES, 0.0, 0.8, (0, 1), id="past-the-signed-integers"),
            pytest.param(2**128 - 1, _NINES, 0.0, 0.5, (1, 1), id="past-them-and-too-far"),
            pytest.param(10**38, _LONG_SCALE, 0.0, 1.0, (0, 1), id="a-decimal-with-a-fraction"),
            pytest.param(10**38, _LONG_SCALE, 0.0, 0.5, (1, 1), id="a-fraction-and-too-far"),
        ],
    )
    def test_a_tolerance_reaches_an_integer_of_39_digits_beside_a_decimal(
        self,
        integer: int,
        decimal: Decimal,
        absolute: float,
        relative: float,
        changed: tuple[int, int],
    ) -> None:
        """Ensure such an integer is within a tolerance that covers its distance from a decimal.

        No decimal holds the integer, so it once differed under every
        tolerance. `changed` counts the rows with the integer as the source,
        then with the decimal, since a relative tolerance follows the source.
        Each count is the one exact arithmetic gives.
        """
        wide = pl.UInt128 if integer > 2**127 - 1 else pl.Int128
        scale = -int(decimal.as_tuple().exponent)
        integers = pl.Series([integer, 5, None], dtype=wide)
        decimals = pl.Series([decimal, Decimal(5), None], dtype=pl.Decimal(38, scale))
        settings = {"default_absolute_tolerance": absolute, "default_relative_tolerance": relative}
        apart = abs(integer - Fraction(decimal))
        exact = tuple(
            int(apart > Fraction(absolute) + Fraction(relative) * abs(Fraction(size)))
            for size in (integer, decimal)
        )

        assert _both_ways(integers, decimals, **settings) == changed == exact

    def test_a_declared_tolerance_governs_instead(self) -> None:
        """Ensure a tolerance still forgives a gap between an integer and a float."""
        source = pl.Series([2**53 + 1])
        target = pl.Series([float(2**53)])

        assert _both_ways(source, target, default_absolute_tolerance=1.0) == (0, 0)

    def test_a_relative_tolerance_reads_a_narrow_integer_at_its_true_size(self) -> None:
        """Ensure `abs(-128)` on an Int8 source is 128 against a float, not an overflow."""
        source = pl.Series([-128], dtype=pl.Int8)
        target = pl.Series([-120.0])

        assert _changed(source, target, default_relative_tolerance=0.1) == 0


_PARIS = pl.Datetime("us", "Europe/Paris")


def _zoned(moment: datetime, zone: str = "Europe/Paris") -> pl.Series:
    return pl.Series([moment]).dt.replace_time_zone(zone)


class TestZoneGuess:
    """A timestamp with a zone is never compared with one without by assuming UTC."""

    @pytest.mark.parametrize(
        "naive",
        [
            pytest.param(pl.Series([datetime(2026, 1, 1, 9)]), id="naive-timestamp"),
            pytest.param(pl.Series([date(2026, 1, 1)]), id="date"),
        ],
    )
    def test_a_zoned_side_against_an_unzoned_one_is_refused_in_both_directions(
        self, naive: pl.Series
    ) -> None:
        """Ensure the error names the column, both types, and the settings that resolve it."""
        zoned = _zoned(datetime(2026, 1, 1, 10))

        for source, target in ((naive, zoned), (zoned, naive)):
            with pytest.raises(ConfigError) as caught:
                _changed(source, target)

            message = str(caught.value)
            assert "Column 'value'" in message
            assert f"{source.dtype} in the source" in message
            assert f"{target.dtype} in the target" in message
            assert "cast_to" in message
            assert "strict_types: true" in message

    @pytest.mark.parametrize(
        ("naive", "zoned"),
        [
            pytest.param(pl.List(pl.Datetime("us")), pl.List(_PARIS), id="list"),
            pytest.param(pl.Array(pl.Datetime("us"), 1), pl.List(_PARIS), id="array-against-list"),
            pytest.param(
                pl.Struct({"at": pl.Datetime("us"), "n": pl.Int64}),
                pl.Struct({"at": _PARIS, "n": pl.Int64}),
                id="struct",
            ),
            pytest.param(
                pl.List(pl.Struct({"at": pl.Date})), pl.List(pl.Struct({"at": _PARIS})), id="deeper"
            ),
        ],
    )
    def test_a_zoned_side_inside_a_list_or_a_struct_is_refused_too(
        self, naive: pl.DataType, zoned: pl.DataType
    ) -> None:
        """Ensure the refusal reads a nested type, and names no cast a nested column cannot take."""
        for source, target in ((naive, zoned), (zoned, naive)):
            with pytest.raises(ConfigError) as caught:
                _changed(pl.Series([None], dtype=source), pl.Series([None], dtype=target))

            message = str(caught.value)
            assert f"holds {source} in the source and {target} in the target" in message
            assert "cast_to" not in message
            assert "strict_types: true" in message

    @_needs_maps
    def test_a_zoned_side_inside_a_map_is_refused_too(self) -> None:
        """Ensure a map's values are read for a zone as a list's are."""
        naive = pl.Map(pl.String, pl.Datetime("us"))
        zoned = pl.Map(pl.String, _PARIS)

        for source, target in ((naive, zoned), (zoned, naive)):
            with pytest.raises(ConfigError, match="only one of them carries a timezone"):
                _changed(pl.Series([None], dtype=source), pl.Series([None], dtype=target))

    def test_a_struct_whose_zoned_field_the_other_side_lacks_is_no_guess(self) -> None:
        """Ensure only a field both sides hold is read, since no other one is converted."""
        source = pl.Series([{"at": datetime(2026, 1, 1, 9)}], dtype=pl.Struct({"at": _PARIS}))
        target = pl.Series([{"on": date(2026, 1, 1)}], dtype=pl.Struct({"on": pl.Date}))

        assert _both_ways(source, target) == (1, 1)

    def test_two_zones_compare_as_instants(self) -> None:
        """Ensure two zoned timestamps of one instant match, since neither zone is a guess."""
        paris = _zoned(datetime(2026, 1, 1, 10))
        utc = _zoned(datetime(2026, 1, 1, 9), "UTC")

        assert _both_ways(paris, utc) == (0, 0)

    def test_a_cast_declares_how_to_read_the_zoned_side(self) -> None:
        """Ensure `cast_to: Datetime` resolves the pair, reading the zoned side in UTC."""
        rules = [{"column_names": ["value"], "cast_to": "Datetime"}]
        naive = pl.Series([datetime(2026, 1, 1, 9)])

        assert _both_ways(naive, _zoned(datetime(2026, 1, 1, 10)), rules=rules) == (0, 0)

    def test_strict_types_reports_the_pair_as_type_drift(self) -> None:
        """Ensure `strict_types` fails the column instead of refusing the run."""
        naive = pl.Series([datetime(2026, 1, 1, 9)])

        assert _both_ways(naive, _zoned(datetime(2026, 1, 1, 10)), strict_types=True) == (1, 1)


def _refuse(config: DiffConfig, source: pl.Schema, target: pl.Schema) -> None:
    refuse_mixed_pushdown_types(
        config, resolve_pushdown_rules(config, source, target), source, target
    )


def _schemas(source: pl.DataType, target: pl.DataType) -> tuple[pl.Schema, pl.Schema]:
    return (
        pl.Schema({"id": pl.Int64(), "value": source}),
        pl.Schema({"id": pl.Int64(), "value": target}),
    )


class TestPushdownFollows:
    """Pushdown refuses, before any query, the pairs a database would compare another way."""

    @pytest.mark.parametrize(
        ("exact", "floats"),
        [
            pytest.param(pl.UInt64(), pl.Float64(), id="unsigned-integer"),
            pytest.param(pl.Int128(), pl.Float64(), id="wide-integer"),
            pytest.param(pl.Decimal(10, 2), pl.Float64(), id="decimal"),
            pytest.param(pl.Decimal(10, 2), pl.Float32(), id="decimal-against-a-narrow-float"),
        ],
    )
    def test_a_number_no_bigint_holds_is_refused_against_a_float_in_both_directions(
        self, exact: pl.DataType, floats: pl.DataType
    ) -> None:
        """Ensure the refusal names the column, both types, and the ways out."""
        config = DiffConfig(primary_keys=["id"])

        for source, target in (_schemas(exact, floats), _schemas(floats, exact)):
            with pytest.raises(ConfigError) as caught:
                _refuse(config, source, target)

            message = str(caught.value)
            assert (
                f"'value' ({source['value']} in the source, {target['value']} in the target)"
                in (message)
            )
            assert "cast_to" in message
            assert "tolerance" in message
            assert "pushdown: false" in message

    @pytest.mark.parametrize(
        ("exact", "floats"),
        [
            pytest.param(pl.Int64(), pl.Float64(), id="integer"),
            pytest.param(pl.Int32(), pl.Float32(), id="integer-against-a-narrow-float"),
            pytest.param(pl.UInt32(), pl.Float64(), id="unsigned-integer"),
            pytest.param(pl.Int64(), pl.Decimal(10, 2), id="integer-against-decimal"),
            pytest.param(pl.Float32(), pl.Float64(), id="two-floats"),
        ],
    )
    def test_a_pair_the_compiler_compares_exactly_passes(
        self, exact: pl.DataType, floats: pl.DataType
    ) -> None:
        """Ensure an integer a BIGINT holds, and two types no database rounds, reach the compiler."""
        config = DiffConfig(primary_keys=["id"])

        _refuse(config, *_schemas(exact, floats))
        _refuse(config, *_schemas(floats, exact))

    @pytest.mark.parametrize(
        "settings",
        [
            pytest.param({"default_absolute_tolerance": 0.5}, id="default-tolerance"),
            pytest.param(
                {"rules": [{"column_names": ["value"], "relative_tolerance": 0.1}]},
                id="rule-tolerance",
            ),
            pytest.param({"rules": [{"column_names": ["value"], "cast_to": "Int64"}]}, id="cast"),
            pytest.param({"strict_types": True}, id="strict-types"),
        ],
    )
    def test_a_declared_rule_resolves_the_pair(self, settings: dict[str, object]) -> None:
        """Ensure a tolerance, a cast, or `strict_types` lets the pair through."""
        config = DiffConfig.model_validate({"primary_keys": ["id"], **settings})

        _refuse(config, *_schemas(pl.Decimal(10, 2), pl.Float64()))

    @pytest.mark.parametrize(
        "unzoned",
        [pytest.param(pl.Datetime("us"), id="naive-timestamp"), pytest.param(pl.Date(), id="date")],
    )
    def test_a_zoned_side_against_an_unzoned_one_is_refused_as_a_local_run_refuses_it(
        self, unzoned: pl.DataType
    ) -> None:
        """Ensure pushdown raises the local run's error, in both directions."""
        zoned = pl.Datetime("us", "UTC")
        config = DiffConfig(primary_keys=["id"])

        for source, target in (_schemas(unzoned, zoned), _schemas(zoned, unzoned)):
            with pytest.raises(ConfigError, match="only one of them carries a timezone"):
                _refuse(config, source, target)

    @pytest.mark.parametrize(
        ("one", "other"),
        [
            pytest.param(pl.List(pl.Date()), pl.List(pl.String()), id="dates-against-text"),
            pytest.param(
                pl.Struct({"on": pl.Date()}), pl.Struct({"on": pl.String()}), id="a-struct"
            ),
            pytest.param(pl.List(pl.Int64()), pl.List(pl.Float64()), id="two-numbers"),
            pytest.param(pl.Array(pl.Int32(), 2), pl.List(pl.Int64()), id="two-integers"),
            pytest.param(pl.List(pl.Int64()), pl.List(pl.List(pl.Int64())), id="two-depths"),
            pytest.param(pl.List(pl.Int64()), pl.String(), id="a-list-against-text"),
        ],
    )
    def test_a_nested_column_whose_values_hold_two_types_is_refused(
        self, one: pl.DataType, other: pl.DataType
    ) -> None:
        """Ensure pushdown compares no list or struct of two types, numbers included.

        A local run compares each value inside by the rule its type follows.
        DuckDB compared the lists whole, so `[9007199254740993]` matched the
        float list `[9007199254740992.0]` in place and differed locally.
        """
        config = DiffConfig(primary_keys=["id"])

        for source, target in (_schemas(one, other), _schemas(other, one)):
            with pytest.raises(ConfigError) as caught:
                _refuse(config, source, target)

            message = str(caught.value)
            assert "only when both are numeric" in message
            assert "takes no cast_to" in message
            assert "pushdown: false" in message

    @_needs_maps
    def test_a_map_whose_values_hold_two_types_is_refused(self) -> None:
        """Ensure pushdown compares two maps in place only where both hold one type."""
        config = DiffConfig(primary_keys=["id"])
        narrow = pl.Map(pl.String, pl.Int32)
        wide = pl.Map(pl.String, pl.Int64)

        _refuse(config, *_schemas(narrow, narrow))
        for source, target in (_schemas(narrow, wide), _schemas(wide, narrow)):
            with pytest.raises(ConfigError, match=r"or a map takes no cast_to.*pushdown: false"):
                _refuse(config, source, target)

    def test_a_flat_pair_is_refused_without_the_advice_for_a_nested_one(self) -> None:
        """Ensure the refusal of text against a date names `cast_to` alone."""
        with pytest.raises(ConfigError) as caught:
            _refuse(DiffConfig(primary_keys=["id"]), *_schemas(pl.String(), pl.Date()))

        assert str(caught.value).endswith("cast_to, or set strict_types: true.")

    def test_a_list_against_an_array_of_one_type_passes(self) -> None:
        """Ensure two sequences of one plain type reach the compiler, at any depth."""
        config = DiffConfig(primary_keys=["id"])
        lists = pl.List(pl.List(pl.Int64()))
        arrays = pl.Array(pl.Int64(), (2, 2))

        _refuse(config, *_schemas(lists, arrays))
        _refuse(config, *_schemas(arrays, lists))

    def test_strict_types_leaves_a_zoned_pair_to_fail_as_type_drift(self) -> None:
        """Ensure `strict_types` fails the column instead, as a local run does."""
        config = DiffConfig(primary_keys=["id"], strict_types=True)

        _refuse(config, *_schemas(pl.Datetime("us"), pl.Datetime("us", "UTC")))

    def test_a_rule_that_parses_both_sides_alike_passes(self) -> None:
        """Ensure the types are read after the rules, so a cast on both sides resolves a zone."""
        config = DiffConfig(
            primary_keys=["id"], rules=[DiffRule(column_names=["value"], cast_to="Datetime")]
        )

        _refuse(config, *_schemas(pl.Datetime("us"), pl.Datetime("us", "UTC")))
