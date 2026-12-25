# Copyright 2026 The Veridelta Contributors
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for a column whose two sides hold different types.

A conversion counts only when it loses nothing, so each case here runs in both
directions: the verdict must not depend on which side is named the source.
"""

from datetime import date, datetime, time, timedelta
from decimal import Decimal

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

    def test_strict_types_still_fails_every_value(self) -> None:
        """Ensure `strict_types` reports a pair of types whatever the values."""
        assert _both_ways(pl.Series([10]), pl.Series(["10"]), strict_types=True) == (1, 1)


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
