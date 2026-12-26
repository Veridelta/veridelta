# Copyright 2026 The Veridelta Contributors
# SPDX-License-Identifier: Apache-2.0

"""Hold the stops of a local run to words a user can act on.

Each of these once ended in a Polars error under "Unexpected System Error",
or in advice that could not work: a `rename_to` onto a column the side
already has, a pattern Polars' engine rejects, a `datetime_format` that fits
one side alone, a key of two types, and a key that differs only in case.
"""

import logging
import warnings
from collections.abc import Mapping
from datetime import date, datetime, time

import polars as pl
import pytest

from veridelta._resolution import type_name
from veridelta.engine import DiffEngine
from veridelta.exceptions import ConfigError, DataIntegrityError
from veridelta.models import DiffConfig, DiffRule

pytestmark = [pytest.mark.unit, pytest.mark.fast]

_CANARY = "CANARY-VALUE-7733"
"""A value that no message may hold."""


def _engine(
    source: Mapping[str, object], target: Mapping[str, object], **settings: object
) -> DiffEngine:
    """Build an engine over two small frames, keyed on `id` unless the settings say otherwise."""
    config = DiffConfig.model_validate({"primary_keys": ["id"], **settings})
    return DiffEngine(config, pl.LazyFrame(source), pl.LazyFrame(target))


class TestRenameOntoAHeldName:
    """A `rename_to` that would give one side two columns of one name."""

    def test_a_rename_onto_a_column_the_source_has_is_refused_by_name(self) -> None:
        """Ensure the run names both columns, where Polars once failed on a duplicate."""
        frame = {"id": [1], "a": [1], "b": [2]}
        engine = _engine(frame, frame, rules=[{"column_names": ["a"], "rename_to": "b"}])

        with pytest.raises(ConfigError) as caught:
            engine.run()

        assert str(caught.value) == (
            "A rule renames the source column 'a' to 'b', and the source would then hold two "
            "columns named 'b'. Give rename_to a name that no other source column has or "
            "takes, or leave the other column out where the source is read."
        )

    def test_two_renames_onto_one_name_are_refused(self) -> None:
        """Ensure two source columns cannot both take one target name."""
        engine = _engine(
            {"id": [1], "a": [1], "b": [2]},
            {"id": [1], "c": [1]},
            rules=[
                {"column_names": ["a"], "rename_to": "c"},
                {"column_names": ["b"], "rename_to": "c"},
            ],
        )

        with pytest.raises(ConfigError, match="would then hold two columns named 'c'"):
            engine.run()

    def test_a_rename_onto_a_name_that_is_renamed_away_is_taken(self) -> None:
        """Ensure two columns may swap names, since neither name is held twice."""
        engine = _engine(
            {"id": [1], "a": [1], "b": [2]},
            {"id": [1], "a": [2], "b": [1]},
            rules=[
                {"column_names": ["a"], "rename_to": "b"},
                {"column_names": ["b"], "rename_to": "a"},
            ],
        )

        assert engine.run().summary.is_match is True

    def test_a_rename_onto_an_ignored_column_is_taken(self) -> None:
        """Ensure a name the source drops is free for another column to take."""
        engine = _engine(
            {"id": [1], "a": [1], "old": [9]},
            {"id": [1], "b": [1]},
            schema_mode="intersection",
            rules=[
                {"column_names": ["a"], "rename_to": "b"},
                {"column_names": ["old"], "ignore": True},
            ],
        )

        assert engine.run().summary.is_match is True


class TestAPatternPolarsRejects:
    """A `regex_replace` pattern Python compiles and Polars' engine does not."""

    def test_a_look_around_stops_the_run_by_its_rule(self) -> None:
        """Ensure a run names the rule and the reason, as `validate` does, before any row is read."""
        frame = {"id": [1], "name": ["Mr. A"]}
        engine = _engine(
            frame, frame, rules=[{"column_names": ["name"], "regex_replace": {"(?<=Mr)\\.": ""}}]
        )

        with pytest.raises(ConfigError) as caught:
            engine.run()

        assert str(caught.value).startswith(
            "rules[0] regex_replace pattern '(?<=Mr)\\.' does not compile in Polars (look-around"
        )
        assert str(caught.value).endswith(
            "A local run reads the pattern with Polars' engine, which takes no look-around and "
            "no backreference. Write the pattern without them, such as with a group the "
            "replacement puts back."
        )

    @pytest.mark.parametrize("pattern", ["[[:alpha:]]+", "[a-z&&[^b]]"])
    def test_a_set_inside_a_class_raises_no_python_warning(self, pattern: str) -> None:
        """Ensure a pattern Polars reads prints no FutureWarning from Python's own `re`."""
        with warnings.catch_warnings():
            warnings.simplefilter("error")
            rule = DiffRule(column_names=["name"], regex_replace={pattern: ""})

        assert rule.regex_replace == {pattern: ""}


class TestAFormatThatFitsOneSide:
    """A `datetime_format` where each side writes its dates its own way."""

    @pytest.mark.parametrize("iso_side", ["source", "target"])
    def test_the_error_says_the_other_side_fits_and_what_works(self, iso_side: str) -> None:
        """Ensure the stop names a move that works, where correcting the format only moves it."""
        iso = {"id": [1, 2], "day": ["2026-01-05", "2026-02-07"]}
        american = {"id": [1, 2], "day": ["01/05/2026", "02/07/2026"]}
        sides = (iso, american) if iso_side == "source" else (american, iso)
        other = "target" if iso_side == "source" else "source"
        engine = _engine(*sides, rules=[{"column_names": ["day"], "datetime_format": "%m/%d/%Y"}])

        with pytest.raises(DataIntegrityError) as caught:
            engine.run()

        assert str(caught.value) == (
            "Column 'day' sets datetime_format='%m/%d/%Y', but 2 values do not fit it in the "
            f"{iso_side} dataset, while every value of the {other} dataset fits it. If the two "
            "sides write the column in two forms, one format reads one of them alone. Keep the "
            f"format for the {other}, and read the {iso_side} as a date where it is read: a csv "
            "file whose dates are ISO 8601, such as 2026-01-05, takes schema_overrides with "
            "Date or Datetime in its options. Or rewrite one side's form into the other's with "
            "regex_replace. If the values are placeholders, map them to null with null_values."
        )

    def test_a_side_read_as_dates_takes_the_format_on_the_other_side_alone(self) -> None:
        """Ensure the advice works: a typed side skips the format, and the text side is parsed."""
        engine = _engine(
            {"id": [1, 2], "day": [date(2026, 1, 5), date(2026, 2, 7)]},
            {"id": [1, 2], "day": ["01/05/2026", "02/08/2026"]},
            rules=[{"column_names": ["day"], "datetime_format": "%m/%d/%Y"}],
        )

        assert engine.run().summary.column_mismatches == {"day": 1}

    def test_a_format_that_fits_neither_side_keeps_the_short_advice(self) -> None:
        """Ensure a format with a typo is still told to be corrected."""
        frame = {"id": [1], "day": ["2026-01-05"]}
        engine = _engine(
            frame, frame, rules=[{"column_names": ["day"], "datetime_format": "%d/%m"}]
        )

        with pytest.raises(DataIntegrityError, match=r"in the source dataset\. Correct the format"):
            engine.run()


class TestAKeyOfTwoTypes:
    """The `cast_to` the key-type error advises, which once was `Int64` for every pair."""

    @pytest.mark.parametrize(
        ("source", "target", "advice"),
        [
            pytest.param([1], ["1"], "cast_to: Int64", id="integer-against-text"),
            pytest.param(["1.5"], [1.5], "cast_to: Float64", id="text-against-float"),
            pytest.param([date(2026, 1, 5)], ["2026-01-05"], "cast_to: Date", id="date"),
        ],
    )
    def test_the_advice_names_the_type_of_the_side_that_is_no_text(
        self, source: list[object], target: list[object], advice: str
    ) -> None:
        """Ensure the cast named is one that reads both sides of the key in hand."""
        engine = _engine({"id": source, "v": [1]}, {"id": target, "v": [1]})

        with pytest.raises(ConfigError) as caught:
            engine.run()

        advised = f"Give each a rule with cast_to, such as {advice}, so both sides hold one type."
        assert advised in str(caught.value)
        assert str(caught.value).endswith(advised) is (advice != "cast_to: Date")

    @pytest.mark.parametrize(
        ("source", "target", "example"),
        [
            pytest.param([date(2026, 1, 5)], ["05/01/2026"], "2026-01-05", id="date"),
            pytest.param(
                ["05/01/2026 10:30"],
                [datetime(2026, 1, 5, 10, 30)],
                "2026-01-05T10:30:00",
                id="timestamp",
            ),
        ],
    )
    def test_a_date_key_against_text_is_told_what_reads_text_in_another_form(
        self, source: list[object], target: list[object], example: str
    ) -> None:
        """Ensure the error says which text the cast reads, and what reads any other.

        A `cast_to` of a date reads ISO 8601 text alone, so on `05/01/2026`
        the cast the error names first stops the run in its turn.
        """
        engine = _engine({"id": source, "v": [1]}, {"id": target, "v": [1]})

        with pytest.raises(ConfigError) as caught:
            engine.run()

        assert str(caught.value).endswith(
            f"so both sides hold one type. That cast reads text in ISO 8601 form alone, such as "
            f"{example}. For text in another form, set datetime_format in the rule too. Or, "
            "where a file's options read the key as dates and both sides write the date the "
            "same way, name it as String under schema_overrides there, so both sides hold text."
        )

    @pytest.mark.parametrize("day_is", ["first", "last"])
    @pytest.mark.parametrize(
        ("other", "advice", "example"),
        [
            pytest.param(
                ([date(2026, 1, 5)], [datetime(2026, 1, 5)]),
                "Give each a rule with cast_to, such as cast_to: Date, so both sides hold one "
                "type. That cast",
                "2026-01-05",
                id="beside-a-date-against-a-timestamp",
            ),
            pytest.param(
                ([1], ["1"]),
                "Give each a rule with cast_to, such as cast_to: Int64, so both sides hold one "
                "type. For 'day', a cast_to of Date",
                "2026-01-05",
                id="beside-an-integer-against-text",
            ),
            pytest.param(
                ([time(10, 30)], ["10:30:00"]),
                "Convert the key where it is read, so both sides hold one type: cast_to names "
                "no type that holds a Time and a String. For 'day', a cast_to of Date",
                "2026-01-05",
                id="beside-a-time-against-text",
            ),
            pytest.param(
                (["05/01/2026 10:30"], [datetime(2026, 1, 5, 10, 30)]),
                "Give each a rule with cast_to, such as cast_to: Datetime, so both sides hold "
                "one type. That cast",
                "2026-01-05T10:30:00",
                id="beside-text-against-a-timestamp",
            ),
        ],
    )
    def test_a_date_key_against_text_is_told_the_same_in_either_place_of_a_composite_key(
        self, day_is: str, other: tuple[list[object], list[object]], advice: str, example: str
    ) -> None:
        """Ensure a date key against text gets the longer advice wherever the keys name it.

        The error once read the first key alone, so `[other, day]` got the
        short advice, whose cast stops in its turn on `05/01/2026`. Named
        after a key that takes another cast, or none, the advice names the
        date key and its cast. Two such keys get the advice once, for the
        first of them.
        """
        engine = _engine(
            {"day": [date(2026, 1, 5)], "other": other[0], "v": [1]},
            {"day": ["05/01/2026"], "other": other[1], "v": [1]},
            primary_keys=["day", "other"] if day_is == "first" else ["other", "day"],
        )

        with pytest.raises(ConfigError) as caught:
            engine.run()

        if day_is == "first":
            advice, example = (
                "Give each a rule with cast_to, such as cast_to: Date, so both sides hold one "
                "type. That cast",
                "2026-01-05",
            )
        assert str(caught.value).endswith(
            f"{advice} reads text in ISO 8601 form alone, such as {example}. For text in "
            "another form, set datetime_format in the rule too. Or, where a file's options read "
            "the key as dates and both sides write the date the same way, name it as String "
            "under schema_overrides there, so both sides hold text."
        )

    def test_two_temporal_keys_are_told_of_the_cast_alone(self) -> None:
        """Ensure a date key against a timestamp key, with no text to read, gets the short advice."""
        engine = _engine(
            {"id": [date(2026, 1, 5)], "v": [1]}, {"id": [datetime(2026, 1, 5)], "v": [1]}
        )

        with pytest.raises(ConfigError) as caught:
            engine.run()

        assert str(caught.value).endswith(
            "Give each a rule with cast_to, such as cast_to: Date, so both sides hold one type."
        )

    def test_a_date_key_pairs_under_the_cast_the_error_names(self) -> None:
        """Ensure following the advice pairs the rows."""
        engine = _engine(
            {"id": [date(2026, 1, 5)], "v": [1]},
            {"id": ["2026-01-05"], "v": [1]},
            rules=[{"column_names": ["id"], "cast_to": "Date"}],
        )

        assert engine.run().summary.is_match is True

    @pytest.mark.parametrize(
        ("held", "cast", "text", "fmt"),
        [
            pytest.param(date(2026, 1, 5), "Date", "05/01/2026", "%d/%m/%Y", id="date"),
            pytest.param(
                datetime(2026, 1, 5, 10, 30),
                "Datetime",
                "05/01/2026 10:30",
                "%d/%m/%Y %H:%M",
                id="timestamp",
            ),
        ],
    )
    def test_a_date_key_pairs_text_in_another_form_under_the_format_and_the_cast(
        self, held: object, cast: str, text: str, fmt: str
    ) -> None:
        """Ensure following the advice for text that is not ISO 8601 pairs the rows."""
        engine = _engine(
            {"id": [held], "v": [1]},
            {"id": [text], "v": [1]},
            rules=[{"column_names": ["id"], "cast_to": cast, "datetime_format": fmt}],
        )

        assert engine.run().summary.is_match is True

    @pytest.mark.parametrize(
        ("source", "target", "types"),
        [
            pytest.param([time(10, 30)], ["10:30:00"], "a Time and a String", id="time"),
            pytest.param(["true"], [True], "a String and a Boolean", id="boolean"),
        ],
    )
    def test_a_type_no_cast_reads_is_sent_to_where_it_is_read(
        self, source: list[object], target: list[object], types: str
    ) -> None:
        """Ensure a time of day or a boolean against text is not told to cast, which fails."""
        engine = _engine({"id": source, "v": [1]}, {"id": target, "v": [1]})

        with pytest.raises(ConfigError) as caught:
            engine.run()

        assert str(caught.value).endswith(
            "Convert the key where it is read, so both sides hold one type: cast_to names no "
            f"type that holds {types}."
        )


class TestAKeyInAnotherCase:
    """A primary key that a side holds under another case or spacing."""

    def test_the_missing_key_error_names_the_column_that_would_pair(self) -> None:
        """Ensure `id` against `ID` names the pair and the setting, as other columns get."""
        engine = _engine({"id": [1], "v": [1]}, {"ID": [1], "v": [1]})

        with pytest.raises(ConfigError) as caught:
            engine.run()

        assert str(caught.value) == (
            "The primary key 'id' is not among the columns of the target. The columns read "
            "are: 'ID', 'v'. These would pair if case and spacing were ignored: 'id' with "
            "'ID'. Set normalize_column_names: true in a configuration file, or write the key "
            "as the column is named."
        )

    def test_the_setting_the_error_names_pairs_the_key(self) -> None:
        """Ensure following the advice compares the rows."""
        engine = _engine({"id": [1], "v": [1]}, {"ID": [1], "v": [1]}, normalize_column_names=True)

        assert engine.run().summary.is_match is True


class TestTypeNames:
    """A type named in a warning, which may hold no value of the column."""

    @pytest.mark.parametrize(
        ("dtype", "name"),
        [
            pytest.param(pl.Enum([_CANARY, "b"]), "Enum", id="enum"),
            pytest.param(pl.List(pl.Enum([_CANARY])), "List(Enum)", id="list"),
            pytest.param(pl.Array(pl.Enum([_CANARY]), 2), "Array(Enum, shape=(2,))", id="array"),
            pytest.param(
                pl.Struct({"a": pl.Enum([_CANARY]), "b": pl.Int64}),
                "Struct({'a': Enum, 'b': Int64})",
                id="struct",
            ),
            pytest.param(pl.Float64(), "Float64", id="plain"),
        ],
    )
    def test_an_enum_is_named_without_its_categories(self, dtype: pl.DataType, name: str) -> None:
        """Ensure no category, which is a value of the column, enters a type's name."""
        assert type_name(dtype) == name

    def test_a_skipped_tolerance_on_an_enum_names_no_category(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Ensure the warning a run logs for a skipped setting holds no category."""
        categories = pl.Enum([_CANARY, "other"])
        engine = _engine(
            {"id": [1], "e": pl.Series([_CANARY], dtype=categories)},
            {"id": [1], "e": [1.5]},
            rules=[{"column_names": ["e"], "absolute_tolerance": 0.1}],
        )

        with caplog.at_level(logging.WARNING, logger="veridelta.engine"):
            engine.run()

        assert [message.split(", so")[0] for message in caplog.messages] == [
            "rules[0] sets absolute_tolerance on 'e', which holds Enum in the source and "
            "Float64 in the target"
        ]
        assert _CANARY not in caplog.text
