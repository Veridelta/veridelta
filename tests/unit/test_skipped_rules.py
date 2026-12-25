# Copyright 2026 The Veridelta Contributors
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for the warnings about a rule, or a setting of a rule, that a run skips."""

import logging
from datetime import date
from pathlib import Path
from typing import Any

import polars as pl
import pytest
from pytest_mock import MockerFixture

from veridelta._resolution import shadowed_rules, skipped_settings
from veridelta.connectors.sql import SQLDialect, SQLPushdownCompiler
from veridelta.engine import DiffEngine
from veridelta.models import DiffConfig, DiffRule, SnowflakeConfig, SourceConfig


def _settings(
    rule: dict[str, Any], source: pl.DataType, target: pl.DataType
) -> list[tuple[tuple[str | int, ...], str]]:
    """Return the notes for one rule on a column `x` of the two types."""
    config = DiffConfig.model_validate({"primary_keys": ["id"], "rules": [rule]})
    return skipped_settings(config, [("x", source, target)])


class TestShadowedRules:
    """Validate the warning for a rule that names a column another rule governs.

    One rule governs each column, and a second one was skipped without a word.
    """

    def test_a_second_rule_for_one_column_is_named(self) -> None:
        """Ensure the later rule is reported with the rule that governs the column."""
        rules = [
            DiffRule(column_names=["amount", "fee"], absolute_tolerance=0.01),
            DiffRule(column_names=["note"], case_insensitive=True),
            DiffRule(column_names=["fee"], relative_tolerance=0.1),
        ]

        assert shadowed_rules(rules) == [
            (
                ("rules", 2),
                "rules[2] names 'fee', which rules[0] governs, so its settings do nothing for "
                "that column. One rule governs each column: merge the two.",
            )
        ]

    def test_a_rule_under_the_source_name_gives_way_to_one_under_the_target_name(self) -> None:
        """Ensure a renaming rule's other settings are reported when a second rule governs."""
        rules = [
            DiffRule(column_names=["amt"], rename_to="amount", absolute_tolerance=0.01),
            DiffRule(column_names=["amount"], relative_tolerance=0.1),
        ]

        [(path, message)] = shadowed_rules(rules)

        assert path == ("rules", 0)
        assert message.startswith("rules[0] names 'amt', which rules[1] governs")

    def test_a_rule_that_only_renames_has_no_setting_to_skip(self) -> None:
        """Ensure a rename beside the rule that governs the renamed column draws no warning."""
        rules = [
            DiffRule(column_names=["amt"], rename_to="amount"),
            DiffRule(column_names=["amount"], absolute_tolerance=0.01),
        ]

        assert shadowed_rules(rules) == []

    def test_a_pattern_behind_a_named_rule_is_the_documented_order(self) -> None:
        """Ensure a pattern that also matches a named column draws no warning."""
        rules = [
            DiffRule(column_names=["amount"], absolute_tolerance=0.01),
            DiffRule(pattern="^am", relative_tolerance=0.1),
        ]

        assert shadowed_rules(rules) == []


class TestSkippedSettings:
    """Validate the warning for a setting the column's types skip."""

    @pytest.mark.parametrize(
        ("rule", "source", "target", "setting", "reason"),
        [
            pytest.param(
                {"case_insensitive": True},
                pl.Int64(),
                pl.Float64(),
                "case_insensitive",
                "It changes text alone.",
                id="case-on-numbers",
            ),
            pytest.param(
                {"whitespace_mode": "both"},
                pl.Date(),
                pl.Date(),
                "whitespace_mode",
                "It changes text alone.",
                id="whitespace-on-dates",
            ),
            pytest.param(
                {"regex_replace": {"-": ""}},
                pl.Int64(),
                pl.Int64(),
                "regex_replace",
                "It changes text alone.",
                id="regex-on-numbers",
            ),
            pytest.param(
                {"value_map": {"M": "Male"}},
                pl.Int64(),
                pl.String(),
                "value_map",
                "It translates text in the source alone.",
                id="value-map-on-a-source-of-numbers",
            ),
            pytest.param(
                {"datetime_format": "%Y-%m-%d"},
                pl.Date(),
                pl.Datetime(),
                "datetime_format",
                "It parses text alone.",
                id="format-on-dates",
            ),
            pytest.param(
                {"absolute_tolerance": 1},
                pl.Date(),
                pl.Date(),
                "absolute_tolerance",
                "It loosens only a column whose source holds numbers, or one that cast_to "
                "turns into numbers.",
                id="tolerance-on-dates",
            ),
            pytest.param(
                {"relative_tolerance": 0.1},
                pl.String(),
                pl.Float64(),
                "relative_tolerance",
                "It loosens only a column whose source holds numbers, or one that cast_to "
                "turns into numbers.",
                id="tolerance-on-a-source-of-text",
            ),
            pytest.param(
                {"max_levenshtein_distance": 2},
                pl.Int64(),
                pl.Int64(),
                "max_levenshtein_distance",
                "It scores only a column whose source holds text, or one that cast_to turns "
                "into text.",
                id="edit-distance-on-numbers",
            ),
            pytest.param(
                {"min_jaro_winkler_similarity": 0.9},
                pl.Float64(),
                pl.String(),
                "min_jaro_winkler_similarity",
                "It scores only a column whose source holds text, or one that cast_to turns "
                "into text.",
                id="similarity-on-a-source-of-numbers",
            ),
        ],
    )
    def test_a_setting_the_types_skip_is_named(
        self,
        rule: dict[str, Any],
        source: pl.DataType,
        target: pl.DataType,
        setting: str,
        reason: str,
    ) -> None:
        """Ensure the note names the rule, the setting, the column, and both types."""
        notes = _settings({"column_names": ["x"], **rule}, source, target)

        assert notes == [
            (
                ("rules", 0, setting),
                f"rules[0] sets {setting} on 'x', which holds {source} in the source and "
                f"{target} in the target, so the setting does nothing there. {reason}",
            )
        ]

    @pytest.mark.parametrize(
        ("rule", "source", "target"),
        [
            pytest.param(
                {"case_insensitive": True, "whitespace_mode": "both", "regex_replace": {"-": ""}},
                pl.Int64(),
                pl.String(),
                id="text-on-one-side",
            ),
            pytest.param(
                {"case_insensitive": False, "whitespace_mode": "none"},
                pl.Int64(),
                pl.Int64(),
                id="settings-that-ask-for-nothing",
            ),
            pytest.param(
                {"absolute_tolerance": 0, "relative_tolerance": 0},
                pl.String(),
                pl.String(),
                id="zero-tolerances",
            ),
            pytest.param(
                {"value_map": {"M": "Male"}}, pl.String(), pl.Int64(), id="value-map-on-source-text"
            ),
            pytest.param(
                {"datetime_format": "%Y%m%d", "pad_zeros": 8},
                pl.Int64(),
                pl.Date(),
                id="format-on-a-padded-number",
            ),
            pytest.param(
                {"absolute_tolerance": 0.5, "cast_to": "Float64"},
                pl.String(),
                pl.String(),
                id="tolerance-on-text-cast-to-numbers",
            ),
            pytest.param(
                {"absolute_tolerance": 0.5},
                pl.Decimal(10, 2),
                pl.String(),
                id="tolerance-on-a-source-of-numbers",
            ),
            pytest.param(
                {"max_levenshtein_distance": 1, "cast_to": "String"},
                pl.Int64(),
                pl.Int64(),
                id="edit-distance-on-numbers-cast-to-text",
            ),
            pytest.param(
                {"case_insensitive": True, "absolute_tolerance": 1, "ignore": True},
                pl.Date(),
                pl.Date(),
                id="ignored-column",
            ),
        ],
    )
    def test_a_setting_that_applies_draws_no_warning(
        self, rule: dict[str, Any], source: pl.DataType, target: pl.DataType
    ) -> None:
        """Ensure a setting some side takes, or one that asks for nothing, is left alone."""
        assert _settings({"column_names": ["x"], **rule}, source, target) == []

    def test_a_pattern_spans_types_as_a_default_does(self) -> None:
        """Ensure a pattern rule, which is written for several columns, draws no warning."""
        rule = {"pattern": "^x$", "case_insensitive": True, "absolute_tolerance": 1}

        assert _settings(rule, pl.Date(), pl.Date()) == []

    def test_a_column_no_rule_names_draws_no_warning(self) -> None:
        """Ensure a global default on a column of another type stays silent."""
        config = DiffConfig(
            primary_keys=["id"], default_absolute_tolerance=0.5, default_whitespace_mode="both"
        )

        assert skipped_settings(config, [("x", pl.Date(), pl.Date())]) == []


def _frames() -> tuple[pl.DataFrame, pl.DataFrame]:
    """Return a pair whose `day` holds dates and whose `amount` holds numbers."""
    frame = pl.DataFrame(
        {"id": [1, 2], "day": [date(2026, 1, 5), date(2026, 1, 6)], "amount": [1, 2]}
    )
    return frame, frame


_RULES = [
    DiffRule(column_names=["day"], absolute_tolerance=1),
    DiffRule(column_names=["amount"], absolute_tolerance=0.5),
    DiffRule(column_names=["amount"], case_insensitive=True),
]
"""A tolerance on dates, which is skipped, and two rules that name one column."""

_SHADOWED = (
    "rules[2] names 'amount', which rules[1] governs, so its settings do nothing for that "
    "column. One rule governs each column: merge the two."
)

_SKIPPED = (
    "rules[0] sets absolute_tolerance on 'day', which holds Date in the source and Date in the "
    "target, so the setting does nothing there. It loosens only a column whose source holds "
    "numbers, or one that cast_to turns into numbers."
)


class TestWhereTheWarningsShow:
    """Validate that `validate` reports the warnings and that a run logs them."""

    def test_validate_names_a_second_rule_without_reading_a_schema(self) -> None:
        """Ensure the plain check, which opens no file, reports the rule that is skipped."""
        findings = DiffEngine.check_configs(
            DiffConfig(primary_keys=["id"], rules=_RULES),
            SourceConfig(path="a.csv"),
            SourceConfig(path="b.csv"),
        )

        assert [(finding.severity, finding.message) for finding in findings] == [
            ("warning", _SHADOWED)
        ]
        assert [location.path for location in findings[0].locations] == [["rules", 2]]

    def test_validate_with_schemas_names_a_setting_the_types_skip(self, tmp_path: Path) -> None:
        """Ensure the schema check adds the skipped setting, once, after the skipped rule."""
        source, target = _frames()
        source.write_parquet(tmp_path / "a.parquet")
        target.write_parquet(tmp_path / "b.parquet")

        findings = DiffEngine.check_configs(
            DiffConfig(primary_keys=["id"], rules=_RULES),
            SourceConfig(path=str(tmp_path / "a.parquet")),
            SourceConfig(path=str(tmp_path / "b.parquet")),
            schemas=True,
        )

        assert [(finding.severity, finding.message) for finding in findings] == [
            ("warning", _SHADOWED),
            ("warning", _SKIPPED),
        ]

    def test_validate_with_schemas_checks_a_warehouse_pair_too(self, mocker: MockerFixture) -> None:
        """Ensure the probed types of two tables draw the same warning."""
        mocker.patch("veridelta.connectors.warehouse.snowflake_connector", object())
        session = mocker.patch("veridelta._warehouses.SnowflakeConnector").return_value
        session.compiler = SQLPushdownCompiler(SQLDialect.SNOWFLAKE)
        session.execute_pushdown.return_value = pl.LazyFrame(
            schema={"ID": pl.Int64(), "DAY": pl.Date()}
        )
        tables = [
            SnowflakeConfig(
                account="xy12345",
                user="analyst",
                warehouse="COMPUTE_WH",
                database="ANALYTICS",
                schema_name="PUBLIC",
                table=table,
            )
            for table in ("SRC", "TGT")
        ]
        rules = [DiffRule(column_names=["DAY"], absolute_tolerance=1)]

        findings = DiffEngine.check_configs(
            DiffConfig(primary_keys=["ID"], rules=rules), tables[0], tables[1], schemas=True
        )

        assert [(finding.severity, finding.message) for finding in findings] == [
            ("warning", _SKIPPED.replace("'day'", "'DAY'"))
        ]

    def test_a_local_run_logs_both(self, caplog: pytest.LogCaptureFixture) -> None:
        """Ensure a run, which returns no findings, says each on the engine's logger."""
        source, target = _frames()
        engine = DiffEngine(
            DiffConfig(primary_keys=["id"], rules=_RULES), source.lazy(), target.lazy()
        )

        with caplog.at_level(logging.WARNING, logger="veridelta.engine"):
            engine.run()

        assert caplog.messages == [_SHADOWED, _SKIPPED]

    def test_a_run_with_nothing_skipped_logs_nothing(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Ensure rules that all apply leave the log empty."""
        source, target = _frames()
        rules = [DiffRule(column_names=["amount"], absolute_tolerance=0.5)]
        engine = DiffEngine(
            DiffConfig(primary_keys=["id"], rules=rules), source.lazy(), target.lazy()
        )

        with caplog.at_level(logging.WARNING, logger="veridelta.engine"):
            engine.run()

        assert caplog.messages == []
