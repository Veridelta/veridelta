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


_KEPT = (
    "every value in it reads as a number, and one would lose a leading zero, a plus sign, or "
    "digits as a number"
)
_NO_NUMBER = "it holds a value that is no number, or no value at all"
_OTHER_SIDE = (
    "the other side holds text in that column, and a CSV file reads a column as text where the "
    "other side holds text"
)
_AS_NUMBERS = (
    " To compare the column as numbers, name its type in the options of each csv file named "
    "here, as schema_overrides does with Float64. A value that is no number then stops the "
    "run, unless the reader option null_values names it."
)


def _tolerance_note(column: str, source: str, target: str) -> str:
    """Return the warning about a tolerance on a column of the two types, before any reason."""
    return (
        f"rules[0] sets absolute_tolerance on '{column}', which holds {source} in the source "
        f"and {target} in the target, so the setting does nothing there. It loosens only a "
        "column whose source holds numbers, or one that cast_to turns into numbers."
    )


class TestATextColumnOfACsvFile:
    """Validate that a tolerance on a CSV column read as text says why the column is text.

    The file shows numbers there, so its author expects the tolerance to
    apply, and the types alone do not say what made the column text.
    """

    @staticmethod
    def _pair(folder: Path, source: str, target: str) -> tuple[SourceConfig, SourceConfig]:
        (folder / "legacy.csv").write_text(source, encoding="utf-8")
        (folder / "modern.csv").write_text(target, encoding="utf-8")
        return (
            SourceConfig(path=str(folder / "legacy.csv")),
            SourceConfig(path=str(folder / "modern.csv")),
        )

    @staticmethod
    def _config(**settings: Any) -> DiffConfig:
        rules = [DiffRule(column_names=["amount"], absolute_tolerance=0.05)]
        return DiffConfig(primary_keys=["id"], rules=rules, **settings)

    @pytest.mark.parametrize(
        ("odd", "reason"),
        [
            pytest.param("010.50", _KEPT, id="leading-zero"),
            pytest.param("+10.50", _KEPT, id="plus-sign"),
            pytest.param("N/A", _NO_NUMBER, id="one-odd-value"),
        ],
    )
    @pytest.mark.parametrize("odd_side", ["source", "target"])
    def test_validate_with_schemas_says_why_each_side_is_text(
        self, tmp_path: Path, odd: str, reason: str, odd_side: str
    ) -> None:
        """Ensure the warning names what made the column text in each file, and what to set."""
        plain = "id,amount\n1,10.51\n2,3.10\n"
        held = f"id,amount\n1,{odd}\n2,3.10\n"
        sides = self._pair(tmp_path, *((held, plain) if odd_side == "source" else (plain, held)))
        other = "target" if odd_side == "source" else "source"
        reasons = {odd_side: reason, other: _OTHER_SIDE}

        findings = DiffEngine.check_configs(self._config(), *sides, schemas=True)

        assert [(finding.severity, finding.message) for finding in findings] == [
            (
                "warning",
                _tolerance_note("amount", "String", "String")
                + f" The source's csv file reads 'amount' as text because {reasons['source']}."
                + f" The target's csv file reads 'amount' as text because {reasons['target']}."
                + _AS_NUMBERS,
            )
        ]

    def test_a_run_says_why_too(self, tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
        """Ensure a run, where the tolerance is skipped, logs the same warning."""
        sides = self._pair(tmp_path, "id,amount\n1,010.50\n", "id,amount\n1,010.51\n")

        with caplog.at_level(logging.WARNING, logger="veridelta.engine"):
            result = DiffEngine.run_from_configs(self._config(), *sides)

        assert result.summary.changed_count == 1
        assert caplog.messages == [
            _tolerance_note("amount", "String", "String")
            + f" The source's csv file reads 'amount' as text because {_KEPT}."
            + f" The target's csv file reads 'amount' as text because {_KEPT}."
            + _AS_NUMBERS
        ]

    def test_a_side_that_is_no_csv_file_adds_no_reason(self, tmp_path: Path) -> None:
        """Ensure a CSV file against a Parquet file explains the CSV side alone."""
        (tmp_path / "legacy.csv").write_text("id,amount\n1,010.50\n", encoding="utf-8")
        pl.DataFrame({"id": [1], "amount": [10.5]}).write_parquet(tmp_path / "modern.parquet")

        findings = DiffEngine.check_configs(
            self._config(),
            SourceConfig(path=str(tmp_path / "legacy.csv")),
            SourceConfig(path=str(tmp_path / "modern.parquet")),
            schemas=True,
        )

        assert [finding.message for finding in findings] == [
            _tolerance_note("amount", "String", "Float64")
            + f" The source's csv file reads 'amount' as text because {_KEPT}."
            + _AS_NUMBERS
        ]

    def test_a_type_the_options_gave_adds_no_reason(self, tmp_path: Path) -> None:
        """Ensure text that `schema_overrides` asked for is not explained to its author."""
        source, target = self._pair(tmp_path, "id,amount\n1,10.50\n", "id,amount\n1,10.51\n")
        as_text = {"options": {"schema_overrides": {"amount": "String"}}}

        findings = DiffEngine.check_configs(
            self._config(),
            source.model_copy(update=as_text),
            target.model_copy(update=as_text),
            schemas=True,
        )

        assert [finding.message for finding in findings] == [
            _tolerance_note("amount", "String", "String")
        ]

    def test_a_renamed_column_is_explained_under_the_name_its_file_gives_it(
        self, tmp_path: Path
    ) -> None:
        """Ensure the reason follows a `rename_to` and a normalized header to the stored name."""
        sides = self._pair(tmp_path, "id,Amt\n1,010.50\n", "id,AMOUNT \n1,10.51\n")
        rules = [DiffRule(column_names=["amt"], rename_to="amount", absolute_tolerance=0.05)]
        config = DiffConfig(primary_keys=["id"], rules=rules, normalize_column_names=True)

        findings = DiffEngine.check_configs(config, *sides, schemas=True)

        assert [finding.message for finding in findings] == [
            _tolerance_note("amount", "String", "String")
            + f" The source's csv file reads 'Amt' as text because {_KEPT}."
            + f" The target's csv file reads 'AMOUNT ' as text because {_OTHER_SIDE}."
            + _AS_NUMBERS
        ]

    def test_only_a_tolerance_on_text_asks_why(self) -> None:
        """Ensure the reason ends a tolerance's note alone, and is asked for once a column."""
        asked: list[str] = []

        def why(column: str) -> str:
            asked.append(column)
            return " Because."

        config = DiffConfig.model_validate(
            {
                "primary_keys": ["id"],
                "rules": [
                    {
                        "column_names": ["x"],
                        "absolute_tolerance": 1,
                        "relative_tolerance": 0.1,
                        "value_map": {"a": "b"},
                    },
                    {"column_names": ["day"], "absolute_tolerance": 1},
                    {"column_names": ["n"], "case_insensitive": True},
                ],
            }
        )
        columns = [
            ("x", pl.Float64(), pl.String()),
            ("day", pl.Date(), pl.Date()),
            ("n", pl.Int64(), pl.Int64()),
        ]

        notes = skipped_settings(config, columns, why_text=why)

        assert asked == []
        assert [message.endswith(" Because.") for _, message in notes] == [False, False, False]
        text = [("x", pl.String(), pl.Float64()), *columns[1:]]
        notes = skipped_settings(config, text, why_text=why)
        assert asked == ["x"]
        assert [(path[-1], message.endswith(" Because.")) for path, message in notes] == [
            ("absolute_tolerance", True),
            ("relative_tolerance", True),
            ("absolute_tolerance", False),
            ("case_insensitive", False),
        ]

    def test_only_a_format_beside_text_asks_which_side_read_dates(self) -> None:
        """Ensure a `datetime_format` that reads one side alone is noted where a reader says why.

        The format reads text, so it is asked about only beside a side that
        holds text, and noted only where the caller names a side whose
        reader had read the column as dates before any rule.
        """
        asked: list[str] = []

        def why(column: str) -> str:
            asked.append(column)
            return "Because." if column == "read" else ""

        config = DiffConfig.model_validate(
            {
                "primary_keys": ["id"],
                "rules": [
                    {"column_names": [name], "datetime_format": "%m/%d/%Y"}
                    for name in ("read", "stored", "text", "dates")
                ],
            }
        )
        columns = [
            ("read", pl.String(), pl.Date()),
            ("stored", pl.Date(), pl.String()),
            ("text", pl.String(), pl.String()),
            ("dates", pl.Date(), pl.Date()),
        ]

        assert len(skipped_settings(config, columns)) == 1
        notes = skipped_settings(config, columns, why_dates=why)

        assert asked == ["read", "stored", "text"]
        assert notes == [
            (
                ("rules", 0, "datetime_format"),
                "rules[0] sets datetime_format on 'read', which holds String in the source and "
                "Date in the target, so the format reads the source alone. Because.",
            ),
            (
                ("rules", 3, "datetime_format"),
                "rules[3] sets datetime_format on 'dates', which holds Date in the source and "
                "Date in the target, so the setting does nothing there. It parses text alone.",
            ),
        ]

    def test_a_pattern_is_asked_which_side_read_dates_and_about_nothing_else(self) -> None:
        """Ensure a rule with a pattern gets the note on dates a reader read, and no other.

        That note speaks of one column's dates. Every other note names a
        setting that does nothing on the column's types, and a pattern is
        written for columns of several types, so it draws none of them.
        """
        config = DiffConfig.model_validate(
            {
                "primary_keys": ["id"],
                "rules": [
                    {"column_names": ["other"], "ignore": True},
                    {"pattern": ".+_on$", "datetime_format": "%m/%d/%Y", "absolute_tolerance": 1},
                ],
            }
        )
        columns = [
            ("paid_on", pl.Date(), pl.String()),
            ("sent_on", pl.Date(), pl.Date()),
            ("other", pl.Date(), pl.String()),
        ]

        assert skipped_settings(config, columns) == []
        assert skipped_settings(config, columns, why_dates=lambda column: f"Read {column}.") == [
            (
                ("rules", 1, "datetime_format"),
                "rules[1] sets datetime_format on 'paid_on', which holds Date in the source and "
                "String in the target, so the format reads the target alone. Read paid_on.",
            )
        ]
