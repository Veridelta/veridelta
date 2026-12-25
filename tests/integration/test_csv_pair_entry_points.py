# Copyright 2026 The Veridelta Contributors
# SPDX-License-Identifier: Apache-2.0

"""Hold every entry point that loads two sides to the types two CSV files settle together.

One file alone would read `zip` and `grade` as integers and `tag` and `amount`
as floats. The other file's zeros, its plus sign, and its `1E5` written as a
code make each column text there, so a comparison reads all four as text on
both sides. Each entry
point below shows it: the Python API, the command line, and the MCP server's
tools. An entry point that compared each file under its own types would
report a number against text, and propose nothing for it.
"""

from __future__ import annotations

import json
import sys
from typing import TYPE_CHECKING

import polars as pl
import pytest

from veridelta import cli
from veridelta.engine import DiffEngine
from veridelta.mcp_server import (
    Settings,
    check_configuration,
    propose_maps,
    read_rows,
    run_configuration,
    suggest,
)
from veridelta.models import DiffConfig, DiffRule, SourceConfig

if TYPE_CHECKING:
    from pathlib import Path

pytestmark = [pytest.mark.integration]

_ROWS = range(1, 31)
_GRADES = {"1": "01", "2": "02", "3": "03"}
_DIFFERING = {"zip": 1, "tag": 30, "grade": 30, "amount": 1}
"""The differing rows of each column: every `tag` and `grade`, and the one `zip` and the one
`amount` that the second file writes another way. Under each file's own types, every amount
would differ, since the float `1.5` is no longer the text `1.50`."""

_BOTH_TEXT = "'zip', which holds String in the source and String in the target"
"""How the warning about a tolerance names the types `zip` is compared under."""


@pytest.fixture
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Write the two files and a configuration with a tolerance on `zip`, and work there."""
    plain = "".join(f"{row},{100 + row},{row}e5,{row % 3 + 1},{row}.50\n" for row in _ROWS)
    coded = "".join(
        f"{row},{'00101' if row == 1 else 100 + row},{row}E5,0{row % 3 + 1},"
        f"{'+' if row == 1 else ''}{row}.50\n"
        for row in _ROWS
    )
    header = "id,zip,tag,grade,amount\n"
    (tmp_path / "legacy.csv").write_text(header + plain, encoding="utf-8")
    (tmp_path / "modern.csv").write_text(header + coded, encoding="utf-8")
    (tmp_path / "veridelta.yaml").write_text(
        "source: {path: legacy.csv}\ntarget: {path: modern.csv}\nprimary_keys: [id]\n"
        "rules:\n  - column_names: [zip]\n    absolute_tolerance: 1\n",
        encoding="utf-8",
    )
    monkeypatch.chdir(tmp_path)
    return tmp_path


def _sides() -> tuple[DiffConfig, SourceConfig, SourceConfig]:
    """Return the comparison of the two files, as the Python API takes it."""
    rules = [DiffRule(column_names=["zip"], absolute_tolerance=1)]
    return (
        DiffConfig(primary_keys=["id"], rules=rules),
        SourceConfig(path="legacy.csv"),
        SourceConfig(path="modern.csv"),
    )


def _output(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], *arguments: str
) -> tuple[str, str]:
    """Run `veridelta` with the arguments, and return what it printed and what it warned."""
    monkeypatch.setattr(sys, "argv", ["veridelta", *arguments])
    with pytest.raises(SystemExit):
        cli.main()
    captured = capsys.readouterr()
    return captured.out, captured.err


@pytest.mark.usefixtures("project")
class TestThePythonApi:
    """The four class methods of `DiffEngine` that take two sides."""

    def test_a_run_compares_text_with_text(self) -> None:
        """Ensure `run_from_configs` reads the column as text on both sides."""
        result = DiffEngine.run_from_configs(*_sides())

        assert result.changed.schema["zip_source"] == pl.String
        assert result.summary.column_mismatches == _DIFFERING

    def test_a_schema_check_names_the_types_a_run_compares(self) -> None:
        """Ensure `check_configs` with `schemas` warns about the types a run compares."""
        findings = DiffEngine.check_configs(*_sides(), schemas=True)

        assert [_BOTH_TEXT in finding.message for finding in findings] == [True]

    def test_suggest_proposes_a_rule_for_text(self) -> None:
        """Ensure `suggest_rules_from_configs` sees `1e5` against `1E5`, and not a float."""
        suggestions = DiffEngine.suggest_rules_from_configs(*_sides())

        assert [suggestion.settings for suggestion in suggestions] == [{"case_insensitive": True}]
        assert suggestions[0].column == "tag"

    def test_crosswalk_proposes_a_map_from_the_text(self) -> None:
        """Ensure `propose_value_maps_from_configs` maps `1` to `01`, and not an integer."""
        proposals = DiffEngine.propose_value_maps_from_configs(*_sides())

        assert [(proposal.column, proposal.value_map) for proposal in proposals] == [
            ("grade", _GRADES)
        ]


@pytest.mark.usefixtures("project")
class TestTheCommandLine:
    """The four commands that load two sides."""

    def test_run_takes_two_files(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """Ensure `veridelta run` on two files reports the one cell of `zip` that differs."""
        arguments = ("run", "legacy.csv", "modern.csv", "--key", "id", "--json", "--quiet")

        summary = json.loads(_output(monkeypatch, capsys, *arguments)[0])

        assert summary["column_mismatches"] == _DIFFERING

    def test_run_takes_a_configuration(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """Ensure `veridelta run` warns that the tolerance does nothing on the text."""
        printed, warned = _output(monkeypatch, capsys, "run", "--json", "--quiet")

        assert json.loads(printed)["column_mismatches"] == _DIFFERING
        assert _BOTH_TEXT in warned

    def test_validate_with_schemas(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """Ensure `veridelta validate --schemas` warns about the same types."""
        report = json.loads(_output(monkeypatch, capsys, "validate", "--schemas", "--json")[0])

        assert [_BOTH_TEXT in warning for warning in report["warnings"]] == [True]

    def test_suggest(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """Ensure `veridelta suggest` proposes the rule for text."""
        suggestions = json.loads(_output(monkeypatch, capsys, "suggest", "--json")[0])

        assert [(entry["column"], entry["settings"]) for entry in suggestions] == [
            ("tag", {"case_insensitive": True})
        ]

    def test_crosswalk(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """Ensure `veridelta crosswalk` proposes the map from the text."""
        proposals = json.loads(_output(monkeypatch, capsys, "crosswalk", "--json")[0])

        assert [(entry["column"], entry["value_map"]) for entry in proposals] == [
            ("grade", _GRADES)
        ]


class TestTheMcpServer:
    """The five tools that load two sides, on a server that may return row values."""

    @staticmethod
    def _settings(project: Path) -> Settings:
        return Settings((project,), allow_row_values=True)

    def test_run_comparison(self, project: Path) -> None:
        """Ensure `run_comparison` reports the one cell of `zip` that differs."""
        report = run_configuration(self._settings(project), "veridelta.yaml")

        assert report["column_mismatches"] == _DIFFERING

    def test_validate_config(self, project: Path) -> None:
        """Ensure `validate_config` with `schemas` warns about the types a run compares."""
        report = check_configuration(self._settings(project), "veridelta.yaml", schemas=True)

        assert [_BOTH_TEXT in warning for warning in report["warnings"]] == [True]

    def test_read_discrepancies(self, project: Path) -> None:
        """Ensure `read_discrepancies` returns the text each file holds, zeros and all."""
        report = read_rows(self._settings(project), "veridelta.yaml", "changed", limit=1)

        assert report["rows"][0]["zip_source"] == "101"
        assert report["rows"][0]["zip_target"] == "00101"

    def test_suggest_rules(self, project: Path) -> None:
        """Ensure `suggest_rules` proposes the rule for text."""
        report = suggest(self._settings(project), "veridelta.yaml")

        assert [(entry["column"], entry["settings"]) for entry in report["suggestions"]] == [
            ("tag", {"case_insensitive": True})
        ]

    def test_propose_value_maps(self, project: Path) -> None:
        """Ensure `propose_value_maps` proposes the map from the text."""
        report = propose_maps(self._settings(project), "veridelta.yaml")

        assert [(entry["column"], entry["value_map"]) for entry in report["proposals"]] == [
            ("grade", _GRADES)
        ]
