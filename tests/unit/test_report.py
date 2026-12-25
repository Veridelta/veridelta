# Copyright 2026 The Veridelta Contributors
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for the standalone HTML report generator."""

import base64
import json
import re
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from html.parser import HTMLParser
from pathlib import Path
from typing import Any

import jsonschema
import polars as pl
import pytest

from veridelta.engine import DiffEngine
from veridelta.exceptions import ConfigError
from veridelta.models import (
    AcceptedChange,
    Baseline,
    ColumnRules,
    ComparedSide,
    DiffConfig,
    DiffResult,
    DiffRule,
    DiffSummary,
    HashedFile,
    RunProvenance,
)
from veridelta.outputs import output_json_schema
from veridelta.report import (
    _RULE_PHRASES,
    _difference,
    _percent,
    render_html,
    render_markdown,
    write_html,
    write_markdown,
)

pytestmark = [pytest.mark.unit, pytest.mark.fast]


def _result() -> DiffResult:
    """Run a comparison with drift in one column.

    Returns:
        DiffResult: Result with one added, one removed, and one changed row.
    """
    src = pl.DataFrame({"id": [1, 2], "val": ["A", "B"]})
    tgt = pl.DataFrame({"id": [2, 3], "val": ["CHANGED", "C"]})
    return DiffEngine(DiffConfig(primary_keys=["id"]), src.lazy(), tgt.lazy()).run()


_CONFIG_SHA256 = "9f2c" + "0" * 56 + "e41a"
_COMMIT_SHA = "abc1234" + "0" * 33
_RUN_RECORD = RunProvenance(
    veridelta_version="0.41.2",
    started_at=datetime(2026, 10, 7, 8, 50, 13, tzinfo=UTC),
    config_file=HashedFile(path="veridelta.yaml", sha256=_CONFIG_SHA256),
    commit_sha=_COMMIT_SHA,
    working_tree_clean=True,
    ci_run_url="https://github.com/acme/orders/actions/runs/123",
)


_COMPARED = _RUN_RECORD.model_copy(
    update={
        "finished_at": datetime(2026, 10, 7, 8, 50, 21, tzinfo=UTC),
        "source": ComparedSide(type="file", name="exports/legacy.csv"),
        "target": ComparedSide(type="database", name=None),
        "primary_keys": ("order_id", "region"),
        "engine": "pushdown",
        "dialect": "postgres",
        "python_version": "3.12.3",
        "polars_version": "2.2.0",
        "platform": "Linux-6.8-x86_64",
    }
)
"""The record with what `veridelta run` adds about the sides, the engine, and the versions."""


def _recorded(result: DiffResult, record: RunProvenance) -> DiffResult:
    """Return the result with a run record on its summary, as `veridelta run` sets one."""
    return replace(result, summary=result.summary.model_copy(update={"provenance": record}))


class _Tables(HTMLParser):
    """Read each table's body cells as a browser with no JavaScript shows them."""

    def __init__(self) -> None:
        super().__init__()
        self.tables: dict[str, list[list[str]]] = {}
        self._region = ""
        self._cell: list[str] | None = None

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        """Start a table at its region, a row at `tr`, and a cell at `td`."""
        found = dict(attrs)
        if tag == "div" and found.get("role") == "region":
            self._region = found["aria-labelledby"] or ""
        elif tag == "tbody":
            self.tables[self._region] = []
        elif tag == "tr" and self._region in self.tables:
            self.tables[self._region].append([])
        elif tag == "td":
            self._cell = []

    def handle_endtag(self, tag: str) -> None:
        """Close a cell, or leave a table's region."""
        if tag == "td" and self._cell is not None:
            self.tables[self._region][-1].append("".join(self._cell))
            self._cell = None
        elif tag == "table":
            self._region = ""

    def handle_data(self, data: str) -> None:
        """Collect a cell's text, with entities already decoded."""
        if self._cell is not None:
            self._cell.append(data)


class _Tags(HTMLParser):
    """Read every tag as a browser does, for the checks a content security policy makes."""

    def __init__(self) -> None:
        super().__init__()
        self.found: list[tuple[str, list[tuple[str, str | None]]]] = []
        self.hazards: list[str] = []
        self.style = ""
        self._in_style = False

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        """Keep each tag with its attributes, and note what a strict policy would block."""
        self.found.append((tag, attrs))
        self._in_style = tag == "style"
        for name, value in attrs:
            if name.startswith("on") or name == "style":
                self.hazards.append(f"<{tag} {name}>")
            if value is not None and value.strip().lower().startswith("javascript:"):
                self.hazards.append(f"<{tag} {name}={value}>")

    def handle_endtag(self, tag: str) -> None:
        """Leave the style sheet."""
        if tag == "style":
            self._in_style = False

    def handle_data(self, data: str) -> None:
        """Collect the style sheet's text."""
        if self._in_style:
            self.style += data

    def named(self, name: str) -> list[list[tuple[str, str | None]]]:
        """Return the attributes of each tag with this name, in document order."""
        return [attrs for tag, attrs in self.found if tag == name]


def _rendered_rows(document: str) -> dict[str, list[list[str]]]:
    """Read the body rows of each table in a report, keyed by its heading's id.

    Args:
        document (str): Rendered HTML report.

    Returns:
        dict[str, list[list[str]]]: The text of each cell, row by row.
    """
    parser = _Tables()
    parser.feed(document)
    return parser.tables


def _changed_only(changed: pl.DataFrame) -> DiffResult:
    """Wrap a changed-rows frame in an otherwise empty result.

    Args:
        changed (pl.DataFrame): Rows to report as changed.

    Returns:
        DiffResult: Result whose added and removed tables are empty.
    """
    return DiffResult(
        summary=_result().summary,
        added=pl.DataFrame(),
        removed=pl.DataFrame(),
        changed=changed,
    )


class TestHTMLReport:
    """Validate the rendered document and its self-contained guarantee."""

    def test_it_renders_a_complete_document(self) -> None:
        """Ensure the output is a whole HTML file, not a fragment."""
        document = render_html(_result())

        assert document.startswith("<!DOCTYPE html>")
        assert document.rstrip().endswith("</html>")

    def test_it_references_nothing_external(self) -> None:
        """Ensure the report renders on an air-gapped CI runner.

        A CDN link degrades to unstyled text exactly when someone needs to
        read the report, so styles and script are inlined.
        """
        document = render_html(_result())

        assert "http://" not in document
        assert "https://github.com/Veridelta" in document or "https://" not in document
        assert not re.search(r"<link[^>]+href", document)
        assert not re.search(r"<script[^>]+src=", document)

    def test_it_is_one_inline_document_for_a_strict_content_security_policy(self) -> None:
        """Ensure an editor can show the report under a policy that allows one style and one script.

        The VS Code extension puts the report in a webview whose policy names
        one `<style>` and one `<script>` by nonce. So the document holds
        exactly one of each, bare of attributes, no tag carries an inline
        handler or a `style` attribute, no attribute value is a `javascript:`
        URL, the style sheet fetches nothing with `url(` or `@import`, and
        the charset meta the policy is inserted after appears once. Hostile
        data cannot change that, since it reaches the page as text.
        """
        hostile = DiffEngine(
            DiffConfig(primary_keys=["id"]),
            pl.DataFrame({"id": [1], "<script>x</script>": ["</script><img onerror=x>"]}).lazy(),
            pl.DataFrame({"id": [1], "<script>x</script>": ["<style>*{}</style>"]}).lazy(),
        ).run()

        for result in (_result(), hostile):
            tags = _Tags()
            tags.feed(render_html(result))

            assert tags.named("style") == [[]]
            assert tags.named("script") == [[]]
            assert tags.named("meta")[0] == [("charset", "utf-8")]
            assert tags.hazards == []
            assert "url(" not in tags.style.lower()
            assert "@import" not in tags.style

    def test_it_reports_the_verdict_and_headline_metrics(self) -> None:
        """Ensure a reader sees the outcome and the counts without scrolling to a table."""
        document = render_html(_result())

        assert "FAILED" in document
        assert "<span class='count'>0</span> matched" in document
        assert "<span class='count'>1</span> changed" in document

    def test_it_leads_with_the_verdict_in_words_and_how_much_differs(self) -> None:
        """Ensure the banner states the verdict as a word, with a glyph a screen reader skips.

        The headline says how many rows differ, their share of the source rows,
        and the threshold that share was held to, so a reader knows how far the
        run is from passing.
        """
        document = render_html(_result())

        banner = document[document.index('class="banner fail"') : document.index("</section>")]
        assert '<p class="verdict fail" id="verdict">FAILED</p>' in banner
        assert '<span class="glyph" aria-hidden="true">&#10005;</span>' in banner
        assert (
            '<p class="headline">3 rows differ, more than the 2 source rows, since rows only '
            "in the target count too, above the threshold of 0%. 1 column drifts.</p>"
        ) in banner

    @pytest.mark.parametrize(
        ("overrides", "headline"),
        [
            pytest.param(
                {
                    "added_count": 0,
                    "removed_count": 0,
                    "changed_count": 0,
                    "column_mismatches": {},
                    "is_match": True,
                },
                "Every row matches.",
                id="perfect",
            ),
            pytest.param(
                {
                    "added_count": 1,
                    "removed_count": 0,
                    "changed_count": 0,
                    "column_mismatches": {},
                    "is_match": True,
                    "threshold": 0.01,
                },
                "1 row differs, 0.1% of the 1,000 source rows, within the threshold of 1%.",
                id="within-threshold",
            ),
            pytest.param(
                {"accepted_count": 4},
                "10 rows differ, 1% of the 1,000 source rows, above the threshold of 0%. "
                "2 columns drift. 4 more rows were accepted by the baseline.",
                id="accepted",
            ),
            pytest.param(
                {"accepted_count": 1, "threshold": 0.00005},
                "10 rows differ, 1% of the 1,000 source rows, above the threshold of 0.005%. "
                "2 columns drift. 1 more row was accepted by the baseline.",
                id="one-accepted",
            ),
            pytest.param(
                {"ignored_columns": ["updated_at"], "target_only_columns": ["loaded_at"]},
                "10 rows differ, 1% of the 1,000 source rows, above the threshold of 0%. "
                "2 columns drift. 2 columns were not compared.",
                id="columns-left-out",
            ),
            pytest.param(
                {"total_rows_source": 1, "total_rows_target": 9},
                "10 rows differ, more than the 1 source row, since rows only in the target "
                "count too, above the threshold of 0%. 2 columns drift.",
                id="more-than-the-source",
            ),
        ],
    )
    def test_its_headline_says_how_much_differs(
        self, overrides: dict[str, object], headline: str
    ) -> None:
        """Ensure the headline reads as a sentence for a match, a pass within the threshold, and a baseline."""
        document = render_html(_with_summary(_summary(**overrides)))

        assert f'<p class="headline">{headline}</p>' in document

    @pytest.mark.parametrize(
        ("scope", "headline"),
        [
            pytest.param(
                {"accepted_count": 4},
                "No row differs outside the 4 rows of drift the baseline accepts.",
                id="accepted",
            ),
            pytest.param(
                {"accepted_count": 1, "source_only_columns": ["legacy"]},
                "No row differs outside the 1 row of drift the baseline accepts. "
                "1 column was not compared.",
                id="accepted-and-left-out",
            ),
            pytest.param(
                {"ignored_columns": ["email"], "source_only_columns": ["internal_note"]},
                "Every compared value matches. 2 columns were not compared.",
                id="left-out",
            ),
        ],
    )
    def test_every_row_matches_is_said_only_of_a_complete_match(
        self, scope: dict[str, object], headline: str
    ) -> None:
        """Ensure a run that set drift or columns aside says so where it would claim a match.

        The headline is what a reviewer pastes into a checklist, so it claims
        no more than the run checked, in the report and in the Markdown summary.
        """
        clean = {"added_count": 0, "removed_count": 0, "changed_count": 0, "column_mismatches": {}}
        result = _with_summary(_summary(**clean, is_match=True, **scope))

        page = render_html(result)
        summary = render_markdown(result)

        assert f'<p class="headline">{headline}</p>' in page
        assert "Every row matches" not in page
        assert f"\n\n{headline}\n\n" in summary
        assert "Perfect Match" not in summary
        assert "Every row matches" not in summary

    def test_it_marks_a_pass_with_a_check(self) -> None:
        """Ensure a passing run shows its own glyph, beside the word."""
        document = render_html(_with_summary(_summary(is_match=True)))

        assert '<p class="verdict pass" id="verdict">PASSED</p>' in document
        assert '<span class="glyph" aria-hidden="true">&#10003;</span>' in document

    @pytest.mark.parametrize(
        ("threshold", "filled", "tick"),
        [
            # A threshold of zero scales the meter to the whole, with the tick at its start.
            pytest.param(0.0, "1.0", "0.0", id="zero"),
            # A threshold the ratio stays under scales the meter to four times the threshold.
            pytest.param(0.02, "12.5", "25.0", id="room-left"),
            # A ratio past four times the threshold fills the meter, and the tick moves in.
            pytest.param(0.001, "100.0", "10.0", id="far-over"),
        ],
    )
    def test_it_draws_the_ratio_against_the_threshold_by_width(
        self, threshold: float, filled: str, tick: str
    ) -> None:
        """Ensure the meter is drawn by attributes, never a style the policy refuses.

        The summary's ratio is 10 in 1,000, so 1%.
        """
        document = render_html(_with_summary(_summary(threshold=threshold)))

        assert f'<rect class="filled" width="{filled}" height="8"></rect>' in document
        assert f'<rect class="tick" x="{tick}" width="0.6" height="8"></rect>' in document

    def test_it_draws_no_meter_for_a_perfect_match(self) -> None:
        """Ensure a run with nothing to measure shows no empty meter."""
        summary = _summary(
            added_count=0, removed_count=0, changed_count=0, column_mismatches={}, is_match=True
        )

        assert 'class="meter"' not in render_html(_with_summary(summary))

    @pytest.mark.parametrize(
        ("ratio", "places", "text"),
        [
            pytest.param(0.125, 2, "12.5%", id="half"),
            pytest.param(0.01, 2, "1%", id="whole"),
            pytest.param(1.0, 2, "100%", id="all"),
            pytest.param(1.5, 2, "150%", id="over"),
            pytest.param(0.0, 4, "0%", id="zero"),
            pytest.param(0.000001, 2, "under 0.01%", id="tiny"),
            pytest.param(0.000001, 4, "0.0001%", id="tiny-with-places"),
            pytest.param(1 / 3, 2, "33.33%", id="third"),
        ],
    )
    def test_it_writes_a_ratio_as_a_short_percentage(
        self, ratio: float, places: int, text: str
    ) -> None:
        """Ensure a percentage drops its trailing zeros, and a tiny one never reads as zero."""
        assert _percent(ratio, places) == text

    def test_it_ranks_drift_with_each_columns_share_of_changed_rows(self) -> None:
        """Ensure each drifting column shows its share in words beside a bar a screen reader skips.

        A result with no record of its rules and no values shows the drift alone.
        """
        tables = _Tables()
        tables.feed(render_html(_with_summary(_summary())))

        assert tables.tables["columns"] == [
            ["amount", "4", "80%"],
            ["status", "1", "20%"],
        ]
        document = render_html(_with_summary(_summary()))
        assert '<rect class="filled" width="80.0" height="6"></rect>' in document

    def test_it_groups_the_rows_by_kind_for_the_script_to_make_tabs(self) -> None:
        """Ensure each kind of row sits in its own section, named and counted, in reading order."""
        document = render_html(_with_summary(_summary()))

        sections = re.findall(
            r"<section class='kind' id='([\w-]+)' data-kind='([^']+)' data-count='(\d+)'>", document
        )
        assert sections == [
            ("changed-rows-panel", "Changed rows", "5"),
            ("added-rows-panel", "Added rows", "3"),
            ("removed-rows-panel", "Removed rows", "2"),
        ]
        assert "role', 'tablist'" in document

    def test_it_renders_every_row_in_the_markup(self) -> None:
        """Ensure the rows show without JavaScript, as a screen reader reads a table."""
        document = render_html(_result())

        assert _rendered_rows(document) == {
            "columns": [["val", "exactly", "1", "100%", "a single value"]],
            "mismatched-values": [["2", "val", "B", "≠ CHANGED", ""]],
            "changed-rows": [["2", "source B≠ target CHANGED", "val"]],
            "added-rows": [["3", "C"]],
            "removed-rows": [["1", "A"]],
        }
        assert "<script type=" not in document

    def test_it_writes_floats_and_nested_values_as_text(self) -> None:
        """Ensure NaN, infinities, and list and struct cells read as their values.

        The browser used to draw a struct as `[object Object]`, and a list as its
        items joined by commas.
        """
        changed = pl.DataFrame(
            {
                "id": [1, 2, 3],
                "ratio": [float("nan"), float("inf"), float("-inf")],
                "samples": [[0.5, float("nan")], [], [1.0]],
                "pair": [{"a": float("inf")}, {"a": 1.0}, {"a": None}],
            }
        )

        rows = _rendered_rows(render_html(_changed_only(changed)))["changed-rows"]

        assert rows == [
            ["1", "nan", "[0.5, nan]", "{'a': inf}"],
            ["2", "inf", "[]", "{'a': 1.0}"],
            ["3", "-inf", "[1.0]", "{'a': None}"],
        ]

    def test_it_writes_large_integers_in_full(self) -> None:
        """Ensure a large identifier shows every digit, never a rounded number."""
        big = 2**53 + 1
        changed = pl.DataFrame({"id": [big, -big, 7]})

        rows = _rendered_rows(render_html(_changed_only(changed)))["changed-rows"]

        assert rows == [[str(big)], [str(-big)], ["7"]]

    def test_it_marks_a_missing_value_and_writes_booleans_in_lowercase(self) -> None:
        """Ensure a null reads as `null`, styled apart from the text `null`."""
        changed = pl.DataFrame({"id": [1, 2], "flag": [True, None], "note": ["null", None]})

        document = render_html(_changed_only(changed))

        assert _rendered_rows(document)["changed-rows"] == [
            ["1", "true", "null"],
            ["2", "null", "null"],
        ]
        assert document.count("<td class='null'>null</td>") == 2

    def test_it_puts_the_page_in_a_main_landmark(self) -> None:
        """Ensure a screen reader's list of landmarks leads to the report."""
        document = render_html(_result())

        assert document.count("<main>") == 1
        assert document.index("<main>") < document.index("<h1>")
        assert document.index("</table>", document.index("removed-rows")) < document.index(
            "</main>"
        )

    def test_it_names_each_table_after_its_heading_and_lets_the_keyboard_scroll_it(
        self,
    ) -> None:
        """Ensure each table sits in a focusable region its heading names.

        A wide table scrolls sideways, and a keyboard reaches the scroll only
        through a focusable element.
        """
        document = render_html(_result())

        regions = re.findall(
            r"<div class='wrap' role='region' aria-labelledby='([a-z-]+)' tabindex='0'>",
            document,
        )

        assert regions == [
            "columns",
            "mismatched-values",
            "changed-rows",
            "added-rows",
            "removed-rows",
        ]
        for heading_id in regions:
            assert re.search(rf"<h[23] id=['\"]{heading_id}['\"]>", document), heading_id
        assert document.count("<div class='wrap'") == len(regions)
        assert "<th scope='col'>id</th>" in document

    def test_it_pages_a_long_table_with_named_buttons_and_a_live_status(self) -> None:
        """Ensure each pager says which table it pages, and announces the page it shows.

        The pager starts hidden, so a reader without JavaScript sees every row
        and no buttons that do nothing.
        """
        changed = pl.DataFrame({"id": list(range(30))})

        document = render_html(_changed_only(changed))

        assert len(_rendered_rows(document)["changed-rows"]) == 30
        assert "<div data-table data-page-size='25' data-unit='rows'>" in document
        # The pager's own `display: flex` would otherwise override `hidden`.
        assert ".pager[hidden] { display: none; }" in document
        assert (
            "<div class='pager' hidden>"
            "<button type='button' aria-label='Previous page of changed rows'>Previous</button>"
            "<button type='button' aria-label='Next page of changed rows'>Next</button>"
            "<span class='status' role='status'>Page 1 of 2 &middot; 30 rows</span></div>"
        ) in document

    def test_it_shows_no_pager_for_a_table_of_one_page(self) -> None:
        """Ensure a short table carries no buttons that could never move."""
        changed = pl.DataFrame({"id": list(range(25))})

        document = render_html(_changed_only(changed))

        assert len(_rendered_rows(document)["changed-rows"]) == 25
        assert "class='pager'" not in document

    def test_it_rejects_a_negative_row_cap(self) -> None:
        """Ensure a negative cap fails rather than embedding all but the last rows."""
        with pytest.raises(ConfigError, match="max_rows"):
            render_html(_result(), max_rows=-5)

    def test_it_caps_embedded_rows_and_says_so(self) -> None:
        """Ensure a large diff cannot produce an unopenable file.

        Without the cap, a ten-million-row comparison would embed every row.
        Truncating silently would be worse than not truncating at all, so the
        report states the count it is showing against the total.
        """
        src = pl.DataFrame({"id": list(range(50)), "val": ["A"] * 50})
        tgt = pl.DataFrame({"id": list(range(50)), "val": ["B"] * 50})
        result = DiffEngine(DiffConfig(primary_keys=["id"]), src.lazy(), tgt.lazy()).run()

        document = render_html(result, max_rows=10)

        assert len(_rendered_rows(document)["changed-rows"]) == 10
        assert "Showing the first 10 of 50 rows" in document

    def test_it_caps_the_added_rows_and_says_so(self) -> None:
        """Ensure a table of whole rows stops at the cap and states the count it left out."""
        result = _drifted({"id": [1], "v": ["a"]}, {"id": [1, 2, 3, 4], "v": ["a", "b", "c", "d"]})

        document = render_html(result, max_rows=2)

        assert len(_rendered_rows(document)["added-rows"]) == 2
        assert "Showing the first 2 of 3 rows." in document

    def test_it_lists_no_values_under_a_cap_of_zero(self) -> None:
        """Ensure a report asked for no rows says so in place of each table, and still renders."""
        document = render_html(_result(), max_rows=0)

        assert "No mismatched values." in document
        assert "Showing the first 0 of 1 rows." in document
        assert "mismatched-values" not in _rendered_rows(document)

        """Ensure nobody reads a primary-key table as though it held values."""
        summary = DiffSummary(
            total_rows_source=2,
            total_rows_target=2,
            added_count=0,
            removed_count=0,
            changed_count=1,
            is_match=False,
        )
        result = DiffResult(
            summary=summary,
            added=pl.DataFrame({"id": []}),
            removed=pl.DataFrame({"id": []}),
            changed=pl.DataFrame({"id": [2]}),
            primary_keys=("id",),
            compared_columns=("val",),
            keys_only=True,
        )

        document = render_html(result)

        assert "primary keys rather than values" in document
        # Postgres and DuckDB push down too, so the note names no warehouse.
        assert "ran as pushdown, inside the database that stores both tables" in document
        assert "warehouse" not in document

    def test_it_omits_the_keys_only_note_for_a_local_run(self) -> None:
        """Ensure the caveat appears only where it applies."""
        assert "primary keys rather than values" not in render_html(_result())

    def test_it_shows_sampled_values_for_a_pushdown_run(self) -> None:
        """Ensure a fetched sample replaces the changed keys and says how much it shows."""
        summary = DiffSummary(
            total_rows_source=5,
            total_rows_target=5,
            added_count=0,
            removed_count=0,
            changed_count=3,
            is_match=False,
        )
        result = DiffResult(
            summary=summary,
            added=pl.DataFrame({"id": []}),
            removed=pl.DataFrame({"id": []}),
            changed=pl.DataFrame({"id": [2, 3, 4]}),
            primary_keys=("id",),
            compared_columns=("val",),
            keys_only=True,
            changed_sample=pl.DataFrame(
                {
                    "id": [2, 3],
                    "val_source": ["b", "c"],
                    "val_target": ["B", "C"],
                    "val_is_match": [False, False],
                }
            ),
        )

        document = render_html(result)

        assert "values for the first 2 of 3" in document
        assert "primary keys rather than values" not in document
        assert "<th scope='col'>val</th><th scope='col'>Differs in</th>" in document
        assert _rendered_rows(document)["changed-rows"] == [
            ["2", "source b≠ target B", "val"],
            ["3", "source c≠ target C", "val"],
        ]

    def test_it_handles_a_perfect_match(self) -> None:
        """Ensure empty frames render as an explicit statement, not a broken table."""
        frame = pl.DataFrame({"id": [1], "val": ["A"]})
        result = DiffEngine(DiffConfig(primary_keys=["id"]), frame.lazy(), frame.lazy()).run()

        document = render_html(result)

        assert "PASSED" in document
        assert "No rows." in document
        assert "No column-level drift, and every compared column is compared exactly." in document

    @pytest.mark.parametrize(
        ("column", "value", "raw", "escaped"),
        [
            # Column names reach the table header as text, so an unescaped name parses as markup.
            pytest.param(
                "<script>x</script>", "A", "<script>x</script>_source", "&lt;script&gt;", id="name"
            ),
            # Values reach the table cells as text, so an unescaped value parses as markup.
            pytest.param(
                "val",
                "</script><img onerror=x>",
                "</script><img",
                "&lt;/script&gt;&lt;img onerror=x&gt;",
                id="cell",
            ),
        ],
    )
    def test_it_escapes_markup_in_the_data(
        self, column: str, value: str, raw: str, escaped: str
    ) -> None:
        """Ensure a column name or a value cannot inject markup into the document."""
        src = pl.DataFrame({"id": [1], column: [value]})
        tgt = pl.DataFrame({"id": [1], column: ["B"]})
        result = DiffEngine(DiffConfig(primary_keys=["id"]), src.lazy(), tgt.lazy()).run()

        document = render_html(result)

        assert raw not in document
        assert escaped in document

    def test_it_names_the_run_in_the_header_and_lists_the_record_at_the_foot(self) -> None:
        """Ensure the title line says what ran, and links to the whole record under the rows.

        The record's hashes and CI link matter to an auditor after the verdict,
        so they sit last, and the header names the version, the configuration,
        and a short commit.
        """
        page = render_html(_recorded(_result(), _RUN_RECORD))

        header = page[page.index('<header class="top">') : page.index("</header>")]
        assert "Veridelta 0.41.2" in header
        assert "<code>veridelta.yaml</code>" in header
        assert f"commit <code>{_COMMIT_SHA[:7]}</code>" in header
        assert _COMMIT_SHA not in header
        assert '<a href="#run-record">Run record</a>' in header
        record = page[page.index('id="run-record"') :]
        record = record[: record.index("</dl>")]
        assert page.index('class="kinds"') < page.index('id="run-record"')
        assert "veridelta.yaml" in record
        assert _CONFIG_SHA256 in record
        assert _COMMIT_SHA in record
        assert "tracked files match this commit" in record
        assert '<a href="https://github.com/acme/orders/actions/runs/123">' in record
        assert "Veridelta 0.41.2" in record

    @pytest.mark.parametrize(
        ("clean", "words"),
        [
            pytest.param(False, "tracked files differ from this commit", id="dirty"),
            pytest.param(None, "whether tracked files match is unknown", id="unknown"),
        ],
    )
    def test_it_says_whether_the_tree_matched_the_commit(
        self, clean: bool | None, words: str
    ) -> None:
        """Ensure a run from changed files says so, in words."""
        record = _RUN_RECORD.model_copy(update={"working_tree_clean": clean})

        assert words in render_html(_recorded(_result(), record))

    def test_it_says_what_the_run_record_lacks(self) -> None:
        """Ensure an empty field reads as absent, so a reviewer never guesses at it."""
        record = RunProvenance(veridelta_version="0.41.2", started_at=_RUN_RECORD.started_at)

        page = render_html(_recorded(_result(), record))

        assert page.count("None recorded") == 9

    def test_it_says_what_was_compared_and_what_computed_the_verdict(self) -> None:
        """Ensure the record names both sides, the keys, the engine, the versions, and the end."""
        page = render_html(_recorded(_result(), _COMPARED))

        record = page[page.index('id="run-record"') :]
        record = record[: record.index("</dl>")]
        for shown in (
            "<dt>Source</dt><dd><code>exports/legacy.csv</code> &middot; type <code>file</code>",
            "<dt>Target</dt><dd>not named &middot; type <code>database</code>",
            "<dt>Primary keys</dt><dd><code>order_id</code>, <code>region</code>",
            "<dt>Engine</dt><dd>pushdown, in postgres SQL",
            "started 2026-10-07 08:50:13 UTC, finished 2026-10-07 08:50:21 UTC",
            "<dt>Environment</dt><dd>Python 3.12.3, Polars 2.2.0, Linux-6.8-x86_64",
        ):
            assert shown in record
        assert "None recorded" not in record.split("<dt>Baseline</dt>")[0]

    def test_it_names_a_local_engine_alone(self) -> None:
        """Ensure a local run names its engine with no dialect."""
        record = _COMPARED.model_copy(update={"engine": "local", "dialect": None})

        assert "<dt>Engine</dt><dd>local</dd>" in render_html(_recorded(_result(), record))

    def test_it_escapes_a_hostile_name_key_and_version_in_the_run_record(self) -> None:
        """Ensure a side's name, a key, and a version are text, never markup."""
        hostile = "<img src=x onerror=alert(1)>"
        record = _COMPARED.model_copy(
            update={
                "source": ComparedSide(type="file", name=hostile),
                "primary_keys": (hostile,),
                "python_version": hostile,
                "polars_version": hostile,
                "platform": hostile,
            }
        )

        page = render_html(_recorded(_result(), record))

        tags = _Tags()
        tags.feed(page)
        assert tags.hazards == []
        assert "<img src=x" not in page
        assert page.count("&lt;img src=x onerror=alert(1)&gt;") == 5

    def test_it_escapes_a_hostile_path_in_the_run_record(self) -> None:
        """Ensure a configuration path is text, never markup."""
        hostile = HashedFile(path="<img src=x onerror=alert(1)>.yaml", sha256=_CONFIG_SHA256)
        record = _RUN_RECORD.model_copy(update={"config_file": hostile, "baseline_file": hostile})

        page = render_html(_recorded(_result(), record))

        tags = _Tags()
        tags.feed(page)
        assert tags.hazards == []
        assert "<img src=x" not in page
        assert "&lt;img src=x onerror=alert(1)&gt;.yaml" in page

    def test_it_shows_no_run_record_without_one(self) -> None:
        """Ensure a result from Python, which has no record, shows no empty section or link."""
        page = render_html(_result())

        assert "run-record" not in page
        assert re.search(r'<p class="sub">Generated \d{4}-\d\d-\d\d [\d:]+ UTC</p>', page)

    def test_it_names_what_the_header_has_and_leaves_out_the_rest(self) -> None:
        """Ensure a record without a configuration or a commit shows neither in the header."""
        record = RunProvenance(veridelta_version="0.41.2", started_at=_RUN_RECORD.started_at)

        page = render_html(_recorded(_result(), record))

        header = page[page.index('<header class="top">') : page.index("</header>")]
        assert 'Veridelta 0.41.2 &middot; <a href="#run-record">Run record</a>' in header
        assert "commit" not in header
        assert "<code>" not in header

    def test_it_carries_the_symbol_inside_the_page(self) -> None:
        """Ensure the brand's symbol is embedded, decorative, and small.

        A data URI keeps the file standalone, an empty `alt` keeps it out of a
        screen reader's way, and the size bound keeps the page light.
        """
        document = render_html(_result())

        found = re.search(
            r'<img class="symbol" src="data:image/png;base64,([A-Za-z0-9+/=]+)" alt="" '
            r'width="69" height="64">',
            document,
        )
        assert found
        image = base64.b64decode(found.group(1))
        assert image.startswith(b"\x89PNG")
        assert len(image) < 10_000
        assert document.count("data:image") == 1

        """Ensure the page follows the system's theme, and the script's control overrides it.

        The dark tokens apply under the system's preference unless the control
        chose light, and under the control's dark choice whatever the system says.
        """
        tags = _Tags()
        tags.feed(render_html(_result()))

        assert "@media (prefers-color-scheme: dark)" in tags.style
        assert ':root:not([data-theme="light"])' in tags.style
        assert ':root[data-theme="dark"]' in tags.style
        assert tags.style.count("--bg: #0d1117") == 2
        assert "const key = 'veridelta-theme';" in render_html(_result())

    def test_it_writes_the_file_and_creates_parent_directories(self, tmp_path: Path) -> None:
        """Ensure a nested output path does not require pre-creating the tree."""
        destination = tmp_path / "reports" / "nested" / "diff.html"

        written = write_html(_result(), destination)

        assert written == destination
        assert destination.read_text(encoding="utf-8").startswith("<!DOCTYPE html>")


def _summary(**overrides: object) -> DiffSummary:
    """Build a summary with drift, overridable per field."""
    fields: dict[str, object] = {
        "total_rows_source": 1000,
        "total_rows_target": 1001,
        "added_count": 3,
        "removed_count": 2,
        "changed_count": 5,
        "column_mismatches": {"amount": 4, "status": 1},
        "is_match": False,
    }
    fields.update(overrides)
    return DiffSummary.model_validate(fields)


def _with_summary(summary: DiffSummary, *, keys_only: bool = False) -> DiffResult:
    """Wrap a summary in a result with empty row frames."""
    empty = pl.DataFrame({"id": pl.Series([], dtype=pl.Int64)})
    return DiffResult(
        summary=summary,
        added=empty,
        removed=empty,
        changed=empty,
        primary_keys=("id",),
        compared_columns=tuple(summary.column_mismatches),
        keys_only=keys_only,
    )


_SUMMARY_COMMENT = re.compile(r"\n<!-- veridelta-summary (\S+)\n(.+)\n-->\n\Z")
"""The comment that ends a Markdown summary: its schema's URL, then the JSON on one line."""


def _visible(document: str) -> str:
    """Return the part of a Markdown summary a reader sees, before its JSON comment."""
    found = _SUMMARY_COMMENT.search(document)
    assert found, "The summary does not end with its JSON comment."
    return document[: found.start()]


def _comment_json(document: str) -> Any:
    """Parse the JSON in the comment that ends a Markdown summary, as an agent would."""
    found = _SUMMARY_COMMENT.search(document)
    assert found, "The summary does not end with its JSON comment."
    assert found.group(1) == "https://veridelta.github.io/veridelta/schema/run.schema.json"
    return json.loads(found.group(2))


class TestMarkdownSummary:
    """Validate the Markdown summary CI posts to job summaries and pull requests."""

    def test_it_reports_the_verdict_and_every_count(self) -> None:
        """Ensure the summary carries what a reviewer needs without the HTML report."""
        document = render_markdown(_with_summary(_summary()))

        assert document.startswith("### Veridelta: FAILED\n")
        for row in (
            "| Match rate | 99.0% |",
            "| Source rows | 1,000 |",
            "| Target rows | 1,001 |",
            "| Volume shift | +1 |",
            "| Added | 3 |",
            "| Removed | 2 |",
            "| Changed | 5 |",
        ):
            assert row in document
        assert document.index("| `amount` | 4 |") < document.index("| `status` | 1 |")
        # Markdown setext underlines would turn the plain-text report into headings.
        assert "===" not in _visible(document)

    def test_it_marks_a_perfect_match(self) -> None:
        """Ensure a clean run reads as clean, with no drift table."""
        summary = _summary(
            added_count=0, removed_count=0, changed_count=0, column_mismatches={}, is_match=True
        )

        document = render_markdown(_with_summary(summary))

        assert document.startswith("### Veridelta: PASSED (Perfect Match)\n")
        assert "No column-level drift." in document

    def test_it_caps_the_drift_table_at_the_report_limit(self) -> None:
        """Ensure a wide drift lists the top columns and says how many it left out."""
        mismatches = {f"col_{index}": index for index in range(1, 8)}
        summary = _summary(column_mismatches=mismatches, report_limit=3)

        document = render_markdown(_with_summary(summary))

        assert "| `col_7` | 7 |" in document
        assert "| `col_5` | 5 |" in document
        assert "| `col_4` |" not in document
        assert "Showing the top 3 of 7 columns with drift." in document

    def test_it_leaves_out_the_drift_section_when_the_limit_is_zero(self) -> None:
        """Ensure `report_top_columns_limit: 0` hides column names, as in the text report."""
        document = render_markdown(_with_summary(_summary(report_limit=0)))

        assert "amount" not in document
        assert "drift" not in document.lower()

    def test_it_says_when_artifacts_hold_primary_keys_only(self) -> None:
        """Ensure a pushdown run is not mistaken for one that extracted rows."""
        document = render_markdown(_with_summary(_summary(), keys_only=True))

        assert "primary keys only" in document
        assert "> Pushdown compared these tables inside the database that stores them" in document
        assert "warehouse" not in document.lower()

    @pytest.mark.parametrize(
        ("column", "cell"),
        [
            pytest.param("a|b", r"`a\|b`", id="pipe"),
            pytest.param("we`ird", "``we`ird``", id="backtick"),
            pytest.param("`edge`", "`` `edge` ``", id="edge-backticks"),
            pytest.param("<!-- veridelta:x -->", "`<!-- veridelta:x -->`", id="marker"),
            pytest.param("__bold__", "`__bold__`", id="emphasis"),
            pytest.param("line\nbreak", "`line break`", id="newline"),
            pytest.param(
                "a\x1b[2K\x1b[32mmatch\x1b[0m", r"`a\x1b[2K\x1b[32mmatch\x1b[0m`", id="escapes"
            ),
            pytest.param("bell\x07back\x08tab\t", r"`bell\x07back\x08tab\t`", id="control"),
            pytest.param("left\u202eright", r"`left\u202eright`", id="direction-override"),
        ],
    )
    def test_it_keeps_column_names_from_breaking_the_markdown(self, column: str, cell: str) -> None:
        """Ensure a column name renders as literal text inside its table cell.

        Column names come from the data, and the summary is posted to pull
        requests, so a name must never close the table, start a comment that
        could spoof the sticky-comment marker, or turn into formatting. A CI
        job can also print the summary to its log, as the GitLab template
        does, so a control character is written as its escape, which no
        terminal acts on.
        """
        document = render_markdown(_with_summary(_summary(column_mismatches={column: 2})))

        assert f"| {cell} | 2 |" in document

    def test_it_names_the_run_record_under_the_counts(self) -> None:
        """Ensure the pull request comment names the configuration's hash, the commit, and the run."""
        text = render_markdown(_recorded(_result(), _RUN_RECORD))

        line = next(line for line in text.splitlines() if line.startswith("Run record:"))
        assert line == (
            f"Run record: `veridelta.yaml` SHA-256 `{_CONFIG_SHA256}`, "
            f"commit `{_COMMIT_SHA}`, "
            "[CI run](https://github.com/acme/orders/actions/runs/123)."
        )

    def test_it_names_the_baseline_in_the_run_record(self) -> None:
        """Ensure the baseline's hash follows the configuration's, so accepted drift is traceable."""
        baseline = HashedFile(path="accepted.json", sha256="1" * 64)
        record = _RUN_RECORD.model_copy(update={"baseline_file": baseline})

        text = render_markdown(_recorded(_result(), record))

        assert f"baseline `accepted.json` SHA-256 `{'1' * 64}`" in text

    def test_it_keeps_a_path_from_breaking_the_run_record(self) -> None:
        """Ensure a backtick in a path cannot end its code span."""
        hostile = HashedFile(path="a`b.yaml", sha256=_CONFIG_SHA256)
        record = _RUN_RECORD.model_copy(update={"config_file": hostile})

        text = render_markdown(_recorded(_result(), record))

        assert "``a`b.yaml``" in text

    def test_it_says_what_was_compared_under_the_run_record(self) -> None:
        """Ensure a second line names the sides, the keys, the engine, and the versions."""
        text = render_markdown(_recorded(_result(), _COMPARED))

        line = next(line for line in text.splitlines() if line.startswith("Compared:"))
        assert line == (
            "Compared: source `exports/legacy.csv` (file); target not named (database); "
            "primary keys `order_id`, `region`; engine pushdown, in postgres SQL; "
            "Python `3.12.3`, Polars `2.2.0`, `Linux-6.8-x86_64`."
        )
        assert text.index("Run record:") < text.index("Compared:")

    def test_it_says_what_was_compared_without_a_hash_or_a_commit(self) -> None:
        """Ensure a record with the sides alone still names them, as code no name can break."""
        record = RunProvenance(
            veridelta_version="0.41.2",
            started_at=_RUN_RECORD.started_at,
            source=ComparedSide(type="file", name="a`b.csv"),
            engine="local",
        )

        text = render_markdown(_recorded(_result(), record))

        assert "Run record:" not in text
        assert "Compared: source ``a`b.csv`` (file); engine local." in text

    def test_it_leaves_out_an_empty_run_record(self) -> None:
        """Ensure a record with nothing to trace adds no line, and no record adds none."""
        empty = RunProvenance(veridelta_version="0.41.2", started_at=_RUN_RECORD.started_at)

        lines = render_markdown(_recorded(_result(), empty)).splitlines()

        assert not [line for line in lines if line.startswith(("Run record:", "Compared:"))]
        assert "- Compared: 1 column: `val`" in lines
        assert "Run record:" not in render_markdown(_result())

    def test_its_json_carries_the_run_record(self) -> None:
        """Ensure the hidden comment holds the record, valid under the run schema."""
        result = _recorded(_result(), _RUN_RECORD)

        printed = _comment_json(render_markdown(result))

        assert printed["provenance"] == json.loads(_RUN_RECORD.model_dump_json())
        jsonschema.Draft202012Validator(output_json_schema("run")).validate(printed)

    def test_it_ends_with_the_summary_as_json_under_its_schema(self) -> None:
        """Ensure the hidden comment parses back to the run's summary, valid under the run schema.

        GitHub hides an HTML comment from readers, and an agent that reads the
        pull request comment through the API parses it.
        """
        result = _result()

        printed = _comment_json(render_markdown(result))

        assert printed == json.loads(result.summary.model_dump_json())
        jsonschema.Draft202012Validator(output_json_schema("run")).validate(printed)

    def test_its_json_names_only_the_columns_the_table_lists(self) -> None:
        """Ensure the comment holds the top columns the table shows, and no others."""
        mismatches = {f"col_{index}": index for index in range(1, 8)}
        summary = _summary(column_mismatches=mismatches, report_limit=3)

        printed = _comment_json(render_markdown(_with_summary(summary)))

        assert printed["column_mismatches"] == {"col_7": 7, "col_6": 6, "col_5": 5}
        assert printed["changed_count"] == 5

    def test_its_json_names_no_column_when_the_limit_is_zero(self) -> None:
        """Ensure `report_top_columns_limit: 0` keeps column names out of the comment too."""
        printed = _comment_json(render_markdown(_with_summary(_summary(report_limit=0))))

        assert "column_mismatches" not in printed
        jsonschema.Draft202012Validator(output_json_schema("run")).validate(printed)

    def test_a_column_name_cannot_close_the_json_comment(self) -> None:
        """Ensure a name from the data cannot end the comment early or open another.

        `<`, `>`, and `&` become JSON escapes, which a parser reads back as the
        same name.
        """
        column = "--><!-- veridelta:x --> & more"
        document = render_markdown(_with_summary(_summary(column_mismatches={column: 2})))

        comment = document[document.index("\n<!-- veridelta-summary ") + 1 :]
        assert comment.count(">") == 1
        assert comment.count("<") == 1
        assert comment.endswith("\n-->\n")
        assert _comment_json(document)["column_mismatches"] == {column: 2}

    def test_it_writes_the_file_and_creates_parent_directories(self, tmp_path: Path) -> None:
        """Ensure a nested output path does not require pre-creating the tree."""
        destination = tmp_path / "reports" / "summary.md"

        written = write_markdown(_result(), destination, max_rows=5)

        assert written == destination
        assert destination.read_text(encoding="utf-8") == render_markdown(_result(), max_rows=5)


_CHANGED = pl.DataFrame(
    {
        "id": [2, 1],
        "status_source": ["open", "open"],
        "status_target": [None, "closed"],
        "status_is_match": [False, False],
        "amount_source": [5.0, 10.0],
        "amount_target": [5.0, 10.5],
        "amount_is_match": [True, False],
    }
)
"""Two changed rows, out of key order, holding three differing values."""


def _with_changes(changed: pl.DataFrame) -> DiffResult:
    """Wrap changed rows keyed by `id` in a local result whose counts match them."""
    columns = [name.removesuffix("_is_match") for name in changed.columns if "_is_match" in name]
    mismatches = {column: int((~changed[f"{column}_is_match"]).sum()) for column in columns}
    return DiffResult(
        summary=_summary(changed_count=changed.height, column_mismatches=mismatches),
        added=pl.DataFrame(),
        removed=pl.DataFrame(),
        changed=changed,
        primary_keys=("id",),
        compared_columns=tuple(columns),
    )


def _pushdown(sample: pl.DataFrame | None) -> DiffResult:
    """Wrap a pushdown run with three changed keys and, optionally, a sample of them."""
    return DiffResult(
        summary=_summary(changed_count=3, column_mismatches={"val": 3}),
        added=pl.DataFrame({"id": []}),
        removed=pl.DataFrame({"id": []}),
        changed=pl.DataFrame({"id": [2, 3, 4]}),
        primary_keys=("id",),
        compared_columns=("val",),
        keys_only=True,
        changed_sample=sample,
    )


class TestMarkdownValues:
    """Validate the changed values a Markdown summary lists on request."""

    def test_it_lists_no_values_by_default(self) -> None:
        """Ensure values reach a pull request only when someone asks for them."""
        document = render_markdown(_with_changes(_CHANGED))

        assert "Changed values" not in document
        assert "closed" not in document

    def test_it_rejects_a_negative_row_cap(self) -> None:
        """Ensure a negative cap fails loudly, as the HTML report's does."""
        with pytest.raises(ConfigError, match="max_rows must be zero or more"):
            render_markdown(_with_changes(_CHANGED), max_rows=-1)

    def test_it_lists_each_differing_value_in_key_order(self) -> None:
        """Ensure each differing value gets a row, lowest keys first, and nothing else does."""
        document = render_markdown(_with_changes(_CHANGED), max_rows=10)

        assert _visible(document).endswith(
            "#### Changed values\n"
            "\n"
            "| `id` | Column | Source | Target |\n"
            "| :--- | :--- | :--- | :--- |\n"
            "| `1` | `status` | `'open'` | `'closed'` |\n"
            "| `1` | `amount` | `10.0` | `10.5` |\n"
            "| `2` | `status` | `'open'` | _null_ |\n"
        )

    def test_it_stops_at_the_row_cap_and_says_so(self) -> None:
        """Ensure a capped list says how many values it left out."""
        document = render_markdown(_with_changes(_CHANGED), max_rows=2)

        assert "| `1` | `amount` | `10.0` | `10.5` |" in document
        assert "| `2` |" not in document
        assert _visible(document).endswith("\n\n_Showing 2 of 3 changed values._\n")

    def test_it_reads_the_rows_a_local_run_produces(self) -> None:
        """Ensure the summary reads a real run's changed rows."""
        document = render_markdown(_result(), max_rows=5)

        assert "| `2` | `val` | `'B'` | `'CHANGED'` |" in document

    @pytest.mark.parametrize(
        ("value", "cell"),
        [
            pytest.param("a|b", r"`'a\|b'`", id="pipe"),
            pytest.param("we`ird", "``'we`ird'``", id="backtick"),
            pytest.param("<!-- veridelta:x -->", "`'<!-- veridelta:x -->'`", id="marker"),
            pytest.param("@octocat", "`'@octocat'`", id="mention"),
            pytest.param("line\nbreak", r"`'line\nbreak'`", id="newline"),
            pytest.param("ACME ", "`'ACME '`", id="trailing-space"),
            pytest.param("", "`''`", id="empty"),
            pytest.param("x" * 100, "`'" + "x" * 59 + "...`", id="long"),
        ],
    )
    def test_it_keeps_values_from_breaking_the_markdown(self, value: str, cell: str) -> None:
        """Ensure a value renders as literal text, quoted so whitespace shows, and cut when long.

        The summary is posted to pull requests, so a value must never close the
        table, mention someone, or spoof the sticky-comment marker.
        """
        changed = pl.DataFrame(
            {"id": [1], "note_source": [value], "note_target": ["x"], "note_is_match": [False]}
        )

        document = render_markdown(_with_changes(changed), max_rows=1)

        assert f"| `1` | `note` | {cell} | `'x'` |" in document

    def test_it_stops_before_a_comment_grows_too_long(self) -> None:
        """Ensure the summary stays under GitHub's comment limit, counting multibyte text."""
        rows = 5_000
        changed = pl.DataFrame(
            {
                "id": list(range(rows)),
                "note_source": ["\u00e9" * 80] * rows,
                "note_target": ["e" * 80] * rows,
                "note_is_match": [False] * rows,
            }
        )

        document = render_markdown(_with_changes(changed), max_rows=rows)

        shown = document.count("`'\u00e9")
        assert 0 < shown < rows
        assert len(document.encode()) <= 60_000
        assert _visible(document).endswith(f"\n_Showing {shown:,} of 5,000 changed values._\n")

    def test_it_lists_a_pushdown_sample_and_counts_what_it_left_out(self) -> None:
        """Ensure a pushdown run lists its sample, and counts every value the warehouse found."""
        sample = pl.DataFrame(
            {
                "id": [3, 2],
                "val_source": ["c", "b"],
                "val_target": ["C", "B"],
                "val_is_match": [False, False],
            }
        )

        document = render_markdown(_pushdown(sample), max_rows=10)

        assert document.index("| `2` | `val` | `'b'` | `'B'` |") < document.index(
            "| `3` | `val` | `'c'` | `'C'` |"
        )
        assert _visible(document).endswith("\n_Showing 2 of 3 changed values._\n")

    def test_it_asks_for_a_sample_under_pushdown(self) -> None:
        """Ensure a pushdown run without a sample says how to get values."""
        document = render_markdown(_pushdown(None), max_rows=10)

        assert _visible(document).endswith(
            "#### Changed values\n\nSet `pushdown_sample_rows` to list values here.\n"
        )

    def test_it_leaves_out_the_section_when_nothing_changed(self) -> None:
        """Ensure a run with no changed rows adds no empty section."""
        summary = _summary(
            added_count=0, removed_count=0, changed_count=0, column_mismatches={}, is_match=True
        )

        assert "Changed values" not in render_markdown(_with_summary(summary), max_rows=10)


def _drifted(source: dict[str, list[Any]], target: dict[str, list[Any]]) -> DiffResult:
    """Compare two frames on `id`, with no rules, as a local run does."""
    return DiffEngine(
        DiffConfig(primary_keys=["id"]), pl.DataFrame(source).lazy(), pl.DataFrame(target).lazy()
    ).run()


class TestMismatchedValues:
    """Validate the report's default view of changed rows: one row per mismatched value."""

    def test_it_lists_each_mismatched_value_in_key_order(self) -> None:
        """Ensure each value that differs gets a row, with its key, column, both values, and difference."""
        result = _drifted(
            {"id": [2, 1], "status": ["open", "returned"], "amount": [10.5, 65.99]},
            {"id": [2, 1], "status": ["cancelled", "returned"], "amount": [10.5, 66.99]},
        )
        tables = _Tables()

        tables.feed(render_html(result))

        assert tables.tables["mismatched-values"] == [
            ["1", "amount", "65.99", "≠ 66.99", "+1.00"],
            ["2", "status", "open", "≠ cancelled", ""],
        ]

    def test_it_lists_exactly_the_cells_whose_flag_is_false(self) -> None:
        """Ensure the view and the match flags agree, a NULL flag included, as the counts treat it."""
        result = _drifted(
            {"id": [1, 2, 3], "a": [1, None, 3], "b": ["x", "y", "z"]},
            {"id": [1, 2, 3], "a": [9, None, 3], "b": ["x", "Y", "Z"]},
        )
        flagged = sorted(
            (record["id"], column)
            for record in result.changed.iter_rows(named=True)
            for column in result.compared_columns
            if record[f"{column}_is_match"] is False
        )
        tables = _Tables()

        tables.feed(render_html(result))

        listed = [(int(row[0]), row[1]) for row in tables.tables["mismatched-values"]]
        assert listed == flagged

    @pytest.mark.parametrize(
        ("source", "target", "difference"),
        [
            pytest.param(3, 1, "-2", id="integer"),
            pytest.param(0.1, 0.3, "+0.2", id="float-exact"),
            pytest.param(date(2024, 1, 1), date(2024, 1, 4), "+3 days", id="date"),
            pytest.param(
                datetime(2024, 1, 1, 12), datetime(2024, 1, 1, 10, 30), "-1:30:00", id="datetime"
            ),
            pytest.param(True, False, "", id="boolean"),
            pytest.param("open", "shut", "", id="text"),
            pytest.param(timedelta(hours=2), timedelta(hours=1), "-1:00:00", id="duration"),
        ],
    )
    def test_it_writes_the_difference_a_reader_can_check(
        self, source: object, target: object, difference: str
    ) -> None:
        """Ensure a difference is exact on the values shown, and empty where none applies."""
        result = _drifted({"id": [1], "v": [source]}, {"id": [1], "v": [target]})
        tables = _Tables()

        tables.feed(render_html(result))

        assert tables.tables["mismatched-values"][0][-1] == difference

    @pytest.mark.parametrize(
        ("source", "target"),
        [
            pytest.param(float("inf"), float("inf"), id="infinity-minus-infinity"),
            pytest.param(
                datetime(2024, 1, 1, tzinfo=UTC), datetime(2024, 1, 1), id="zoned-and-naive"
            ),
        ],
    )
    def test_it_writes_no_difference_where_none_is_defined(
        self, source: object, target: object
    ) -> None:
        """Ensure a pair with no defined difference renders empty, rather than failing the report."""
        assert _difference(source, target) == ""

    def test_it_writes_no_difference_beside_a_null(self) -> None:
        """Ensure a value compared with NULL lists `null`, marked, and no difference."""
        source = pl.DataFrame({"id": [1], "v": [None]}, schema={"id": pl.Int64, "v": pl.Int64})
        target = pl.DataFrame({"id": [1], "v": [5]}, schema={"id": pl.Int64, "v": pl.Int64})
        result = DiffEngine(DiffConfig(primary_keys=["id"]), source.lazy(), target.lazy()).run()
        tables = _Tables()

        tables.feed(render_html(result))

        assert tables.tables["mismatched-values"] == [["1", "v", "null", "≠ 5", ""]]

    def test_it_marks_the_target_value_with_more_than_color(self) -> None:
        """Ensure the differing value carries a sign and weight, never a highlight alone."""
        result = _drifted({"id": [1], "v": ["a"]}, {"id": [1], "v": ["b"]})

        document = render_html(result)

        assert (
            "<td class='differs'><span class='sign' aria-hidden='true'>&#8800;</span> b</td>"
            in document
        )

    def test_it_keeps_the_full_rows_one_click_away(self) -> None:
        """Ensure the wide table sits in a native disclosure, which opens without the script."""
        result = _drifted({"id": [1], "v": ["a"]}, {"id": [1], "v": ["b"]})
        tables = _Tables()

        document = render_html(result)
        tables.feed(document)

        assert "<details class='full-rows'><summary>Show the changed rows side by side" in document
        assert tables.tables["changed-rows"] == [["1", "source a≠ target b", "v"]]

    def test_it_caps_the_values_it_lists_and_says_so(self) -> None:
        """Ensure `max_rows` caps listed values, not rows times columns, and the cap is stated."""
        result = _drifted(
            {"id": [1, 2], "a": [1, 2], "b": [1, 2]}, {"id": [1, 2], "a": [9, 9], "b": [9, 9]}
        )
        tables = _Tables()

        document = render_html(result, max_rows=3)
        tables.feed(document)

        assert len(tables.tables["mismatched-values"]) == 3
        assert "Showing the first 3 of 4 mismatched values." in document

    def test_it_tags_each_row_for_the_filters_with_escaped_text(self) -> None:
        """Ensure a hostile column name or key reaches the filter attributes as text."""
        result = _drifted(
            {"id": ["<b>'1'</b>"], "<i>c</i>": ["a"]}, {"id": ["<b>'1'</b>"], "<i>c</i>": ["b"]}
        )

        document = render_html(result)

        assert (
            "<tr data-column='&lt;i&gt;c&lt;/i&gt;' data-key='&lt;b&gt;&#x27;1&#x27;&lt;/b&gt;' "
            "data-target='b' data-difference=''>" in document
        )
        assert "<i>c</i>" not in document

    def test_it_lists_a_pushdown_sample_as_values(self) -> None:
        """Ensure a pushdown run that fetched a sample lists the sample's mismatched values."""
        local = _drifted({"id": [1], "v": ["a"]}, {"id": [1], "v": ["b"]})
        pushdown = replace(
            local, changed=local.changed.select("id"), keys_only=True, changed_sample=local.changed
        )
        tables = _Tables()

        tables.feed(render_html(pushdown))

        assert tables.tables["mismatched-values"] == [["1", "v", "a", "≠ b", ""]]

    def test_it_lists_keys_alone_for_a_pushdown_run_without_a_sample(self) -> None:
        """Ensure a run with no values shows its keys table and no empty value view."""
        local = _drifted({"id": [1], "v": ["a"]}, {"id": [1], "v": ["b"]})
        pushdown = replace(local, changed=local.changed.select("id"), keys_only=True)
        tables = _Tables()

        tables.feed(render_html(pushdown))

        assert "mismatched-values" not in tables.tables
        assert tables.tables["changed-rows"] == [["1"]]

    def test_the_markdown_summary_lists_the_same_values(self) -> None:
        """Ensure the summary's changed values come from the same listing as the report's."""
        result = _drifted({"id": [1, 2], "v": ["a", "b"]}, {"id": [1, 2], "v": ["A", "b"]})

        text = render_markdown(result, max_rows=5)

        assert "| `1` | `v` | `'a'` | `'A'` |" in text


def _orders_like() -> DiffResult:
    """Compare orders where six statuses became `cancelled` and four amounts rose by 1.00.

    The same drift as the report's screenshots, with one status that changed alone.
    """
    keys = [1003, 1015, 1020, 1037, 1044, 1054, 1071, 1073, 1102, 1105, 1110]
    statuses = [
        "returned",
        "returned",
        "open",
        "shipped",
        "open",
        "delivered",
        "returned",
        "shipped",
        "delivered",
        "shipped",
        "open",
    ]
    amounts = [121.99, 65.99, 250.99, 379.99, 138.99, 508.99, 137.99, 211.99, 284.99, 99.0, 5.0]
    new_statuses = [
        "cancelled",
        "returned",
        "cancelled",
        "cancelled",
        "open",
        "cancelled",
        "cancelled",
        "shipped",
        "delivered",
        "cancelled",
        "lost",
    ]
    new_amounts = [121.99, 66.99, 250.99, 379.99, 139.99, 508.99, 137.99, 212.99, 285.99, 99.0, 5.0]
    return _drifted(
        {"id": keys, "status": statuses, "amount": amounts},
        {"id": keys, "status": new_statuses, "amount": new_amounts},
    )


class TestMismatchPatterns:
    """Validate the patterns the report finds among the mismatched values it lists."""

    def test_it_names_each_shared_change_largest_first(self) -> None:
        """Ensure a shared new value and a shared difference each read as one sentence."""
        document = render_html(_orders_like())

        patterns = re.findall(r"<li class='pattern'[^>]*>(.*?)</li>", document)
        assert patterns == [
            "6 values in <code>status</code> changed to <code>cancelled</code>. "
            "Keys 1003, 1020, 1037, and 3 more.",
            "4 values in <code>amount</code> rose by <code>1.00</code>. "
            "Keys 1015, 1044, 1073, and 1 more.",
        ]

    def test_it_leaves_out_a_change_no_other_value_shares(self) -> None:
        """Ensure a value that changed alone, such as `lost`, is no pattern."""
        document = render_html(_orders_like())

        assert (
            "lost"
            not in document[
                document.index("id='patterns'") : document.index("id='mismatched-values'")
            ]
        )

    def test_it_tags_each_pattern_with_the_filter_it_applies(self) -> None:
        """Ensure the script can filter to a pattern from attributes that hold it as text."""
        document = render_html(_orders_like())

        assert (
            "<li class='pattern' data-column='status' data-label='status changed to cancelled' "
            "data-count='6' data-target='cancelled'>"
        ) in document
        assert (
            "<li class='pattern' data-column='amount' data-label='amount rose by 1.00' "
            "data-count='4' data-difference='+1.00'>"
        ) in document
        assert "data-target='cancelled' data-difference=''>" in document

    @pytest.mark.parametrize(
        ("difference", "words"),
        [
            pytest.param(-2, "fell by <code>2</code>", id="fell"),
            pytest.param(3, "rose by <code>3</code>", id="rose"),
        ],
    )
    def test_it_says_which_way_a_number_moved(self, difference: int, words: str) -> None:
        """Ensure a shared difference reads as a rise or a fall, never a bare sign."""
        result = _drifted(
            {"id": [1, 2], "n": [10, 20]}, {"id": [1, 2], "n": [10 + difference, 20 + difference]}
        )

        assert f"2 values in <code>n</code> {words}." in render_html(result)

    def test_it_says_how_far_a_date_moved(self) -> None:
        """Ensure a shared interval reads as a move, with its sign."""
        result = _drifted(
            {"id": [1, 2], "d": [date(2024, 1, 1), date(2024, 2, 1)]},
            {"id": [1, 2], "d": [date(2024, 1, 4), date(2024, 2, 4)]},
        )

        assert "2 values in <code>d</code> moved by <code>+3 days</code>." in render_html(result)

    def test_it_escapes_a_hostile_value_in_a_pattern(self) -> None:
        """Ensure a shared new value is text in the sentence and in its attribute."""
        result = _drifted(
            {"id": [1, 2], "v": ["a", "b"]}, {"id": [1, 2], "v": ["<i>'x'</i>", "<i>'x'</i>"]}
        )

        document = render_html(result)

        assert "data-target='&lt;i&gt;&#x27;x&#x27;&lt;/i&gt;'" in document
        assert "changed to <code>&lt;i&gt;&#x27;x&#x27;&lt;/i&gt;</code>" in document

    def test_it_says_when_patterns_cover_only_the_values_listed(self) -> None:
        """Ensure a capped list says its patterns come from the values it lists."""
        document = render_html(_orders_like(), max_rows=4)

        assert "Patterns among the first 4 of 11 mismatched values." in document

    def test_it_says_when_no_value_shares_a_change(self) -> None:
        """Ensure a list with no shared change says so, rather than showing an empty section."""
        result = _drifted({"id": [1, 2], "v": ["a", "b"]}, {"id": [1, 2], "v": ["x", "y"]})

        assert "No two values share a change." in render_html(result)

    def test_it_names_ten_patterns_and_counts_the_rest(self) -> None:
        """Ensure a list with many shared changes names the ten largest and says how many it left out."""
        columns = [f"c{index:02d}" for index in range(12)]
        result = _drifted(
            {"id": [1, 2], **{column: ["a", "a"] for column in columns}},
            {"id": [1, 2], **{column: ["b", "b"] for column in columns}},
        )

        document = render_html(result)

        assert document.count("<li class='pattern'") == 10
        assert "2 smaller patterns are not shown." in document

    def test_it_finds_no_patterns_without_values(self) -> None:
        """Ensure a pushdown run without a sample has no patterns section."""
        local = _orders_like()
        pushdown = replace(local, changed=local.changed.select("id"), keys_only=True)

        assert "id='patterns'" not in render_html(pushdown)


_MARKER = "SECRET-SHAPE-7781"
"""Text a rule's body holds, which neither the result's rule summary nor the report may show."""


def _with_rules(rules: list[DiffRule], **defaults: Any) -> DiffResult:
    """Compare a small frame under rules, as a local run does."""
    frame = pl.DataFrame(
        {
            "id": [1, 2],
            "amount": [10.0, 20.0],
            "status": ["o", "c"],
            "name": ["Ann", "Bo"],
            "code": ["7", "8"],
        }
    )
    changed = frame.with_columns(pl.Series("amount", [10.004, 25.0]))
    return DiffEngine(
        DiffConfig(primary_keys=["id"], rules=rules, **defaults), frame.lazy(), changed.lazy()
    ).run()


class TestColumns:
    """Validate the columns table: each compared column's rules, its drift, and its pattern."""

    def test_it_lists_each_columns_rules_in_words(self) -> None:
        """Ensure a reviewer reads which rules applied, column by column, beside the column's drift.

        Drifting columns come first, then the columns a rule reaches without
        drift, and the columns compared exactly that match are counted.
        """
        result = _with_rules(
            [
                DiffRule(column_names=["amount"], absolute_tolerance=0.01),
                # No value is a key of the map, so the map changes nothing and reads as a rule.
                DiffRule(column_names=["status"], value_map={"x": "open", "y": "closed"}),
                DiffRule(
                    column_names=["name"],
                    case_insensitive=True,
                    whitespace_mode="both",
                    regex_replace={r"\s+": " "},
                ),
            ]
        )
        tables = _Tables()

        document = render_html(result)
        tables.feed(document)

        assert tables.tables["columns"] == [
            ["amount", "absolute tolerance 0.01", "1", "100%", "a single value"],
            [
                "name",
                "case-insensitive; whitespace trimmed at both ends; 1 regex replacement",
                "0",
                "",
                "matches in every row",
            ],
            ["status", "value map of 2 entries", "0", "", "matches in every row"],
        ]
        assert "<p class='hint'>4 columns compared, 1 drifts.</p>" in document
        assert "1 other column is compared exactly and matches in every row." in document

    def test_it_says_a_column_with_no_rule_is_compared_exactly(self) -> None:
        """Ensure a drifting column under no rule reads as exact, and the rest are counted."""
        tables = _Tables()

        document = render_html(_with_rules([]))
        tables.feed(document)

        assert tables.tables["columns"] == [["amount", "exactly", "2", "100%", "no shared change"]]
        assert "3 other columns are compared exactly and match in every row." in document

    def test_it_names_the_largest_pattern_of_each_column(self) -> None:
        """Ensure a column's row says its most common change, which its patterns list in full."""
        tables = _Tables()

        tables.feed(render_html(_orders_like()))

        assert tables.tables["columns"] == [
            ["status", "exactly", "7", "64%", "6 changed to cancelled"],
            ["amount", "exactly", "4", "36%", "4 rose by 1.00"],
        ]

    def test_it_shows_no_pattern_for_a_run_without_values(self) -> None:
        """Ensure a pushdown run without a sample shows its drift and rules, and no pattern column."""
        local = _orders_like()
        pushdown = replace(local, changed=local.changed.select("id"), keys_only=True)
        tables = _Tables()

        document = render_html(pushdown)
        tables.feed(document)

        assert "Most common change" not in document
        assert tables.tables["columns"] == [
            ["status", "exactly", "7", "64%"],
            ["amount", "exactly", "4", "36%"],
        ]

    def test_it_marks_a_column_without_drift_as_quiet(self) -> None:
        """Ensure a ruled column with no drift reads apart from the drifting ones, in more than color."""
        document = render_html(
            _with_rules([DiffRule(column_names=["status"], value_map={"x": "open", "y": "closed"})])
        )

        assert "<tr class='quiet'><td>status</td>" in document
        assert "<tr><td>amount</td>" in document

    def test_it_shows_a_default_on_every_column_it_reaches(self) -> None:
        """Ensure a configuration-wide default reads as a rule on each column."""
        result = _with_rules([], default_absolute_tolerance=0.5, default_treat_null_as_equal=False)
        tables = _Tables()

        tables.feed(render_html(result))

        assert tables.tables["columns"][0] == [
            "amount",
            "absolute tolerance 0.5; NULL does not match NULL",
            "1",
            "100%",
            "a single value",
        ]

    def test_it_counts_the_values_each_columns_rules_forgave(self) -> None:
        """Ensure a run that counted shows, beside each column's rules, the values they made match."""
        result = _with_rules(
            [DiffRule(column_names=["amount"], absolute_tolerance=0.01)],
            count_forgiven_values=True,
        )
        tables = _Tables()

        tables.feed(render_html(result))

        assert tables.tables["columns"] == [
            ["amount", "absolute tolerance 0.01", "1", "100%", "1", "a single value"]
        ]

    def test_it_shows_no_count_column_for_a_run_that_did_not_count(self) -> None:
        """Ensure the count column appears only when the run counted, so no reader sees an empty one."""
        result = _with_rules([DiffRule(column_names=["amount"], absolute_tolerance=0.01)])

        assert "Values forgiven" not in render_html(result)

    def test_every_rule_setting_has_words(self) -> None:
        """Ensure a setting added to `ColumnRules` cannot reach the report without a phrase."""
        assert set(_RULE_PHRASES) == set(ColumnRules.model_fields) - {"column", "forgiven_count"}

    def test_it_never_shows_a_rules_values(self) -> None:
        """Ensure a value map's entries, a regex's text, and null sentinels stay out of the result and the report.

        A regex can describe the shape of private data, such as a mask, and a
        value map or a sentinel can hold the data itself.
        """
        result = _with_rules(
            [
                # No value in the data is a key here, so the marker can only leak from the rule.
                DiffRule(column_names=["status"], value_map={_MARKER: "open", "never": _MARKER}),
                DiffRule(column_names=["name"], regex_replace={_MARKER: _MARKER}),
                DiffRule(column_names=["code"], null_values=[_MARKER, "-"]),
            ]
        )

        document = render_html(result)

        assert _MARKER not in document
        assert _MARKER not in repr(result.rules_applied)
        assert "value map of 2 entries" in document
        assert "2 null sentinels" in document


def _with_baseline(baseline: Baseline) -> DiffResult:
    """Compare frames with one added, one removed, and one changed row, under a baseline."""
    src = pl.DataFrame({"id": [1, 2, 3], "val": ["A", "B", "C"]})
    tgt = pl.DataFrame({"id": [2, 3, 4], "val": ["CHANGED", "C", "D"]})
    return DiffEngine(DiffConfig(primary_keys=["id"]), src.lazy(), tgt.lazy()).run(
        baseline=baseline
    )


def _scoped() -> DiffResult:
    """Run the sign-off reproduction: a dropped column, an ignored one, and one compared."""
    src = pl.DataFrame(
        {"id": [1, 2], "amount": [5, 6], "email": ["a@x", "b@x"], "internal_note": ["n", "m"]}
    )
    tgt = pl.DataFrame(
        {"id": [1, 2], "amount": [5, 6], "email": ["c@y", "d@y"], "loaded_at": ["t", "u"]}
    )
    config = DiffConfig(
        primary_keys=["id"],
        schema_mode="intersection",
        rules=[DiffRule(column_names=["email"], ignore=True)],
    )
    return DiffEngine(config, src.lazy(), tgt.lazy()).run()


class TestScope:
    """Validate that each output says what the verdict covers, and claims no more."""

    def test_the_report_names_each_column_left_out_with_its_reason(self) -> None:
        """Ensure a reviewer reads, from the report alone, which columns no value was compared in."""
        page = render_html(_scoped())

        scope = page[page.index("<h3 id='scope'>") :]
        scope = scope[: scope.index("</dl>")]
        assert "<h3 id='scope'>What the verdict covers</h3>" in scope
        assert "<dt>Compared</dt><dd><code>amount</code></dd>" in scope
        assert "<dt>Not compared: ignored by a rule</dt><dd><code>email</code></dd>" in scope
        assert (
            "<dt>Not compared: only in the source</dt><dd><code>internal_note</code></dd>" in scope
        )
        assert "<dt>Not compared: only in the target</dt><dd><code>loaded_at</code></dd>" in scope
        assert "<p class='hint'>1 column compared, 0 drift, 3 not compared.</p>" in page
        assert (
            '<p class="headline">Every compared value matches. 3 columns were not compared.</p>'
            in page
        )

    def test_the_scope_follows_the_columns_heading_it_belongs_to(self) -> None:
        """Ensure the headings stay in order: the scope is a third-level heading under Columns."""
        page = render_html(_scoped())

        assert page.index("<h2 id='columns'>") < page.index("<h3 id='scope'>")
        assert page.index("<h3 id='scope'>") < page.index('class="kinds"')

    def test_the_report_says_when_nothing_was_left_out(self) -> None:
        """Ensure an empty group reads `none`, so a reader need not infer it from a missing line."""
        page = render_html(_result())

        assert "<dt>Compared</dt><dd><code>val</code></dd>" in page
        assert "<dt>Not compared: ignored by a rule</dt><dd>none</dd>" in page
        assert "<dt>Not compared: only in the source</dt><dd>none</dd>" in page
        assert "<dt>Not compared: only in the target</dt><dd>none</dd>" in page
        assert "<p class='hint'>1 column compared, 1 drifts.</p>" in page

    def test_the_report_says_when_only_keys_were_compared(self) -> None:
        """Ensure a comparison of keys alone does not read as a comparison of values."""
        frame = pl.DataFrame({"id": [1, 2]})
        result = DiffEngine(DiffConfig(primary_keys=["id"]), frame.lazy(), frame.lazy()).run()

        page = render_html(result)

        assert "<dt>Compared</dt><dd>no column besides the primary keys</dd>" in page

    def test_the_report_escapes_a_column_name_in_the_scope(self) -> None:
        """Ensure a header left out of the comparison still cannot inject markup."""
        summary = _summary(source_only_columns=["<img src=x onerror=alert(1)>"])

        page = render_html(_with_summary(summary))

        assert "<img src=x" not in page
        assert "<code>&lt;img src=x onerror=alert(1)&gt;</code>" in page

    def test_the_report_keeps_rule_bodies_out_of_the_scope(self) -> None:
        """Ensure naming the ignored columns shows no value map entry, pattern, or sentinel."""
        src = pl.DataFrame({"id": [1], "status": ["closed"], "email": ["a@x"]})
        tgt = pl.DataFrame({"id": [1], "status": ["cancelled"], "email": ["b@y"]})
        config = DiffConfig(
            primary_keys=["id"],
            rules=[
                DiffRule(column_names=["email"], ignore=True),
                DiffRule(
                    column_names=["status"],
                    value_map={"closed": "cancelled"},
                    regex_replace={"SECRET-PATTERN": "x"},
                    null_values=["SENTINEL-9"],
                ),
            ],
        )
        result = DiffEngine(config, src.lazy(), tgt.lazy()).run()

        outputs = render_html(result) + render_markdown(result) + result.summary.report_summary

        assert "email" in outputs
        for body in ("closed", "SECRET-PATTERN", "SENTINEL-9"):
            assert body not in outputs

    def test_the_markdown_summary_lists_the_scope_under_the_counts(self) -> None:
        """Ensure the pull request comment names what was compared and what was not, and why."""
        document = render_markdown(_scoped())

        assert document.startswith(
            "### Veridelta: PASSED (3 columns not compared)\n"
            "\n"
            "Every compared value matches. 3 columns were not compared.\n"
        )
        assert (
            "\n#### Columns\n"
            "\n"
            "- Compared: 1 column: `amount`\n"
            "- Not compared, ignored by a rule: 1 column: `email`\n"
            "- Not compared, only in the source: 1 column: `internal_note`\n"
            "- Not compared, only in the target: 1 column: `loaded_at`\n"
        ) in document

    def test_the_markdown_json_carries_the_scope(self) -> None:
        """Ensure a script reads the scope from the comment, and tells the cases apart by a field."""
        printed = _comment_json(render_markdown(_scoped()))

        assert printed["compared_columns"] == ["amount"]
        assert printed["ignored_columns"] == ["email"]
        assert printed["source_only_columns"] == ["internal_note"]
        assert printed["target_only_columns"] == ["loaded_at"]
        assert printed["is_perfect_match"] is True
        assert printed["is_complete_match"] is False
        jsonschema.Draft202012Validator(output_json_schema("run")).validate(printed)

    def test_the_markdown_summary_counts_the_scope_when_the_limit_hides_names(self) -> None:
        """Ensure `report_top_columns_limit: 0` keeps every column name out, and the counts in."""
        result = _scoped()
        hidden = replace(result, summary=result.summary.model_copy(update={"report_limit": 0}))

        document = render_markdown(hidden)

        assert (
            "- Compared: 1 column\n"
            "- Not compared, ignored by a rule: 1 column\n"
            "- Not compared, only in the source: 1 column\n"
            "- Not compared, only in the target: 1 column\n"
        ) in document
        for name in ("amount", "email", "internal_note", "loaded_at"):
            assert name not in document
        printed = _comment_json(document)
        assert "compared_columns" not in printed
        assert "source_only_columns" not in printed
        jsonschema.Draft202012Validator(output_json_schema("run")).validate(printed)

    def test_the_markdown_summary_names_twenty_columns_and_counts_the_rest(self) -> None:
        """Ensure a wide table's scope stays short where a reader sees it, and whole in the JSON."""
        columns = [f"c{number}" for number in range(25)]
        frame = pl.DataFrame({"id": [1], **{column: [0] for column in columns}})
        result = DiffEngine(DiffConfig(primary_keys=["id"]), frame.lazy(), frame.lazy()).run()

        document = render_markdown(result)

        assert "- Compared: 25 columns: `c0`, `c1`, " in document
        assert "`c19`, and 5 more\n" in document
        assert "`c20`" not in _visible(document)
        assert "- Not compared, ignored by a rule: none\n" in document
        assert _comment_json(document)["compared_columns"] == columns

    def test_the_markdown_json_leaves_out_lists_too_long_for_a_comment(self) -> None:
        """Ensure thousands of column names cannot push the summary past GitHub's comment limit."""
        columns = [f"a_long_column_name_{number:05d}" for number in range(3_000)]
        summary = _summary(compared_columns=columns, column_mismatches={columns[0]: 1})
        result = replace(_with_summary(summary), compared_columns=tuple(columns))

        document = render_markdown(result)

        printed = _comment_json(document)
        assert len(document.encode()) <= 60_000
        assert "compared_columns" not in printed
        assert "ignored_columns" not in printed
        assert printed["column_mismatches"] == {columns[0]: 1}
        assert "- Compared: 3,000 columns: `a_long_column_name_00000`" in document
        jsonschema.Draft202012Validator(output_json_schema("run")).validate(printed)

    def test_a_scope_column_cannot_break_the_markdown(self) -> None:
        """Ensure a name left out of the comparison is written as code, like a drifting one."""
        summary = _summary(target_only_columns=["a|b`c\n<!-- x -->"])

        document = render_markdown(_with_summary(summary))

        assert "- Not compared, only in the target: 1 column: ``a\\|b`c <!-- x -->``\n" in document


class TestLedger:
    """Validate the row ledger: one bar of every key on either side, and a legend of counts."""

    def test_it_counts_every_key_on_either_side_once(self) -> None:
        """Ensure the matched, changed, removed, and added rows add up to the keys of both sides.

        The result has 2 source rows, of which 1 changed and 1 was removed, and
        1 added row, so nothing matched and each kind is a third of the bar.
        """
        document = render_html(_result())

        assert (
            '<rect class="changed" x="0.0" width="33.33" height="18"></rect>'
            '<rect class="removed" x="33.33" width="33.33" height="18"></rect>'
            '<rect class="added" x="66.66" width="33.33" height="18"></rect></svg>'
        ) in document
        assert "<span class='count'>0</span> matched" in document
        assert "<a href='#changed-rows-panel'><span class='count'>1</span> changed</a>" in document
        assert (
            "<a href='#removed-rows-panel'><span class='count'>1</span> removed, only in the "
            "source</a>"
        ) in document
        assert (
            "<a href='#added-rows-panel'><span class='count'>1</span> added, only in the target</a>"
        ) in document
        assert "accepted by the baseline" not in document

    @pytest.mark.parametrize(
        ("target_rows", "words"),
        [
            pytest.param(1001, "1 row more", id="more"),
            pytest.param(998, "2 rows fewer", id="fewer"),
            pytest.param(1000, "the same count", id="same"),
        ],
    )
    def test_it_says_the_volume_shift_in_words(self, target_rows: int, words: str) -> None:
        """Ensure the two row counts come with their difference, and the key the rows matched on."""
        document = render_html(_with_summary(_summary(total_rows_target=target_rows)))

        assert (
            f"<p class='hint'>1,000 source rows and {target_rows:,} target rows, {words}, "
            "matched on <code>id</code>.</p>"
        ) in document

    def test_it_greys_a_kind_with_no_rows_and_links_no_empty_panel(self) -> None:
        """Ensure a count of zero reads as absent, and leads nowhere."""
        summary = _summary(added_count=0)

        document = render_html(_with_summary(summary))

        assert (
            "<span class='count'>0</span> <span class='absent'>added, only in the target</span>"
            in document
        )
        assert "href='#added-rows-panel'" not in document
        assert "<span class='count'>993</span> matched" in document

    def test_it_draws_no_bar_without_rows(self) -> None:
        """Ensure two empty datasets show their counts and no bar of nothing."""
        summary = _summary(
            total_rows_source=0,
            total_rows_target=0,
            added_count=0,
            removed_count=0,
            changed_count=0,
            column_mismatches={},
            is_match=True,
        )

        document = render_html(_with_summary(summary))

        assert 'class="ledger"' not in document
        assert (
            "<p class='hint'>0 source rows and 0 target rows, the same count, matched on"
            in document
        )

    def test_it_counts_accepted_rows_on_the_side_they_came_from(self) -> None:
        """Ensure an accepted added row leaves the source side's count alone.

        The baseline accepts the added row 4 and the changed row 2, so the
        source's 3 rows are 1 matched, 1 removed, and 1 accepted, and the
        accepted added row sits with them, apart from the added rows.
        """
        baseline = Baseline(
            primary_keys=["id"],
            added=[{"id": 4}],
            changed=[AcceptedChange(key={"id": 2}, columns=["val"])],
        )

        document = render_html(_with_baseline(baseline))

        assert (
            '<rect class="matched" x="0.0" width="25.0" height="18"></rect>'
            '<rect class="removed" x="25.0" width="25.0" height="18"></rect>'
            '<rect class="accepted" x="50.0" width="50.0" height="18"></rect></svg>'
        ) in document
        assert "<span class='count'>1</span> matched" in document
        assert (
            "<a href='#accepted-rows-panel'><span class='count'>2</span> accepted by the "
            "baseline</a>"
        ) in document

    def test_it_counts_every_accepted_row_on_the_source_side_without_the_entries(self) -> None:
        """Ensure a result that lost its baseline's entries still keeps the bar whole."""
        document = render_html(_with_summary(_summary(accepted_count=4)))

        assert "<span class='count'>989</span> matched" in document
        assert '<rect class="accepted" x="99.3" width="0.4" height="18"></rect>' in document


class TestSideBySide:
    """Validate the changed rows side by side, one click away from the mismatched values."""

    def test_it_shows_both_values_where_they_differ_and_one_where_they_match(self) -> None:
        """Ensure a differing cell carries both values, a matching cell one, and the row names its columns.

        The sign is hidden from a screen reader, which hears the words instead.
        """
        result = _drifted(
            {"id": [2, 1], "status": ["open", "returned"], "amount": [10.5, 65.99]},
            {"id": [2, 1], "status": ["cancelled", "returned"], "amount": [10.5, 66.99]},
        )
        tables = _Tables()

        document = render_html(result)
        tables.feed(document)

        assert tables.tables["changed-rows"] == [
            ["1", "returned", "source 65.99≠ target 66.99", "amount"],
            ["2", "source open≠ target cancelled", "10.5", "status"],
        ]
        assert (
            "<td class='differs'><span class='was'><span class='sr-only'>source </span>open</span>"
            "<span class='sign' aria-hidden='true'>&#8800;</span> "
            "<span class='sr-only'>target </span>cancelled</td>"
        ) in document
        assert "<th scope='col'>Differs in</th>" in document

    def test_it_shows_a_value_the_rules_forgave_beside_what_it_matched(self) -> None:
        """Ensure a value that matched only through a rule shows both texts, with no mismatch sign."""
        result = DiffEngine(
            DiffConfig(
                primary_keys=["id"],
                rules=[DiffRule(column_names=["amount"], absolute_tolerance=0.01)],
            ),
            pl.DataFrame({"id": [1], "amount": [10.0], "status": ["open"]}).lazy(),
            pl.DataFrame({"id": [1], "amount": [10.004], "status": ["shut"]}).lazy(),
        ).run()
        tables = _Tables()

        document = render_html(result)
        tables.feed(document)

        assert tables.tables["changed-rows"] == [
            ["1", "10.0≈matches, within the rules, 10.004", "source open≠ target shut", "status"]
        ]
        assert (
            "<td class='forgiven'>10.0<span class='sign' aria-hidden='true'>&#8776;</span>"
            "<span class='sr-only'>matches, within the rules, </span>10.004</td>"
        ) in document

    def test_it_lists_a_null_on_either_side(self) -> None:
        """Ensure a NULL reads as `null` in a differing cell, and a NULL that matched as a null cell."""
        source = pl.DataFrame(
            {"id": [1, 2], "v": [None, None]}, schema={"id": pl.Int64, "v": pl.Int64}
        )
        target = pl.DataFrame(
            {"id": [1, 2], "v": [5, None]}, schema={"id": pl.Int64, "v": pl.Int64}
        )
        result = DiffEngine(DiffConfig(primary_keys=["id"]), source.lazy(), target.lazy()).run()
        tables = _Tables()

        tables.feed(render_html(result))

        assert tables.tables["changed-rows"] == [["1", "source null≠ target 5", "v"]]

    def test_it_caps_the_rows_and_says_so(self) -> None:
        """Ensure the side-by-side table stops at `max_rows`, lowest keys first, and says it did."""
        result = _drifted(
            {"id": [3, 1, 2], "v": ["a", "a", "a"]}, {"id": [3, 1, 2], "v": ["b", "b", "b"]}
        )
        tables = _Tables()

        document = render_html(result, max_rows=2)
        tables.feed(document)

        assert [row[0] for row in tables.tables["changed-rows"]] == ["1", "2"]
        assert "Showing the first 2 of 3 rows." in document


class TestAcceptedRows:
    """Validate the panel that lists the drift a baseline accepted."""

    def test_it_lists_each_accepted_row_by_kind_and_key(self) -> None:
        """Ensure an auditor reads which rows the baseline took out of the verdict, and which columns."""
        baseline = Baseline(
            primary_keys=["id"],
            added=[{"id": 4}],
            removed=[{"id": 1}],
            changed=[AcceptedChange(key={"id": 2}, columns=["val"])],
        )
        tables = _Tables()

        document = render_html(_with_baseline(baseline))
        tables.feed(document)

        assert (
            "<section class='kind' id='accepted-rows-panel' data-kind='Accepted rows' "
            "data-count='3'>"
        ) in document
        assert tables.tables["accepted-rows"] == [
            ["Added", "4", "whole row"],
            ["Removed", "1", "whole row"],
            ["Changed", "2", "val"],
        ]
        assert "<span class='count'>0</span> <span class='absent'>changed</span>" in document

    def test_it_lists_only_the_entries_that_accepted_a_row(self) -> None:
        """Ensure an entry for a row that did not drift stays out of the panel, as it is out of the count."""
        baseline = Baseline(primary_keys=["id"], removed=[{"id": 1}, {"id": 99}])
        tables = _Tables()

        document = render_html(_with_baseline(baseline))
        tables.feed(document)

        assert tables.tables["accepted-rows"] == [["Removed", "1", "whole row"]]
        assert "data-kind='Accepted rows' data-count='1'" in document

    def test_it_shows_no_panel_without_accepted_drift(self) -> None:
        """Ensure a run without a baseline, or whose baseline accepted nothing, has no fourth kind."""
        assert "accepted-rows-panel" not in render_html(_result())
        assert "accepted-rows-panel" not in render_html(
            _with_baseline(Baseline(primary_keys=["id"], removed=[{"id": 99}]))
        )

    def test_it_says_when_a_result_kept_no_entries(self) -> None:
        """Ensure a summary that counts accepted rows without the baseline's entries says so."""
        document = render_html(_with_summary(_summary(accepted_count=4)))

        assert "data-kind='Accepted rows' data-count='4'" in document
        assert "The baseline's entries were not kept." in document


class TestMarkdownVerdict:
    """Validate the sentence under the Markdown summary's heading."""

    def test_it_says_how_far_the_run_is_from_passing(self) -> None:
        """Ensure the pull request comment states the share and the threshold, as the report does."""
        document = render_markdown(_with_summary(_summary(threshold=0.005)))

        assert document.startswith(
            "### Veridelta: FAILED\n"
            "\n"
            "10 rows differ, 1% of the 1,000 source rows, above the threshold of 0.5%. "
            "2 columns drift.\n"
            "\n"
            "| Metric | Value |\n"
        )

    def test_it_counts_no_columns_when_the_limit_hides_them(self) -> None:
        """Ensure `report_top_columns_limit: 0` keeps the count of drifting columns out too."""
        document = render_markdown(_with_summary(_summary(report_limit=0)))

        assert (
            "10 rows differ, 1% of the 1,000 source rows, above the threshold of 0%.\n" in document
        )
        assert "drift" not in _visible(document).lower()

    def test_it_says_every_row_matches(self) -> None:
        """Ensure a clean run reads as one sentence."""
        summary = _summary(
            added_count=0, removed_count=0, changed_count=0, column_mismatches={}, is_match=True
        )

        document = render_markdown(_with_summary(summary))

        assert "### Veridelta: PASSED (Perfect Match)\n\nEvery row matches.\n\n" in document
