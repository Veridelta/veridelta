# Copyright 2026 The Veridelta Contributors
# SPDX-License-Identifier: Apache-2.0

"""Static checks for the GitHub Action, the GitLab CI template, and the workflows.

None of them can run inside the test suite, so these pin the contracts a typo
would break: every input a step reads is declared, no input is expanded inside a
shell script, third-party actions are pinned, the `veridelta run` command line
they build still parses with the CLI's own parser, and a release publishes only
a new version, only from its tag, with no more permission than each job needs.
The GitLab template keeps an input for each of the Action's, with the same
default, unless a listed reason exempts it. They also pin the CI safeguards: one required check covers every job, jobs have
time limits and a read-only token, and only jobs GitHub never started are re-run.
The live warehouse workflow starts only by hand and waits for a maintainer.
"""

import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import tomllib
from pathlib import Path
from typing import Any

import pytest
import yaml

from tests.integration import warehouse_harness
from veridelta import __version__
from veridelta.cli import build_parser

pytestmark = [pytest.mark.unit, pytest.mark.fast]

_ROOT = Path(__file__).resolve().parents[2]
_ACTION = _ROOT / "action.yml"
_GITLAB = _ROOT / "ci" / "gitlab" / "veridelta.yml"
_RELEASE = _ROOT / ".github" / "workflows" / "release.yml"
_RELEASE_NOTES = _ROOT / ".github" / "workflows" / "release-notes.yml"
_NOTES_SCRIPT = _ROOT / ".github" / "scripts" / "release-notes.sh"
_WORKFLOWS = sorted((_ROOT / ".github" / "workflows").glob("*.yml"))
_DEPENDABOT = _ROOT / ".github" / "dependabot.yml"
_DOCS = _ROOT / ".github" / "workflows" / "docs.yml"
_CI = _ROOT / ".github" / "workflows" / "ci.yml"
_SETUP = _ROOT / ".github" / "actions" / "setup" / "action.yml"
_RERUN = _ROOT / ".github" / "workflows" / "rerun-dropped.yml"
_LIVE = _ROOT / ".github" / "workflows" / "live.yml"
_EVALS = _ROOT / ".github" / "workflows" / "evals.yml"
_SECURITY = _ROOT / ".github" / "workflows" / "security-updates.yml"
_EXAMPLES = [_ROOT / "docs" / "ci.md", *sorted((_ROOT / "docs").glob("*/*.ipynb"))]
"""The pages whose workflow examples a user copies."""
_PINNED_ACTION = re.compile(r"uses: ([\w.-]+/[\w.-]+)@[0-9a-f]{40} # v(\d+)\.")
"""An action our workflows pin by commit, with the release comment beside it."""
_EXAMPLE_ACTION = re.compile(r"uses: ([\w.-]+/[\w.-]+)@v(\d+)\b")
"""An action an example pins by major version."""
_COMMIT_PIN = re.compile(r"[\w.-]+/[\w.-]+@[0-9a-f]{40}")


def _action() -> dict[str, Any]:
    """Load the composite action definition."""
    loaded: dict[str, Any] = yaml.safe_load(_ACTION.read_text(encoding="utf-8"))
    return loaded


def _steps() -> list[dict[str, Any]]:
    """Return the action's steps."""
    steps: list[dict[str, Any]] = _action()["runs"]["steps"]
    return steps


def _run_script() -> str:
    """Return the script of the step that runs Veridelta."""
    script: str = next(step for step in _steps() if step.get("id") == "run")["run"]
    return script


_OTEL_SEND_SWITCH = 'if [ "$VERIDELTA_OTEL_SEND" = "true" ]; then send="--otel-send"; fi'
"""The line that sets `$send`, which the run command expands unquoted."""


def _cli_arguments(script: str, send: str = "", baseline: str = "") -> list[str]:
    """Extract the `veridelta run` arguments from a script, with variables filled in.

    Args:
        script (str): Shell script containing one `veridelta run` invocation.
        send (str): What the unquoted `$send` expands to: nothing, or `--otel-send`.
        baseline (str): What the `baseline` array expands to: nothing, or
            `--baseline` and a quoted path.

    Returns:
        list[str]: The arguments after `veridelta`, as the CLI parser sees them.
    """
    line = next(line for line in script.splitlines() if "veridelta run" in line)
    command = line[line.index("veridelta run") :].split(">", 1)[0].replace(" $send ", f" {send} ")
    command = command.replace(' "${baseline[@]}"', f" {baseline}")
    # Row caps must be numbers for the parser; every other value is a path or name.
    filled = re.sub(
        r"\$\{?[A-Z_]*MAX_ROWS\}?|\$\[\[\s*inputs\.html-max-rows\s*\]\]", "1000", command
    )
    filled = re.sub(r"\$\{?[A-Za-z_][A-Za-z0-9_]*\}?", "placeholder", filled)
    filled = re.sub(r"\$\[\[\s*inputs\.[A-Za-z0-9_-]+\s*\]\]", "placeholder", filled)
    return shlex.split(filled)[1:]


def _run_step(tmp_path: Path, **inputs: str) -> tuple[subprocess.CompletedProcess[str], list[str]]:
    """Run the action's script as GitHub runs a bash step, with `uv` and `uvx` stubbed.

    Args:
        tmp_path (Path): A folder for the stubs, the outputs, and the summary.
        inputs (str): Variables to set, over defaults that pass every check.

    Returns:
        tuple[subprocess.CompletedProcess[str], list[str]]: The finished script, and the
            lines it wrote to `GITHUB_OUTPUT`. A file named `called` in `tmp_path` says a
            stub ran.
    """
    stubs = tmp_path / "bin"
    stubs.mkdir()
    for tool in ("uv", "uvx"):
        stub = stubs / tool
        # Each stub records its arguments, one to a line, in a file named after it.
        stub.write_text(
            f"#!/bin/sh\ntouch '{tmp_path / 'called'}'\n"
            f"printf '%s\\n' \"$@\" > '{tmp_path / tool}.args'\n",
            encoding="utf-8",
        )
        stub.chmod(0o755)
    output = tmp_path / "output"
    env = {
        "PATH": f"{stubs}{os.pathsep}{os.environ['PATH']}",
        "GITHUB_JOB": "compare",
        "GITHUB_OUTPUT": str(output),
        "GITHUB_STEP_SUMMARY": str(tmp_path / "summary"),
        "VERIDELTA_ACTION_PATH": str(_ROOT),
        "VERIDELTA_ARTIFACT_NAME": "",
        "VERIDELTA_BASELINE": "",
        "VERIDELTA_CONFIG": "veridelta.yaml",
        "VERIDELTA_EXTRAS": "",
        "VERIDELTA_HTML_MAX_ROWS": "1000",
        "VERIDELTA_MARKDOWN_MAX_ROWS": "0",
        "VERIDELTA_OTEL_SEND": "false",
        "VERIDELTA_OUT": str(tmp_path / "out"),
        "VERIDELTA_VERSION": "",
        **inputs,
    }
    finished = subprocess.run(
        ["bash", "--noprofile", "--norc", "-eo", "pipefail", "-c", _run_script()],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    return finished, output.read_text(encoding="utf-8").splitlines()


@pytest.mark.skipif(
    sys.platform == "win32",
    reason="The CI job for the action runs its script on Windows; here bash may be absent.",
)
class TestGitHubActionInputs:
    """Run the action's script with inputs a caller should never pass, as a workflow might."""

    def test_it_runs_veridelta_when_every_input_fits(self, tmp_path: Path) -> None:
        """Ensure inputs that fit their patterns reach the run, under the default artifact name."""
        finished, outputs = _run_step(tmp_path, VERIDELTA_EXTRAS="snowflake, fuzzy")

        assert finished.returncode == 0, finished.stderr
        assert (tmp_path / "called").exists()
        assert "artifact-name=veridelta-compare-veridelta.yaml" in outputs

    @pytest.mark.parametrize(
        ("baseline", "expected"),
        [
            pytest.param("", [], id="empty"),
            pytest.param(
                "checks/accepted rows.json",
                ["--baseline", "checks/accepted rows.json"],
                id="a path with a space",
            ),
            pytest.param(
                "$(touch injected).json",
                ["--baseline", "$(touch injected).json"],
                id="shell syntax",
            ),
        ],
    )
    def test_it_passes_the_baseline_as_one_argument(
        self, tmp_path: Path, baseline: str, expected: list[str]
    ) -> None:
        """Ensure an empty `baseline` adds nothing, and a path reaches the run whole, as text."""
        finished, _ = _run_step(tmp_path, VERIDELTA_BASELINE=baseline)

        assert finished.returncode == 0, finished.stderr
        arguments = (tmp_path / "uvx.args").read_text(encoding="utf-8").splitlines()
        assert arguments[arguments.index("--otel") + 2 :] == expected
        assert not (tmp_path / "injected").exists()

    def test_each_run_writes_its_reports_to_a_folder_of_its_own(self, tmp_path: Path) -> None:
        """Ensure a second run in one job leaves alone the reports an earlier run's outputs name.

        Both runs share one parent folder, as two steps of a job share `runner.temp`.
        """
        parent = tmp_path / "veridelta"
        runs: list[dict[str, str]] = []
        for name in ("first", "second"):
            (tmp_path / name).mkdir()
            finished, lines = _run_step(tmp_path / name, VERIDELTA_OUT=str(parent))
            assert finished.returncode == 0, finished.stderr
            outputs = {key: value for key, _, value in (line.partition("=") for line in lines)}
            arguments = (tmp_path / name / "uvx.args").read_text(encoding="utf-8").splitlines()
            assert arguments[arguments.index("--html") + 1] == outputs["report-html"]
            runs.append(outputs)

        first, second = runs
        for output in ("summary-json", "summary-markdown", "report-html", "otel-metrics"):
            assert first[output] != second[output], output
        assert Path(first["reports"]).parent == Path(second["reports"]).parent == parent
        assert Path(first["summary-json"]).is_file()

    @pytest.mark.parametrize(
        ("variable", "value", "message"),
        [
            pytest.param(
                "VERIDELTA_EXTRAS", "snowflake;touch x", "extras must be extra names", id="extras"
            ),
            pytest.param(
                "VERIDELTA_VERSION",
                "0.19.0 @ https://example.com/veridelta.whl",
                "version must be a release number",
                id="version",
            ),
            pytest.param(
                "VERIDELTA_ARTIFACT_NAME",
                "report\nstatus=match",
                "artifact-name may hold only",
                id="artifact-name",
            ),
        ],
    )
    def test_it_refuses_an_input_outside_its_pattern(
        self, tmp_path: Path, variable: str, value: str, message: str
    ) -> None:
        """Ensure a bad input installs nothing, writes no line of its own, and ends in an error.

        The step itself finishes, so the summary, the comment, and the verdict
        steps report the error as they do any other.
        """
        finished, outputs = _run_step(tmp_path, **{variable: value})

        assert finished.returncode == 0, finished.stderr
        assert f"::error::{message}" in finished.stdout
        assert not (tmp_path / "called").exists()
        assert "status=error" in outputs
        assert "exit-code=2" in outputs
        assert "status=match" not in outputs


class TestGitHubAction:
    """Pin the composite action's contract."""

    def test_it_declares_every_input_it_reads(self) -> None:
        """Ensure a renamed or misspelled input fails here rather than reading as empty."""
        declared = set(_action()["inputs"])
        # `if:` conditions read inputs without `${{ }}`, so match the bare form.
        referenced = set(re.findall(r"\binputs\.([A-Za-z0-9_-]+)", _ACTION.read_text()))

        assert referenced <= declared, referenced - declared
        assert referenced == declared, declared - referenced

    def test_it_never_expands_an_expression_inside_a_shell_script(self) -> None:
        """Ensure inputs reach scripts through `env` only, so none can inject shell syntax."""
        for step in _steps():
            if "run" in step:
                assert "${{" not in step["run"], step["name"]

    def test_it_names_a_shell_for_every_script(self) -> None:
        """Ensure composite steps run under bash on every runner, Windows included."""
        for step in _steps():
            if "run" in step:
                assert step.get("shell") == "bash", step["name"]

    def test_it_pins_third_party_actions_to_commits(self) -> None:
        """Ensure a moved tag upstream cannot change what this action runs."""
        for step in _steps():
            if "uses" in step:
                assert re.fullmatch(r"[\w.-]+/[\w.-]+@[0-9a-f]{40}", step["uses"]), step["uses"]

    def test_it_attests_the_reports_only_when_asked(self) -> None:
        """Ensure `attest` is off by default, and the step signs the three reports of a finished run.

        Attestation needs permissions the caller's workflow grants, and a
        private repository needs GitHub Enterprise Cloud, so it never runs
        unless the caller asks.
        """
        [attest] = [step for step in _steps() if "actions/attest@" in step.get("uses", "")]

        assert _action()["inputs"]["attest"]["default"] == "false"
        assert attest["if"] == "inputs.attest == 'true' && steps.run.outputs.summary-json != ''"
        assert attest["with"]["subject-path"].splitlines() == [
            "${{ steps.run.outputs.summary-json }}",
            "${{ steps.run.outputs.summary-markdown }}",
            "${{ steps.run.outputs.report-html }}",
        ]

    def test_its_docs_name_the_permissions_attestation_needs(self) -> None:
        """Ensure a caller reads which permissions to grant before turning `attest` on."""
        guide = (_ROOT / "docs" / "ci.md").read_text(encoding="utf-8")

        for permission in ("id-token: write", "attestations: write", "artifact-metadata: write"):
            assert permission in guide, permission

    def test_its_outputs_are_written_by_the_run_step(self) -> None:
        """Ensure each declared output is one the script actually sets."""
        script = _run_script()
        for name, output in _action()["outputs"].items():
            match = re.fullmatch(r"\$\{\{ steps\.run\.outputs\.([a-z-]+) \}\}", output["value"])
            assert match is not None, name
            assert f'echo "{match.group(1)}=' in script, name

    def test_its_command_line_parses_with_the_cli(self) -> None:
        """Ensure a renamed CLI flag breaks this test instead of every user's workflow."""
        arguments = _cli_arguments(_run_script())

        parsed = build_parser().parse_args(arguments)

        assert parsed.command == "run"
        assert parsed.json is True
        assert parsed.html == "placeholder/report.html"
        assert parsed.markdown == "placeholder/summary.md"
        assert parsed.markdown_max_rows == 1000
        assert parsed.otel == "placeholder/otel-metrics.json"
        assert parsed.otel_send is False
        assert parsed.baseline is None

    def test_it_sends_the_metrics_only_when_asked(self) -> None:
        """Ensure `otel-send` defaults off, and when true adds the flag the CLI parses."""
        inputs = _action()["inputs"]
        step = next(step for step in _steps() if step.get("id") == "run")
        script = _run_script()

        assert inputs["otel-send"]["default"] == "false"
        assert step["env"]["VERIDELTA_OTEL_SEND"] == "${{ inputs.otel-send }}"
        assert script.index(_OTEL_SEND_SWITCH) < script.index("veridelta run")
        parsed = build_parser().parse_args(_cli_arguments(script, "--otel-send"))
        assert parsed.otel_send is True

    def test_it_passes_a_baseline_only_when_given(self) -> None:
        """Ensure `baseline` defaults to empty, and a path given adds a flag the CLI parses."""
        inputs = _action()["inputs"]
        step = next(step for step in _steps() if step.get("id") == "run")

        assert inputs["baseline"]["default"] == ""
        assert step["env"]["VERIDELTA_BASELINE"] == "${{ inputs.baseline }}"
        arguments = _cli_arguments(_run_script(), baseline="--baseline 'checks/accepted rows.json'")
        parsed = build_parser().parse_args(arguments)
        assert parsed.baseline == "checks/accepted rows.json"

    def test_it_exposes_the_metrics_file_only_for_a_finished_run(self) -> None:
        """Ensure `otel-metrics` names the export after a match or drift, and is empty on error."""
        script = _run_script()

        assert _action()["outputs"]["otel-metrics"]["value"] == (
            "${{ steps.run.outputs.otel-metrics }}"
        )
        assert 'echo "otel-metrics="\n' in script
        assert 'echo "otel-metrics=$out/otel-metrics.json"\n' in script


def _gitlab() -> tuple[dict[str, Any], dict[str, Any]]:
    """Load the GitLab template's `spec` header and its job document."""
    header, jobs = yaml.safe_load_all(_GITLAB.read_text(encoding="utf-8"))
    return header, jobs


def _gitlab_job() -> dict[str, Any]:
    """Return the template's single job."""
    _, jobs = _gitlab()
    (job,) = jobs.values()
    found: dict[str, Any] = job
    return found


def _gitlab_run_line() -> str:
    """Return the line of the job's script that runs `veridelta run`."""
    script: str = _gitlab_job()["script"][0]
    return next(line for line in script.splitlines() if "veridelta run" in line)


def _as_action_default(value: object) -> str:
    """Write a typed GitLab default as the Action's text, such as `true` or `1000`."""
    return str(value).lower() if isinstance(value, bool) else str(value)


_GITLAB_EXEMPT = {
    "github-token": "The merge request note reads the masked VERIDELTA_GITLAB_TOKEN variable.",
    "artifact-name": "GitLab keeps each job's artifacts apart, so no name can collide.",
    "baseline": "The template is frozen, as decisions/gitlab-template-is-frozen.md records.",
    "attest": "GitHub artifact attestations exist only in GitHub Actions, and the template is frozen.",
}
"""Action inputs the GitLab template lacks, and why."""

_GITLAB_PLACEMENT = {"stage", "job-name", "image"}
"""GitLab inputs that place the job in a pipeline, which a workflow does itself."""

_GITLAB_OWN_DEFAULTS = {
    "version": "Both install the release they ship with: the Action reads its ref, the template names it.",
    "python-version": "The image already holds a Python, so the template asks for none unless told.",
}
"""Shared inputs whose GitLab default differs from the Action's, and why."""


class TestDocumentedWorkflows:
    """Keep the workflow examples a user copies on the action majors our own workflows run."""

    def test_the_examples_pin_the_majors_our_workflows_run(self) -> None:
        """Ensure an example cannot fall behind the actions `ci.yml` pins by commit.

        The release comment beside each commit pin names the version, so the major an
        example shows is held to it. An action the workflows do not use, such as this
        repository's own, is not checked. CI runs uv through the setup its jobs share.
        """
        majors = dict(
            _PINNED_ACTION.findall(
                _CI.read_text(encoding="utf-8") + _SETUP.read_text(encoding="utf-8")
            )
        )
        stale = [
            f"{page.name}: {action}@v{major}, where ci.yml runs v{majors[action]}"
            for page in _EXAMPLES
            for action, major in _EXAMPLE_ACTION.findall(page.read_text(encoding="utf-8"))
            if action in majors and major != majors[action]
        ]

        assert {"actions/checkout", "astral-sh/setup-uv"} <= majors.keys()
        assert not stale, "Update these examples:\n" + "\n".join(stale)


class TestGitLabTemplate:
    """Pin the GitLab CI template's contract."""

    def test_it_declares_every_input_it_reads(self) -> None:
        """Ensure each `$[[ inputs.x ]]` is declared, and each declared input is used."""
        header, _ = _gitlab()
        declared = set(header["spec"]["inputs"])
        referenced = set(re.findall(r"\$\[\[\s*inputs\.([A-Za-z0-9_-]+)", _GITLAB.read_text()))

        assert referenced == declared

    def test_it_passes_inputs_to_the_script_as_variables(self) -> None:
        """Ensure no input is interpolated into the shell script itself."""
        for line in _gitlab_job()["script"]:
            assert "$[[" not in line

    def test_each_input_reaches_the_script_through_its_own_variable(self) -> None:
        """Ensure each input the script needs arrives as a `VERIDELTA_` variable it reads."""
        header, _ = _gitlab()
        job = _gitlab_job()
        expected = {
            "VERIDELTA_" + name.upper().replace("-", "_"): f"$[[ inputs.{name} ]]"
            for name in set(header["spec"]["inputs"]) - _GITLAB_PLACEMENT
        }

        assert job["variables"] == expected
        for variable in expected:
            assert "$" + variable in job["script"][0], variable

    def test_it_has_an_input_for_each_action_input(self) -> None:
        """Ensure the template keeps pace with the Action, unless a listed reason exempts an input."""
        header, _ = _gitlab()
        gitlab = set(header["spec"]["inputs"])
        action = set(_action()["inputs"])

        assert action - gitlab == set(_GITLAB_EXEMPT)
        assert gitlab - action == _GITLAB_PLACEMENT

    def test_its_defaults_match_the_action(self) -> None:
        """Ensure a shared input starts from the Action's value, unless a listed reason differs."""
        header, _ = _gitlab()
        gitlab = header["spec"]["inputs"]
        action = _action()["inputs"]

        differ = {
            name
            for name in gitlab.keys() & action.keys()
            if _as_action_default(gitlab[name]["default"]) != action[name]["default"]
        }

        assert differ == set(_GITLAB_OWN_DEFAULTS)

    def test_its_command_line_parses_with_the_cli(self) -> None:
        """Ensure a renamed CLI flag breaks this test instead of every pipeline."""
        arguments = _cli_arguments(_gitlab_job()["script"][0])

        parsed = build_parser().parse_args(arguments)

        assert parsed.command == "run"
        assert parsed.json is True
        assert parsed.html == "placeholder/report.html"
        assert parsed.markdown == "placeholder/summary.md"
        assert parsed.markdown_max_rows == 1000
        assert parsed.otel == "placeholder/otel-metrics.json"
        assert parsed.otel_send is False

    def test_it_runs_in_the_working_directory_with_the_python_asked_for(self) -> None:
        """Ensure the run starts in `working-directory`, with `--python` only when one is set.

        The `cd` runs in a subshell, so the note and the verdict that follow
        still run from the project directory.
        """
        header, _ = _gitlab()

        assert _gitlab_run_line().startswith(
            '(cd "$VERIDELTA_WORKING_DIRECTORY" && uvx '
            '${VERIDELTA_PYTHON_VERSION:+--python "$VERIDELTA_PYTHON_VERSION"} '
            '--from "$spec" veridelta run '
        )
        assert header["spec"]["inputs"]["python-version"]["default"] == ""

    def test_it_keeps_the_reports_as_artifacts_only_when_asked(self) -> None:
        """Ensure kept reports land in the artifact path, and others in a temporary directory."""
        header, _ = _gitlab()
        job = _gitlab_job()
        script = job["script"][0]
        line = _gitlab_run_line()
        (path,) = job["artifacts"]["paths"]
        directory = path.rstrip("/")

        assert header["spec"]["inputs"]["upload-artifact"] == {
            "description": header["spec"]["inputs"]["upload-artifact"]["description"],
            "type": "boolean",
            "default": True,
        }
        assert job["artifacts"]["when"] == "always"
        assert (
            'if [ "$VERIDELTA_UPLOAD_ARTIFACT" = "true" ]; then\n'
            f'  report="$CI_PROJECT_DIR/{directory}"\n'
            "else\n"
            "  report=$(mktemp -d)\n"
            "fi\n"
        ) in script
        for name in ("report.html", "summary.md", "otel-metrics.json"):
            assert f'"$report/{name}"' in line, name
        assert line.endswith(' > "$report/summary.json")')
        # Every later step reads the reports through `$report`, never the artifact path.
        assert script.count(directory) == 1

    def test_its_merge_request_note_reads_the_summary_wherever_it_lands(self) -> None:
        """Ensure the note reads `summary.md` from the report directory, kept or not."""
        script = _gitlab_job()["script"][0]

        assert "VERIDELTA_REPORT=\"$report\" python3 - <<'PY'" in script
        assert 'os.path.join(os.environ["VERIDELTA_REPORT"], "summary.md")' in script

    def test_it_sends_the_metrics_only_when_asked(self) -> None:
        """Ensure `otel-send` defaults off, and when true adds the flag the CLI parses."""
        header, _ = _gitlab()
        script = _gitlab_job()["script"][0]

        assert header["spec"]["inputs"]["otel-send"] == {
            "description": header["spec"]["inputs"]["otel-send"]["description"],
            "type": "boolean",
            "default": False,
        }
        assert _gitlab_job()["variables"]["VERIDELTA_OTEL_SEND"] == "$[[ inputs.otel-send ]]"
        assert script.index(_OTEL_SEND_SWITCH) < script.index("veridelta run")
        parsed = build_parser().parse_args(_cli_arguments(script, "--otel-send"))
        assert parsed.otel_send is True

    def test_it_installs_the_release_it_ships_with(self) -> None:
        """Ensure commitizen keeps the default version in step with the package.

        `cz bump` rewrites the line marked `veridelta-version`, so a template
        included from a release tag installs that same release.
        """
        header, _ = _gitlab()

        assert header["spec"]["inputs"]["version"]["default"] == __version__

    def test_its_merge_request_note_script_compiles(self) -> None:
        """Ensure the embedded Python that posts the note is at least valid syntax."""
        script = _gitlab_job()["script"][0]
        body = script.split("<<'PY'", 1)[1].split("\nPY\n", 1)[0]

        compile(body.split("\n", 1)[1], "note.py", "exec")


def _release() -> dict[str, Any]:
    """Load the release workflow."""
    loaded: dict[str, Any] = yaml.safe_load(_RELEASE.read_text(encoding="utf-8"))
    return loaded


def _release_triggers() -> dict[str, Any]:
    """Return the release workflow's triggers.

    YAML 1.1 reads a bare `on` key as the boolean `True`, which is how PyYAML
    loads every GitHub workflow.
    """
    workflow: dict[Any, Any] = yaml.safe_load(_RELEASE.read_text(encoding="utf-8"))
    triggers: dict[str, Any] = workflow[True] if True in workflow else workflow["on"]
    return triggers


def _release_job(name: str) -> dict[str, Any]:
    """Return one job of the release workflow."""
    job: dict[str, Any] = _release()["jobs"][name]
    return job


def _release_script(name: str) -> str:
    """Return every shell script of one release job, joined."""
    return "\n".join(step["run"] for step in _release_job(name)["steps"] if "run" in step)


class TestReleaseWorkflow:
    """Pin the release workflow: a merged version bump becomes a tag, a package, and a page.

    PyPI's trusted publisher is bound to this file's name and to the `pypi`
    environment, so neither may change without updating PyPI first.
    """

    def test_it_runs_on_main_on_version_tags_and_by_hand(self) -> None:
        """Ensure merges reach the tagging job and version tags reach publishing."""
        triggers = _release_triggers()

        assert set(triggers) == {"push", "workflow_dispatch"}
        assert triggers["push"]["branches"] == ["main"]
        assert triggers["push"]["tags"] == ["v[0-9]+.[0-9]+.[0-9]+"]

    def test_it_runs_on_main_only_when_the_version_file_changes(self) -> None:
        """Ensure a merge that cannot change the version starts no release run.

        The version lives in pyproject.toml, so a merge that leaves it alone
        would only find the version on PyPI. GitHub checks no paths on a tag
        push, so the filter never stops a version tag from publishing.
        """
        assert _release_triggers()["push"]["paths"] == ["pyproject.toml"]
        assert '"pyproject.toml"' in _release_script("tag")

    def test_runs_on_one_ref_take_turns(self) -> None:
        """Ensure two merges never race to make one tag, and no run stops partway.

        A group per commit would let the runs of two quick merges both find the
        tag missing and both push it. GitHub cancels only a run that is still
        waiting, and the newer run behind it tags the version on main.
        """
        assert _release()["concurrency"] == {
            "group": "release-${{ github.ref }}",
            "cancel-in-progress": False,
        }

    def test_it_tags_only_from_main(self) -> None:
        """Ensure a branch dispatched by hand cannot tag its own commit."""
        assert _release_job("tag")["if"] == "github.ref == 'refs/heads/main'"

    def test_it_tags_only_a_version_pypi_lacks(self) -> None:
        """Ensure a merge that leaves the version alone releases nothing.

        Only a 404 from PyPI's page for the version continues; a version PyPI
        already has stops cleanly, and any other answer fails the job rather
        than guessing.
        """
        script = _release_script("tag")

        assert '["project"]["version"]' in script
        assert '"https://pypi.org/pypi/veridelta/${version}/json"' in script
        assert re.search(r"^\s*200\)[^\n]*exit 0", script, re.MULTILINE)
        assert re.search(r"^\s*404\) ;;", script, re.MULTILINE)
        assert re.search(r"^\s*\*\)[^\n]*exit 1", script, re.MULTILINE)

    def test_it_tags_the_merged_commit_and_never_moves_a_tag(self) -> None:
        """Ensure an annotated tag lands on the commit that carries the version.

        A merge that lands while the version still awaits its release finds the
        tag on the earlier commit. That commit is the one released, so the job
        notes it and carries on rather than moving the tag or failing: the only
        failure left is PyPI answering something other than 200 or 404.
        """
        script = _release_script("tag")

        assert 'git tag -a "$tag" -m "$tag" "$GITHUB_SHA"' in script
        assert '!= "$GITHUB_SHA"' in script
        assert "::notice::${tag} is on ${existing}" in script
        assert not re.search(r"git (tag|push)\b[^\n]*\s(-f|--force)\b", script)
        assert script.count("exit 1") == 1

    def test_it_starts_the_publish_run_only_for_a_tag_it_made(self) -> None:
        """Ensure a tag's publish run is started once, with the tag, and never by a later merge.

        A merge that lands while the run waits for the `pypi` approval ends the
        job on finding the tag, so the approval is never asked twice. The job
        consults no listing of runs: one left a waiting run out and started a
        second one. A run that was rejected or cancelled is started again by
        hand, on the tag, as `CONTRIBUTING.md` says.
        """
        script = _release_script("tag")
        found = 'if [ -n "$existing" ]; then'
        dispatch = f'gh workflow run {_RELEASE.name} --ref "$tag"'

        assert found in script
        assert re.search(r'exists, so its publish run is not started again\."\n\s*exit 0', script)
        assert "gh run list" not in script
        assert "actions/workflows" not in script
        assert script.index(found) < script.index("git tag -a") < script.index(dispatch)

    def test_it_starts_the_publish_run_on_the_new_tag(self) -> None:
        """Ensure the tag is published although a token-pushed tag starts no workflow.

        GitHub starts no run for a tag pushed with the job's own token, but it
        does for a `workflow_dispatch`, so the job dispatches this file on the tag.
        """
        assert f'gh workflow run {_RELEASE.name} --ref "$tag"' in _release_script("tag")

    def test_it_publishes_only_from_a_version_tag(self) -> None:
        """Ensure a push to main never builds or uploads a package."""
        publish = _release_job("publish")

        assert _release_job("build")["if"] == "startsWith(github.ref, 'refs/tags/v')"
        assert publish["if"].startswith("startsWith(github.ref, 'refs/tags/v') && ")
        assert publish["needs"] == "build"
        assert publish["environment"]["name"] == "pypi"

    def test_it_refuses_a_tag_that_names_another_version(self) -> None:
        """Ensure a hand-pushed `v1.2.3` on a commit at another version builds nothing."""
        script = _release_script("build")

        assert '"v${version}" != "$GITHUB_REF_NAME"' in script
        assert script.index("GITHUB_REF_NAME") < script.index("uv build")

    def test_the_job_that_can_publish_runs_no_code_from_the_release(self) -> None:
        """Ensure the code being released never runs where the PyPI token can be minted.

        The build, its backend, and the release's own code run in a job that
        cannot publish. The publish job checks out nothing and runs no script:
        it downloads the built files and hands them to PyPI's own action, which
        attests each one with the run's identity.
        """
        steps = _release_job("publish")["steps"]
        uses = [str(step["uses"]).split("@")[0] for step in steps]
        upload = steps[-1]["with"]

        assert uses == ["actions/download-artifact", "pypa/gh-action-pypi-publish"]
        assert not any("run" in step for step in steps)
        assert steps[0]["with"]["name"] == "dist"
        assert upload["attestations"] is True
        assert upload["skip-existing"] is True

    def test_the_build_backend_is_pinned_for_every_uv_build(self) -> None:
        """Ensure a new hatchling release reaches PyPI only through a reviewed change."""
        pyproject = tomllib.loads((_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
        constraints = pyproject["tool"]["uv"]["build-constraint-dependencies"]

        assert pyproject["build-system"]["build-backend"] == "hatchling.build"
        assert len(constraints) == 1
        assert re.fullmatch(r"hatchling==\d+\.\d+\.\d+", constraints[0])

    def test_it_uploads_only_files_pypi_lacks(self) -> None:
        """Ensure a release never fails by uploading a file PyPI already has.

        PyPI refuses a file name it has seen, even with new content, and a
        rebuilt sdist rarely matches the uploaded one byte for byte. So the
        built files PyPI already lists are left out before uploading, and the
        upload is skipped when none are left.
        """
        build = _release_job("build")
        steps = {step["name"]: step for step in build["steps"]}
        names = list(steps)
        script = steps["Leave Out Files PyPI Already Has"]["run"]
        kept = steps["Keep the Files to Publish"]

        assert names.index("Build Sdist and Wheel") < names.index(
            "Leave Out Files PyPI Already Has"
        )
        assert names.index("Leave Out Files PyPI Already Has") < names.index(
            "Keep the Files to Publish"
        )
        assert '"https://pypi.org/pypi/veridelta/${version}/json"' in script
        assert 'rm "dist/${name}"' in script
        assert 'echo "files=${left}" >> "$GITHUB_OUTPUT"' in script
        assert build["outputs"] == {"files": "${{ steps.upload.outputs.files }}"}
        assert kept["if"] == "steps.upload.outputs.files != '0'"
        assert kept["with"]["name"] == "dist"
        assert kept["with"]["overwrite"] is True
        assert _release_job("publish")["if"].endswith(" && needs.build.outputs.files != '0'")

    def test_it_creates_the_release_page_after_publishing(self) -> None:
        """Ensure the GitHub Release appears only once the package is on PyPI.

        The publish job is skipped when PyPI already has every file, and the
        page is still made then, as on a rerun after a release that stopped
        partway. A failed or cancelled build or publish makes no page.
        """
        release = _release_job("github-release")
        script = _release_script("github-release")

        assert release["needs"] == ["build", "publish"]
        assert " ".join(release["if"].split()) == (
            "!cancelled() && needs.build.result == 'success' && "
            "(needs.publish.result == 'success' || needs.publish.result == 'skipped')"
        )
        assert (
            'gh release create "$TAG" --verify-tag "${notes[@]}" --title "$TAG" --latest="$latest"'
        ) in script
        assert 'gh release view "$TAG"' in script

    def test_its_notes_come_from_the_tags_changelog(self) -> None:
        """Ensure a release's notes are its version's section of CHANGELOG.md, at the tag.

        The job checks out only the changelog and the script that reads it, with
        no token kept, and a version the changelog has no section for takes
        GitHub's generated notes. A rerun refreshes an existing release's notes.
        """
        [checkout, *_] = _release_job("github-release")["steps"]
        script = _release_script("github-release")

        assert checkout["uses"].startswith("actions/checkout@")
        assert checkout["with"]["persist-credentials"] is False
        assert checkout["with"]["sparse-checkout"].split() == [
            "CHANGELOG.md",
            ".github/scripts/release-notes.sh",
        ]
        assert (
            'bash .github/scripts/release-notes.sh CHANGELOG.md "$TAG" "$previous" "$GH_REPO"'
            in script
        )
        assert "notes=(--generate-notes)" in script
        assert 'gh release edit "$TAG" --notes-file notes.md' in script

    def test_it_marks_the_newest_version_latest(self) -> None:
        """Ensure the newest version's release is Latest, and only that one.

        Latest goes to the highest full version tag, so a rerun on an older
        tag cannot take it from a newer release, and an existing release of
        the newest version is marked Latest too.
        """
        script = _release_script("github-release")

        assert "matching-refs/tags/v" in script
        assert "grep -E '^v[0-9]+\\.[0-9]+\\.[0-9]+$'" in script
        assert "sort -V" in script
        assert 'gh release edit "$TAG" --latest' in script

    def test_each_job_gets_only_the_permissions_it_needs(self) -> None:
        """Ensure write access is granted per job, never to the whole workflow."""
        assert _release()["permissions"] == {"contents": "read"}
        assert _release_job("tag")["permissions"] == {"contents": "write", "actions": "write"}
        assert _release_job("build")["permissions"] == {"contents": "read"}
        assert _release_job("publish")["permissions"] == {"id-token": "write"}
        assert _release_job("github-release")["permissions"] == {"contents": "write"}


@pytest.mark.skipif(
    sys.platform == "win32",
    reason="The release jobs run the script with bash on a Linux runner.",
)
class TestReleaseNotes:
    """Hold the release notes to the changelog section the release pull request wrote."""

    @staticmethod
    def _notes(changelog: Path, tag: str, previous: str) -> str:
        """Run the script as the release jobs do, and return what it prints."""
        ran = subprocess.run(
            ["bash", str(_NOTES_SCRIPT), str(changelog), tag, previous, "Veridelta/veridelta"],
            capture_output=True,
            text=True,
            check=True,
        )
        return ran.stdout

    def test_they_are_the_versions_section_on_one_line_a_paragraph(self) -> None:
        """Ensure the newest version's notes are its section, unwrapped, and a compare link."""
        changelog = _ROOT / "CHANGELOG.md"
        heads = re.findall(
            r"^## (v[0-9.]+) \(", changelog.read_text(encoding="utf-8"), re.MULTILINE
        )
        tag, previous = heads[0], heads[1]

        notes = self._notes(changelog, tag, previous)

        assert "## v" not in notes
        assert notes.endswith(
            f"**Full Changelog**: https://github.com/Veridelta/veridelta/compare/{previous}...{tag}\n"
        )
        first = notes.split("\n\n")[0]
        assert "\n" not in first
        assert first in " ".join(changelog.read_text(encoding="utf-8").split("\n"))

    def test_they_keep_headings_lists_and_code_and_join_wrapped_lines(self, tmp_path: Path) -> None:
        """Ensure a wrapped paragraph and list item join, and a code block stays as written."""
        changelog = tmp_path / "CHANGELOG.md"
        changelog.write_text(
            "## v0.2.0 (2026-01-02)\n\nA paragraph that wraps\nonto a second line.\n\n"
            "```python\nfirst = 1\nsecond = 2\n```\n\n### Fix\n\n- a fix that wraps\n"
            "  onto a second line (#2)\n- another fix (#3)\n\n## v0.1.0 (2026-01-01)\n\nOlder.\n",
            encoding="utf-8",
        )

        notes = self._notes(changelog, "v0.2.0", "v0.1.0")

        assert notes == (
            "A paragraph that wraps onto a second line.\n\n"
            "```python\nfirst = 1\nsecond = 2\n```\n\n### Fix\n\n"
            "- a fix that wraps onto a second line (#2)\n- another fix (#3)\n\n"
            "**Full Changelog**: https://github.com/Veridelta/veridelta/compare/v0.1.0...v0.2.0\n"
        )

    def test_the_first_version_has_no_compare_link(self, tmp_path: Path) -> None:
        """Ensure a version with no version before it gets its section alone."""
        changelog = tmp_path / "CHANGELOG.md"
        changelog.write_text("## v0.1.0 (2026-01-01)\n\nFirst.\n", encoding="utf-8")

        assert self._notes(changelog, "v0.1.0", "") == "First.\n"

    def test_they_are_empty_for_a_version_without_a_section(self, tmp_path: Path) -> None:
        """Ensure a version the changelog lacks prints nothing, so the release keeps other notes."""
        changelog = tmp_path / "CHANGELOG.md"
        changelog.write_text("## v0.1.0 (2026-01-01)\n\nFirst.\n", encoding="utf-8")

        assert self._notes(changelog, "v0.1.1", "v0.1.0") == ""
        assert self._notes(changelog, "v0.1", "") == ""


class TestReleaseNotesWorkflow:
    """Pin the workflow that rewrites the notes of existing releases from the changelog."""

    def test_it_runs_only_by_hand_with_write_access_in_its_one_job(self) -> None:
        """Ensure only a dispatch runs it, and only its job may edit releases."""
        workflow = _workflow(_RELEASE_NOTES)
        # YAML reads the key `on` as True.
        assert set(workflow[True]) == {"workflow_dispatch"}
        assert workflow[True]["workflow_dispatch"]["inputs"]["tags"]["default"] == "all"
        assert workflow["permissions"] == {"contents": "read"}
        assert workflow["jobs"]["notes"]["permissions"] == {"contents": "write"}

    def test_it_reads_the_changelog_through_the_release_script(self) -> None:
        """Ensure it writes the notes a new release gets, and edits only version tags."""
        [checkout, rewrite] = _workflow(_RELEASE_NOTES)["jobs"]["notes"]["steps"]
        script = rewrite["run"]

        assert checkout["with"]["persist-credentials"] is False
        assert checkout["with"]["sparse-checkout"].split() == [
            "CHANGELOG.md",
            ".github/scripts/release-notes.sh",
        ]
        assert (
            'bash .github/scripts/release-notes.sh CHANGELOG.md "$tag" "$previous" "$GH_REPO"'
            in script
        )
        assert "grep -E '^v[0-9]+\\.[0-9]+\\.[0-9]+$'" in script
        assert 'grep -qx -- "$tag" <<< "$tags"' in script
        assert 'gh release edit "$tag" --notes-file notes.md' in script


def _workflow(path: Path) -> dict[Any, Any]:
    """Load a workflow file."""
    loaded: dict[Any, Any] = yaml.safe_load(path.read_text(encoding="utf-8"))
    return loaded


def _workflow_steps(path: Path) -> list[dict[str, Any]]:
    """Return every step of every job in a workflow file, or of a composite action."""
    loaded: dict[str, Any] = yaml.safe_load(path.read_text(encoding="utf-8"))
    if "runs" in loaded:
        return list(loaded["runs"]["steps"])
    return [step for job in loaded["jobs"].values() for step in job.get("steps", [])]


class TestWorkflowPins:
    """Pin the third-party actions every workflow runs, and keep the pins current."""

    def test_it_finds_the_workflows(self) -> None:
        """Ensure a moved workflows folder cannot silently skip every check below."""
        assert {path.name for path in _WORKFLOWS} >= {
            "ci.yml",
            "docs.yml",
            "evals.yml",
            "live.yml",
            "release.yml",
            "rerun-dropped.yml",
            "security-updates.yml",
        }

    @pytest.mark.parametrize("workflow", _WORKFLOWS, ids=lambda path: path.name)
    def test_it_never_expands_an_expression_inside_a_shell_script(self, workflow: Path) -> None:
        """Ensure values reach scripts through `env` only, so none can inject shell syntax.

        A branch name or a pull request title is chosen by whoever opens it, and
        `${{ }}` would paste it into the script before the shell parses it.
        """
        for name, job in _workflow(workflow)["jobs"].items():
            for step in job.get("steps", []):
                if "run" in step:
                    assert "${{" not in step["run"], (workflow.name, name, step["name"])

    @pytest.mark.parametrize("workflow", [*_WORKFLOWS, _SETUP], ids=lambda path: path.name)
    def test_it_pins_every_action_to_a_commit(self, workflow: Path) -> None:
        """Ensure a moved tag upstream cannot change what CI runs or what a release publishes.

        The release workflow holds `id-token: write` for PyPI, so an action it
        runs by tag could publish whatever that tag points at next.
        """
        for step in _workflow_steps(workflow):
            uses = step.get("uses")
            if uses is None or uses.startswith("./"):
                continue
            assert _COMMIT_PIN.fullmatch(uses), f"{workflow.name}: {uses}"

    @pytest.mark.parametrize("workflow", _WORKFLOWS, ids=lambda path: path.name)
    def test_only_a_job_that_pushes_keeps_its_token_in_the_checkout(self, workflow: Path) -> None:
        """Ensure a checkout leaves no token in `.git/config` for the steps after it.

        The packages a job installs run with that token otherwise. Only the
        release `tag` job pushes from its checkout, so only it keeps the token.
        The docs deploy checks nothing out and pushes through `gh`.
        """
        pushers = {("release.yml", "tag")}
        jobs: dict[str, Any] = yaml.safe_load(workflow.read_text(encoding="utf-8"))["jobs"]
        for name, job in jobs.items():
            for step in job.get("steps", []):
                if not str(step.get("uses", "")).startswith("actions/checkout@"):
                    continue
                kept = step.get("with", {}).get("persist-credentials", True)
                assert kept is ((workflow.name, name) in pushers), f"{workflow.name}: {name}"

    @pytest.mark.parametrize("workflow", [*_WORKFLOWS, _SETUP], ids=lambda path: path.name)
    def test_it_installs_only_what_the_lockfile_pins(self, workflow: Path) -> None:
        """Ensure a lockfile that no longer matches `pyproject.toml` fails the job.

        Without `--locked`, `uv sync` resolves again and installs the newest
        versions it finds, which no one reviewed.
        """
        for step in _workflow_steps(workflow):
            for command in re.findall(r"\buv sync\b[^\n]*", step.get("run", "")):
                assert "--locked" in command, (workflow.name, command)

    def test_ci_runs_one_pinned_uv(self) -> None:
        """Ensure CI runs one uv release, which changes only when a person changes it.

        Without a `version`, `setup-uv` installs the newest uv on every run.
        """
        versions = {
            str(step["with"].get("version"))
            for workflow in (_SETUP, _DOCS, _LIVE, _RELEASE)
            for step in _workflow_steps(workflow)
            if str(step.get("uses", "")).startswith("astral-sh/setup-uv@")
        }

        assert len(versions) == 1
        assert re.fullmatch(r"\d+\.\d+\.\d+", versions.pop())

    def test_every_container_image_is_pinned_by_digest(self) -> None:
        """Ensure a moved tag upstream cannot change the containers CI or the Dev Container runs.

        Each image keeps its tag beside the digest, so a reader sees the release.
        """
        images = [
            str(service["image"])
            for workflow in _WORKFLOWS
            for job in _workflow(workflow)["jobs"].values()
            for service in job.get("services", {}).values()
        ]
        dockerfile = (_ROOT / ".devcontainer" / "Dockerfile").read_text(encoding="utf-8")
        images += re.findall(r"^(?:FROM\s+|COPY --from=)(\S+)", dockerfile, re.MULTILINE)

        assert len(images) == 7
        for image in images:
            assert re.fullmatch(r"[\w./-]+:[\w.-]+@sha256:[0-9a-f]{64}", image), image

    @pytest.mark.parametrize(
        "path", [*_WORKFLOWS, _ACTION, _SETUP], ids=lambda path: path.parent.name + "/" + path.name
    )
    def test_it_names_the_release_behind_every_pin(self, path: Path) -> None:
        """Ensure each commit pin says which release it is, as Dependabot keeps it."""
        for line in path.read_text(encoding="utf-8").splitlines():
            if re.search(r"uses: " + _COMMIT_PIN.pattern, line):
                assert re.search(r"@[0-9a-f]{40} # v\d+(\.\d+)*$", line), line

    def test_dependabot_keeps_the_pins_and_the_lockfile_current(self) -> None:
        """Ensure Dependabot updates action pins, `uv.lock`, and the Dev Container's images.

        It never raises the package's floors.
        """
        config: dict[str, Any] = yaml.safe_load(_DEPENDABOT.read_text(encoding="utf-8"))
        updates = {update["package-ecosystem"]: update for update in config["updates"]}

        assert config["version"] == 2
        assert set(updates) == {"github-actions", "uv", "docker"}
        assert updates["github-actions"]["directories"] == [
            "/",
            "/" + _SETUP.parent.relative_to(_ROOT).as_posix(),
        ]
        assert updates["uv"]["directory"] == "/"
        assert updates["docker"]["directory"] == "/.devcontainer"
        assert all(update["schedule"]["interval"] == "weekly" for update in updates.values())
        # The floors in pyproject.toml are a promise to users; only the lockfile moves.
        assert updates["uv"]["versioning-strategy"] == "lockfile-only"

    def test_the_dev_container_stays_on_the_oldest_supported_python(self) -> None:
        """Ensure the Dev Container runs the oldest Python the package supports.

        Dependabot reads the tag `1-3.11-bookworm` as version 1.3.11, so it
        offers `3.14-bookworm` as a major update. Ignoring every update type
        for the image keeps its tag, while its digest still moves.
        """
        config: dict[str, Any] = yaml.safe_load(_DEPENDABOT.read_text(encoding="utf-8"))
        docker = next(u for u in config["updates"] if u["package-ecosystem"] == "docker")
        ignored = {rule["dependency-name"]: set(rule["update-types"]) for rule in docker["ignore"]}
        with (_ROOT / "pyproject.toml").open("rb") as file:
            floor = tomllib.load(file)["project"]["requires-python"].removeprefix(">=")
        dockerfile = (_ROOT / ".devcontainer" / "Dockerfile").read_text(encoding="utf-8")
        image = f"mcr.microsoft.com/devcontainers/python:1-{floor}-bookworm"

        assert f"FROM {image}@sha256:" in dockerfile
        assert ignored == {
            "devcontainers/python": {
                "version-update:semver-major",
                "version-update:semver-minor",
                "version-update:semver-patch",
            }
        }


class TestGitHooks:
    """Pin the Git hooks, which CI's lint job also runs, to the tools uv.lock pins."""

    def test_the_locked_tools_run_from_the_project_environment(self) -> None:
        """Ensure a hook runs the ruff, mypy, and commitizen that `make lint` runs.

        A hook repository pins its own release, which drifts from uv.lock, so
        CI's hook run and `make lint` could disagree about the same file.
        """
        config: dict[str, Any] = yaml.safe_load(
            (_ROOT / ".pre-commit-config.yaml").read_text(encoding="utf-8")
        )
        hooks = {hook["id"]: hook for repo in config["repos"] for hook in repo["hooks"]}
        remote = {repo["repo"] for repo in config["repos"] if repo["repo"] != "local"}
        tools = {"ruff-check": "ruff", "ruff-format": "ruff", "mypy": "mypy", "commitizen": "cz"}

        for hook, tool in tools.items():
            assert hooks[hook]["entry"].startswith(f"uv run --frozen {tool} "), hook
        assert remote == {"https://github.com/Lucas-C/pre-commit-hooks"}

    def test_every_hook_repository_is_pinned_to_a_commit(self) -> None:
        """Ensure a hook repository runs the commit it was reviewed at, as an Action does.

        Its owner can move a tag to other code, which CI and every machine with
        the hooks would then run. The tag stays beside the commit as a comment.
        """
        text = (_ROOT / ".pre-commit-config.yaml").read_text(encoding="utf-8")
        config: dict[str, Any] = yaml.safe_load(text)
        revs = [repo["rev"] for repo in config["repos"] if repo["repo"] != "local"]

        assert revs
        for rev in revs:
            assert re.fullmatch(r"[0-9a-f]{40}", rev), rev
            assert re.search(rf"^\s*rev: {rev} # frozen: v\d+(\.\d+)*$", text, re.MULTILINE), rev

    def test_make_all_runs_the_hooks_on_every_file_as_ci_does(self) -> None:
        """Ensure a notebook or a demo script that fails CI's lint job fails `make all` first.

        `make lint` reads the Python folders only, while CI's lint job runs every
        hook on every file.
        """
        makefile = (_ROOT / "Makefile").read_text(encoding="utf-8")
        [all_target] = re.findall(r"^all: (.+)$", makefile, re.MULTILINE)
        lint_job = _workflow(_CI)["jobs"]["static-analysis"]

        assert "hooks" in all_target.split()
        assert "\nhooks:\n\tuv run pre-commit run --all-files\n" in makefile
        assert any(
            step.get("run") == "uv run pre-commit run --all-files" for step in lint_job["steps"]
        )


class TestDocsWorkflow:
    """Pin how the documentation site builds and deploys."""

    def test_it_deploys_one_commit_at_a_time(self) -> None:
        """Ensure merges that land together deploy one after another.

        Deploys queue instead of cancelling one another, so none stops partway
        and the newest commit on `main` deploys last.
        """
        workflow: dict[str, Any] = yaml.safe_load(_DOCS.read_text(encoding="utf-8"))

        assert workflow["concurrency"] == {"group": "docs-deploy", "cancel-in-progress": False}

    def test_the_build_gets_a_read_only_token(self) -> None:
        """Ensure the packages the build installs and runs cannot push.

        The build runs every package the docs need, plugins included, so it
        keeps the workflow's read-only token and pushes nothing.
        """
        workflow = _workflow(_DOCS)
        build = workflow["jobs"]["build"]

        assert workflow["permissions"] == {"contents": "read"}
        assert "permissions" not in build
        assert "push" not in "\n".join(step.get("run", "") for step in build["steps"])

    def test_only_a_job_that_installs_nothing_can_deploy(self) -> None:
        """Ensure the Pages token reaches one step, after the build passes.

        The build uploads the site with GitHub Pages' own action, and the
        deploy job hands it to Pages with another. That job checks out nothing
        and runs no script. No job can write to the repository, so none can
        push to a branch.
        """
        workflow = _workflow(_DOCS)
        deploy = workflow["jobs"]["deploy"]
        [step] = deploy["steps"]
        uploads = [
            str(step["uses"]).split("@")[0]
            for step in workflow["jobs"]["build"]["steps"]
            if str(step.get("uses", "")).startswith("actions/upload")
        ]

        assert deploy["needs"] == "build"
        assert deploy["environment"]["name"] == "github-pages"
        assert deploy["permissions"] == {"pages": "write", "id-token": "write"}
        assert str(step["uses"]).startswith("actions/deploy-pages@")
        assert "run" not in step
        assert uploads == ["actions/upload-pages-artifact"]
        assert all(
            "contents" not in job.get("permissions", {}) for job in workflow["jobs"].values()
        )


class TestCIWorkflow:
    """Pin the safeguards that keep an unfinished or failed CI run from reading as green.

    They also keep the packages CI installs and runs from writing to the repository.
    """

    def test_every_job_that_installs_sets_up_through_the_shared_action(self) -> None:
        """Ensure the uv pin, the cache, and `uv sync --locked` live in one file, not ten.

        A job checks the code out first, since the shared setup is part of it.
        The `action` job installs through the Action under test instead.
        """
        jobs = _workflow(_CI)["jobs"]
        setting_up = {
            name
            for name, job in jobs.items()
            if any(step.get("uses") == "./.github/actions/setup" for step in job.get("steps", []))
        }

        assert setting_up == set(jobs) - {"action", "ci-passed"}
        for name in setting_up:
            steps = [step.get("uses", "") for step in jobs[name]["steps"]]
            assert steps.index("./.github/actions/setup") > 0, name
            assert steps[0].startswith("actions/checkout@"), name
        for step in _workflow_steps(_SETUP):
            assert "${{" not in step.get("run", ""), step["name"]

    def test_every_job_gets_a_read_only_token(self) -> None:
        """Ensure a dependency that CI installs and runs cannot push commits or tags.

        Without a `permissions` block every job would get the repository's
        default token, which can write. No job needs more than reading the code.
        """
        workflow = _workflow(_CI)

        assert workflow["permissions"] == {"contents": "read"}
        assert all("permissions" not in job for job in workflow["jobs"].values())

    def test_one_check_passes_only_when_every_job_passes(self) -> None:
        """Ensure `CI Passed` waits for every job and fails unless each one succeeded.

        A ruleset on `main` requires this one check instead of each matrix job by
        name. So it covers every job, runs even after one fails, and counts a
        cancelled or skipped job as a failure. A skipped required check would
        read as passing, which is why it never uses a condition that can skip it.
        """
        jobs = _workflow(_CI)["jobs"]
        gate = jobs["ci-passed"]

        assert gate["name"] == "CI Passed"
        assert gate["if"] == "always()"
        assert set(gate["needs"]) == set(jobs) - {"ci-passed"}
        assert gate["steps"][0]["env"] == {
            "NEEDS": "${{ toJSON(needs) }}",
            "EVENT": "${{ github.event_name }}",
        }

    @pytest.mark.skipif(
        sys.platform == "win32" or shutil.which("jq") is None,
        reason="The gate runs its bash and jq check on a Linux runner.",
    )
    @pytest.mark.parametrize(
        ("event", "docs", "other", "passes"),
        [
            ("pull_request", "success", "success", True),
            ("pull_request", "skipped", "success", False),
            ("push", "skipped", "success", True),
            ("push", "success", "success", True),
            ("push", "skipped", "skipped", False),
            ("push", "failure", "success", False),
            ("pull_request", "success", "cancelled", False),
        ],
    )
    def test_the_gate_lets_only_the_docs_job_skip_and_only_on_a_push(
        self, event: str, docs: str, other: str, passes: bool
    ) -> None:
        """Ensure the docs job, which a push builds in the docs workflow, is the one exception."""
        jobs = _workflow(_CI)["jobs"]
        [step] = jobs["ci-passed"]["steps"]
        needs = {name: {"result": docs if name == "docs" else other} for name in jobs}
        del needs["ci-passed"]

        ran = subprocess.run(
            ["bash", "-c", step["run"]],
            env={**os.environ, "NEEDS": json.dumps(needs), "EVENT": event},
            capture_output=True,
            text=True,
            check=False,
        )

        assert (ran.returncode == 0) is passes, ran.stdout + ran.stderr

    def test_the_docs_job_builds_the_site_for_a_pull_request_only(self) -> None:
        """Ensure a push builds the site once, in the docs workflow that deploys it."""
        jobs = _workflow(_CI)["jobs"]
        triggers = _workflow(_DOCS)[True]

        assert jobs["docs"]["if"] == "github.event_name == 'pull_request'"
        assert triggers["push"] == {"branches": ["main"]}
        assert [
            step["run"] for step in _workflow_steps(_DOCS) if "mkdocs" in step.get("run", "")
        ] == ["uv run mkdocs build --strict"]

    @pytest.mark.parametrize("workflow", [_CI, _DOCS, _RERUN], ids=lambda path: path.name)
    def test_every_job_has_a_time_limit(self, workflow: Path) -> None:
        """Ensure a hung job fails within minutes, not after GitHub's six-hour default.

        The slowest job takes about two minutes. The release workflow keeps the
        default, since its publishing job waits for a person to approve it.
        """
        for name, job in _workflow(workflow)["jobs"].items():
            assert 1 <= job.get("timeout-minutes", 0) <= 15, (workflow.name, name)

    def test_a_stalled_chromium_install_is_tried_again(self) -> None:
        """Ensure a stalled package mirror cannot use up the Accessibility job.

        `playwright install --with-deps` runs `apt-get update`, which has hung on
        the Ubuntu archive until the job's limit. Each try is bounded, and a
        second one follows, so both fit in the job's 15 minutes.
        """
        job = _workflow(_CI)["jobs"]["test-accessibility"]
        [step] = [step for step in job["steps"] if step.get("name") == "Install Chromium"]

        assert "for attempt in 1 2; do" in step["run"]
        assert "timeout --kill-after=10 240 uv run" in step["run"]
        assert "playwright install --with-deps chromium && exit 0" in step["run"]
        assert step["run"].rstrip().endswith("exit 1")

    def test_chromium_is_installed_only_when_its_cache_misses(self) -> None:
        """Ensure a cached Chromium keeps the Accessibility job off the network.

        The cache key carries Playwright's version, so a new Playwright gets a
        new browser, as `playwright install` would.
        """
        steps = {
            step["name"]: step for step in _workflow(_CI)["jobs"]["test-accessibility"]["steps"]
        }
        restore = steps["Restore Chromium"]

        assert restore["uses"].startswith("actions/cache@")
        assert restore["with"]["path"] == "~/.cache/ms-playwright"
        assert "${{ steps.playwright.outputs.version }}" in restore["with"]["key"]
        assert 'version("playwright")' in steps["Read Playwright's Version"]["run"]
        assert steps["Install Chromium"]["if"] == "steps.chromium.outputs.cache-hit != 'true'"

    def test_a_pull_request_builds_the_package_and_runs_it_installed_alone(self) -> None:
        """Ensure a packaging mistake fails a pull request, not a release.

        The wheel is built from the sdist and installed by itself, with its
        dependencies at their locked versions, so the checkout cannot stand in
        for a file the package leaves out. Then every module imports, and the
        quick start runs as a user's install would run it.
        """
        job = _workflow(_CI)["jobs"]["test-package"]
        script = "\n".join(step.get("run", "") for step in job["steps"])

        assert job["needs"] == "static-analysis"
        assert "uv build" in script
        assert "uv export --locked --no-dev --no-emit-project" in script
        assert 'uv pip install --python "$RUNNER_TEMP/wheel"' in script
        assert "dist/veridelta-*.whl" in script
        assert "pkgutil.walk_packages(veridelta.__path__" in script
        assert '"$WHEEL_ENV/bin/veridelta" run -c veridelta.yaml' in script

    def test_it_gates_the_coverage_of_the_modules_make_test_gates(self) -> None:
        """Ensure CI and `make test` hold the same modules to full branch coverage.

        Every listed file must exist: `--include` matches nothing for a module
        that was renamed or split, and the gate would pass without it.
        """
        makefile = (_ROOT / "Makefile").read_text(encoding="utf-8")
        [modules] = re.findall(r"^CORE_MODULES := (\S+)$", makefile, re.MULTILINE)
        [gate] = [
            step
            for step in _workflow(_CI)["jobs"]["test-core"]["steps"]
            if step["name"] == "Gate core-module branch coverage"
        ]

        assert "--include='$(CORE_MODULES)' --fail-under=100" in makefile
        assert gate["run"] == f"uv run coverage report --include='{modules}' --fail-under=100"
        assert [path for path in modules.split(",") if not (_ROOT / path).is_file()] == []

    def test_the_core_suite_runs_every_python_on_linux_and_the_ends_elsewhere(self) -> None:
        """Ensure each supported Python runs somewhere, and each OS runs the oldest and newest."""
        matrix = _workflow(_CI)["jobs"]["test-core"]["strategy"]["matrix"]
        with (_ROOT / "pyproject.toml").open("rb") as file:
            project = tomllib.load(file)["project"]
        supported = [
            classifier.rsplit(" :: ", 1)[1]
            for classifier in project["classifiers"]
            if re.fullmatch(r"Programming Language :: Python :: 3\.\d+", classifier)
        ]
        excluded = [(cell["os"], cell["python-version"]) for cell in matrix["exclude"]]
        runs = {
            (os_name, python)
            for os_name in matrix["os"]
            for python in matrix["python-version"]
            if (os_name, python) not in excluded
        }

        assert matrix["python-version"] == supported
        assert {python for os_name, python in runs if os_name == "ubuntu-latest"} == set(supported)
        for os_name in matrix["os"]:
            assert {supported[0], supported[-1]} <= {p for o, p in runs if o == os_name}, os_name
        assert len(runs) == 8

    def test_one_core_job_measures_gates_and_uploads_coverage(self) -> None:
        """Ensure coverage is traced once, on Linux, and every other job skips the tracing."""
        job = _workflow(_CI)["jobs"]["test-core"]
        [measured] = [cell for cell in job["strategy"]["matrix"]["include"] if cell.get("coverage")]
        steps = {step["name"]: step for step in job["steps"]}

        assert measured == {"os": "ubuntu-latest", "python-version": "3.12", "coverage": True}
        for name in (
            "Execute Core Tests (Unit & Integration)",
            "Gate core-module branch coverage",
            "Upload Coverage to Codecov",
        ):
            assert steps[name]["if"] == "matrix.coverage", name
        assert steps["Execute Core Tests Without Coverage"]["if"] == "${{ !matrix.coverage }}"
        assert steps["Execute Core Tests Without Coverage"]["run"].endswith(" --no-cov")

    def test_the_floor_job_runs_the_oldest_polars_the_package_allows(self) -> None:
        """Ensure the suite runs on the Polars floor as well as on the lock, so the floor only moves on purpose.

        The lock pins the newest Polars, which is what every other job runs. A
        user may still hold the oldest Polars `pyproject.toml` allows, so one
        job installs that version over the synced environment and runs the
        suite without syncing it back.
        """
        job = _workflow(_CI)["jobs"]["test-floor"]
        with (_ROOT / "pyproject.toml").open("rb") as file:
            dependencies = tomllib.load(file)["project"]["dependencies"]
        [polars] = [dependency for dependency in dependencies if dependency.startswith("polars")]
        floor = re.fullmatch(r"polars>=([\d.]+),<\d+", polars)
        steps = {step["name"]: step for step in job["steps"]}

        assert floor is not None, polars
        assert steps["Install the Polars Floor"]["run"] == f'uv pip install "polars=={floor[1]}"'
        assert steps["Execute Core Tests on the Floors"]["run"].startswith("uv run --no-sync ")

    def test_the_floor_job_runs_the_oldest_duckdb_the_package_allows(self) -> None:
        """Ensure the suite runs on the DuckDB floor too, so a 1.x user stays covered.

        DuckDB 1.x and 2.0 answer a statement with no result differently, and
        the lock pins the newest, so the floor job installs the oldest DuckDB
        the `duckdb` extra allows before the suite runs. The development group
        names the same floor, so the two cannot drift apart.
        """
        job = _workflow(_CI)["jobs"]["test-floor"]
        with (_ROOT / "pyproject.toml").open("rb") as file:
            pyproject = tomllib.load(file)
        [extra_duckdb] = [
            dependency
            for dependency in pyproject["project"]["optional-dependencies"]["duckdb"]
            if dependency.startswith("duckdb")
        ]
        [development_duckdb] = [
            dependency
            for dependency in pyproject["dependency-groups"]["dev"]
            if dependency.startswith("duckdb")
        ]
        floor = re.fullmatch(r"duckdb>=([\d.]+)(?:,<[\d.]+)?", extra_duckdb)
        steps = {step["name"]: step for step in job["steps"]}
        step_names = [step["name"] for step in job["steps"]]

        assert floor is not None, extra_duckdb
        assert development_duckdb == extra_duckdb
        assert steps["Install the DuckDB Floor"]["run"] == f'uv pip install "duckdb=={floor[1]}"'
        assert step_names.index("Install the DuckDB Floor") < step_names.index(
            "Execute Core Tests on the Floors"
        )

    def test_the_floor_job_runs_the_oldest_fastexcel_the_package_allows(self) -> None:
        """Ensure the suite runs on the fastexcel floor too, so an Excel read holds on it.

        The Excel loader passes fastexcel options that an older release
        lacks, and the lock pins the newest. So the floor job installs the
        oldest fastexcel the `excel` extra allows before the suite runs.
        """
        job = _workflow(_CI)["jobs"]["test-floor"]
        with (_ROOT / "pyproject.toml").open("rb") as file:
            [fastexcel] = tomllib.load(file)["project"]["optional-dependencies"]["excel"]
        floor = re.fullmatch(r"fastexcel>=([\d.]+)", fastexcel)
        steps = {step["name"]: step for step in job["steps"]}
        step_names = [step["name"] for step in job["steps"]]

        assert floor is not None, fastexcel
        assert (
            steps["Install the fastexcel Floor"]["run"] == f'uv pip install "fastexcel=={floor[1]}"'
        )
        assert step_names.index("Install the fastexcel Floor") < step_names.index(
            "Execute Core Tests on the Floors"
        )

    def test_the_duckdb_extra_stays_below_2_until_motherduck_supports_it(self) -> None:
        """Ensure a fresh install can reach MotherDuck, whose extension refuses DuckDB 2.0.

        On 2026-10-28 the extension said: "Your DuckDB version (v2.0.0) is not
        yet supported by MotherDuck. The latest supported version is v1.5.6."
        Lift the cap, and this test, once MotherDuck supports 2.0 and the Live
        Warehouses workflow passes on it.
        """
        with (_ROOT / "pyproject.toml").open("rb") as file:
            pyproject = tomllib.load(file)
        extra = pyproject["project"]["optional-dependencies"]["duckdb"]

        assert "duckdb>=1.5.0,<2" in extra

    def test_end_to_end_tests_run_on_every_operating_system(self) -> None:
        """Ensure the CLI runs as a real command on each OS the core suite runs on."""
        jobs = _workflow(_CI)["jobs"]

        assert set(jobs["test-e2e"]["strategy"]["matrix"]["os"]) == set(
            jobs["test-core"]["strategy"]["matrix"]["os"]
        )


def _live_triggers() -> dict[str, Any]:
    """Return the live warehouse workflow's triggers, under the key PyYAML reads `on` as."""
    workflow = _workflow(_LIVE)
    triggers: dict[str, Any] = workflow[True] if True in workflow else workflow["on"]
    return triggers


class TestLiveWorkflow:
    """Pin the workflow that runs the parity suite inside live warehouses.

    Its jobs read credentials for services that bill, so it starts only by
    hand, waits for a maintainer, and runs only for a service with an account.
    """

    def test_it_starts_only_by_hand(self) -> None:
        """Ensure no push, pull request, or schedule spends a warehouse's credits."""
        assert set(_live_triggers()) == {"workflow_dispatch"}

    def test_it_has_a_job_for_each_live_warehouse(self) -> None:
        """Ensure each warehouse the harness supports has a job, and the input picks among them."""
        backend = _live_triggers()["workflow_dispatch"]["inputs"]["backend"]

        assert set(_workflow(_LIVE)["jobs"]) == set(warehouse_harness.SERVICES)
        assert backend["type"] == "choice"
        assert set(backend["options"]) == {"all", *warehouse_harness.SERVICES}

    def test_each_job_waits_for_approval_and_skips_a_service_with_no_account(self) -> None:
        """Ensure a job reads its secrets only once approved, and only when its variable is true.

        A job condition runs before the job enters its environment, so it reads
        a repository variable, and a skipped job never asks for approval.
        """
        for name, job in _workflow(_LIVE)["jobs"].items():
            assert job["environment"] == "live", name
            assert job["if"] == (
                f"vars.LIVE_{name.upper()} == 'true' && "
                f"(inputs.backend == 'all' || inputs.backend == '{name}')"
            )

    def test_each_job_runs_the_suite_in_its_own_warehouse(self) -> None:
        """Ensure no job runs another warehouse's suite under its own name."""
        for name, job in _workflow(_LIVE)["jobs"].items():
            [step] = [step for step in job["steps"] if step.get("run") == "make live"]
            assert step["env"]["VERIDELTA_PARITY_BACKEND"] == name

    def test_every_job_gets_a_read_only_token_and_a_time_limit(self) -> None:
        """Ensure the drivers it runs cannot write to the repository, and a hung run stops."""
        workflow = _workflow(_LIVE)

        assert workflow["permissions"] == {"contents": "read"}
        for name, job in workflow["jobs"].items():
            assert "permissions" not in job, name
            assert job["timeout-minutes"] == 45, name

    def test_it_runs_one_at_a_time(self) -> None:
        """Ensure two runs never load tables into one account together."""
        assert _workflow(_LIVE)["concurrency"] == {
            "group": "live-warehouses",
            "cancel-in-progress": False,
        }


def _rerun_script() -> str:
    """Return the shell script of the re-run workflow's one step."""
    [step] = _workflow(_RERUN)["jobs"]["rerun"]["steps"]
    script: str = step["run"]
    return script


class TestRerunDroppedJobs:
    """Pin the workflow that re-runs CI when GitHub never started some of its jobs.

    GitHub sometimes never assigns a runner to a queued job and cancels it after
    15 minutes. No test ran, so a re-run is safe. Any other failure stays red,
    so a test that fails is never retried until it passes.
    """

    def test_it_runs_after_each_ci_run(self) -> None:
        """Ensure it follows the CI workflow by its name, which a rename would break."""
        workflow = _workflow(_RERUN)
        triggers = workflow[True] if True in workflow else workflow["on"]

        assert triggers == {
            "workflow_run": {"workflows": [_workflow(_CI)["name"]], "types": ["completed"]}
        }

    def test_it_acts_only_on_a_failed_run_and_at_most_three_times(self) -> None:
        """Ensure a cancelled run is left alone and a run that keeps failing stops."""
        assert _workflow(_RERUN)["jobs"]["rerun"]["if"] == (
            "github.event.workflow_run.conclusion == 'failure' "
            "&& github.event.workflow_run.run_attempt < 4"
        )

    def test_it_gets_only_the_permissions_it_needs(self) -> None:
        """Ensure it can re-run jobs and read why they failed, and nothing else."""
        workflow = _workflow(_RERUN)

        assert workflow["permissions"] == {}
        assert workflow["jobs"]["rerun"]["permissions"] == {"actions": "write", "checks": "read"}

    def test_it_reruns_only_when_every_failed_job_never_started(self) -> None:
        """Ensure one job that failed after it started keeps the whole run red.

        `CI Passed` fails whenever another job fails, so it counts only when
        GitHub never started it either.
        """
        script = _rerun_script()
        gate = _workflow(_CI)["jobs"]["ci-passed"]["name"]

        assert (
            f'select(.conclusion == "cancelled" or (.conclusion == "failure" and .name != "{gate}"))'
        ) in script
        assert '*"was not acquired by Runner"*) ;;' in script
        assert script.index("was not acquired") < script.index("rerun-failed-jobs")

    def test_it_never_reruns_a_run_a_newer_commit_replaced(self) -> None:
        """Ensure an old run is not re-run, which would cancel the newer run on its branch."""
        script = _rerun_script()

        assert '[ "$newest" != "$RUN_ID" ]' in script
        assert script.index('"$newest" != "$RUN_ID"') < script.index("rerun-failed-jobs")


def _uses_the_uv_cache(step: dict[str, Any]) -> bool:
    """Return whether a step sets up uv with its cache, which restores and saves it.

    `setup-uv` turns its cache on by default on a GitHub-hosted runner, and the
    shared setup does unless a job passes `enable-cache: "false"`.
    """
    uses = str(step.get("uses", ""))
    settings = step.get("with", {})
    if uses.startswith("astral-sh/setup-uv@"):
        return settings.get("enable-cache") is not False
    if uses == "./.github/actions/setup":
        return settings.get("enable-cache", "true") != "false"
    return False


class TestUvCache:
    """Pin where CI sets up uv with its cache, which any step of a job can write to.

    A job that may run code nobody reviewed writes none, and a job that holds a
    secret restores none, so no planted entry runs where a secret can be read.
    """

    def test_the_shared_setup_caches_unless_a_job_turns_it_off(self) -> None:
        """Ensure the shared setup passes the job's choice through to `setup-uv`."""
        setup = _workflow(_SETUP)
        [step] = [s for s in _workflow_steps(_SETUP) if "setup-uv@" in s.get("uses", "")]

        assert setup["inputs"]["enable-cache"]["default"] == "true"
        assert step["with"]["enable-cache"] == "${{ inputs.enable-cache }}"
        assert _uses_the_uv_cache({"uses": "./.github/actions/setup"})

    @pytest.mark.parametrize("workflow", [_LIVE, _EVALS], ids=lambda path: path.name)
    def test_a_job_that_holds_a_secret_restores_no_cache(self, workflow: Path) -> None:
        """Ensure each job that reads a warehouse credential or a model key sets up uv uncached."""
        for name, job in _workflow(workflow)["jobs"].items():
            assert "secrets." in yaml.safe_dump(job), name
            setting_up = [
                step
                for step in job["steps"]
                if "setup-uv@" in step.get("uses", "")
                or step.get("uses") == "./.github/actions/setup"
            ]
            assert setting_up, name
            assert not any(_uses_the_uv_cache(step) for step in setting_up), name


def _steps_by_name(path: Path, job: str) -> dict[str, dict[str, Any]]:
    """Return one job's steps, keyed by name."""
    return {step["name"]: step for step in _workflow(path)["jobs"][job]["steps"]}


class TestDependencyAudit:
    """Pin the checks that keep `uv.lock` free of known vulnerabilities and of downgrades.

    CI audits the lockfile on every run and refuses a pull request's lockfile that
    moves a package to an older version. The Security Updates workflow audits main
    every day and proposes a fixed lockfile through a pull request. The job that
    runs `uv lock` can run a package's build code, so it holds no secret, and the
    job that holds the token runs nothing from the lockfile.
    """

    def test_ci_and_the_daily_workflow_run_one_pinned_audit(self) -> None:
        """Ensure both audits run the same pip-audit release over every extra and group."""
        audits = [
            command
            for workflow in (_CI, _SECURITY)
            for step in _workflow_steps(workflow)
            for command in re.findall(r"uvx pip-audit\S*", step.get("run", ""))
        ]
        exports = [
            command
            for workflow in (_CI, _SECURITY)
            for step in _workflow_steps(workflow)
            if "pip-audit" in step.get("run", "")
            for command in re.findall(r"uv export [^\n]*", step["run"])
        ]

        assert len(audits) == 3
        assert set(audits) == {"uvx pip-audit@2.10.1"}
        assert len(exports) == 3
        for command in exports:
            assert command.startswith(
                "uv export --frozen --all-extras --all-groups --no-hashes --no-emit-project "
            )

    def test_ci_refuses_a_pull_requests_lockfile_that_moves_backward(self) -> None:
        """Ensure a pull request's lockfile is compared with its base branch's."""
        steps = _steps_by_name(_CI, "static-analysis")
        checkout = steps["Check Out the Base Branch's Lockfile"]
        check = steps["Refuse a Lockfile That Moves a Package to an Older Version"]

        assert checkout["if"] == check["if"] == "github.event_name == 'pull_request'"
        assert checkout["with"]["ref"] == "${{ github.base_ref }}"
        assert checkout["with"]["path"] == "base"
        assert check["run"] == "python3 .github/scripts/lock_diff.py base/uv.lock uv.lock"

    def test_the_daily_workflow_runs_every_day_and_by_hand(self) -> None:
        """Ensure the audit runs on a schedule, and a maintainer can start it."""
        workflow = _workflow(_SECURITY)
        triggers = workflow[True] if True in workflow else workflow["on"]

        assert set(triggers) == {"schedule", "workflow_dispatch"}
        assert [entry["cron"].split()[2:] for entry in triggers["schedule"]] == [["*", "*", "*"]]

    def test_the_job_that_runs_uv_holds_no_secret_and_a_read_only_token(self) -> None:
        """Ensure no package `uv lock` builds can read a token that writes."""
        workflow = _workflow(_SECURITY)
        upgrade = workflow["jobs"]["upgrade"]

        assert workflow["permissions"] == {}
        assert upgrade["permissions"] == {"contents": "read"}
        assert "secrets." not in yaml.safe_dump(upgrade)

    def test_the_job_that_holds_the_token_runs_nothing_from_the_lockfile(self) -> None:
        """Ensure the job with the write token checks nothing out and installs nothing."""
        job = _workflow(_SECURITY)["jobs"]["open"]
        uses = [step["uses"] for step in job["steps"] if "uses" in step]
        scripts = "\n".join(step.get("run", "") for step in job["steps"])

        assert job["permissions"] == {}
        assert uses == ["actions/download-artifact@9000827ccba6bdab643e8b6fd33ac0654aef8333"]
        for command in ("uv ", "uvx ", "python", "pip ", "git clone", "git checkout"):
            assert command not in scripts, command
        assert job["steps"][-1]["env"]["GH_TOKEN"] == "${{ secrets.SECURITY_UPDATES_TOKEN }}"

    def test_it_upgrades_with_no_version_pinned_and_checks_the_result(self) -> None:
        """Ensure each package moves as far as every Python allows, and never backward."""
        steps = _steps_by_name(_SECURITY, "upgrade")
        script = steps["Upgrade Each Package and Check the Lockfile"]["run"]

        assert 'upgrades+=(--upgrade-package "$package")' in script
        assert 'uv lock "${upgrades[@]}"' in script
        assert "==" not in script
        assert (
            script.index('uv lock "${upgrades[@]}"')
            < script.index("lock_diff.py")
            < script.index("cp uv.lock fix/uv.lock")
        )

    def test_the_job_that_runs_uv_lock_touches_no_cache(self) -> None:
        """Ensure a package `uv lock` builds cannot plant a cache entry a later job restores.

        Any step can write to its branch's cache, whatever the token's permissions.
        """
        steps = _workflow(_SECURITY)["jobs"]["upgrade"]["steps"]

        assert any(step.get("uses") == "./.github/actions/setup" for step in steps)
        assert not any(_uses_the_uv_cache(step) for step in steps)

    def test_it_opens_a_pull_request_only_for_main_and_never_merges(self) -> None:
        """Ensure a run on another branch proposes nothing, and a person merges."""
        job = _workflow(_SECURITY)["jobs"]["open"]
        script = job["steps"][-1]["run"]

        assert "github.ref == 'refs/heads/main'" in job["if"]
        assert "gh pr create --base main" in script
        assert "merge" not in script


def _evals_triggers() -> dict[str, Any]:
    """Return the agent eval workflow's triggers, under the key PyYAML reads `on` as."""
    workflow = _workflow(_EVALS)
    triggers: dict[str, Any] = workflow[True] if True in workflow else workflow["on"]
    return triggers


def _evals_job() -> dict[str, Any]:
    """Return the agent eval workflow's one job."""
    [job] = _workflow(_EVALS)["jobs"].values()
    found: dict[str, Any] = job
    return found


_MODEL_ID = re.compile(
    "claude"
    + "-"
    + "(?:"
    + "|".join(("opus", "sonnet", "haiku", "fable", "mythos"))
    + ")"
    + r"-\d",
    re.IGNORECASE,
)
"""The shape of a Claude model id, assembled so this file holds none itself."""


class TestEvalsWorkflow:
    """Pin the workflow that runs the agent eval against a model.

    It spends the key the `evals` environment holds, so it starts only by hand,
    names its model at dispatch, waits for a maintainer, and gives the model's
    tool calls a read-only token. The controls, which CI runs, need none of it.
    """

    def test_it_starts_only_by_hand_with_a_model_nobody_chose_in_advance(self) -> None:
        """Ensure no push or schedule spends the key, and no default model is ever run."""
        triggers = _evals_triggers()
        model = triggers["workflow_dispatch"]["inputs"]["model"]

        assert set(triggers) == {"workflow_dispatch"}
        assert model["required"] is True
        assert "default" not in model

    def test_its_one_job_waits_for_approval_with_a_read_only_token_and_a_time_limit(self) -> None:
        """Ensure the key is read only once approved, the token cannot write, and a hung run stops."""
        workflow = _workflow(_EVALS)
        job = _evals_job()

        assert job["environment"] == "evals"
        assert workflow["permissions"] == {"contents": "read"}
        assert "permissions" not in job
        assert job["timeout-minutes"] == 90
        assert workflow["concurrency"] == {"group": "agent-evals", "cancel-in-progress": False}

    def test_it_installs_the_evals_group_through_the_shared_setup(self) -> None:
        """Ensure the SDK comes from the lockfile's `evals` group, and from nowhere else."""
        steps = _evals_job()["steps"]
        with (_ROOT / "pyproject.toml").open("rb") as file:
            groups = tomllib.load(file)["dependency-groups"]

        assert str(steps[0]["uses"]).startswith("actions/checkout@")
        assert steps[1]["uses"] == "./.github/actions/setup"
        assert steps[1]["with"] == {"group": "evals", "enable-cache": "false"}
        assert any(line.startswith("claude-agent-sdk>=") for line in groups["evals"])

    def test_every_input_reaches_the_eval_through_env_and_the_command_parses(self) -> None:
        """Ensure no input is pasted into the script, and the script runs the live agent."""
        inputs = _evals_triggers()["workflow_dispatch"]["inputs"]
        [step] = [s for s in _evals_job()["steps"] if "python -m evals.agent" in s.get("run", "")]
        env: dict[str, str] = step["env"]
        script: str = step["run"].replace("\\\n", " ")
        command = script[script.index("python -m evals.agent") + len("python -m evals.agent") :]
        filled = command
        for variable, value in {
            "EVAL_MODEL": "model-x",
            "EVAL_RUNS": "3",
            "EVAL_BUDGET_USD": "10",
            "EVAL_TASKS": "all",
        }.items():
            filled = filled.replace(f'"${variable}"', value)

        from evals.agent.__main__ import build_parser as build_eval_parser

        parsed = build_eval_parser().parse_args(shlex.split(filled))

        assert {f"${{{{ inputs.{name} }}}}" for name in inputs} <= set(env.values())
        assert env["ANTHROPIC_API_KEY"] == "${{ secrets.ANTHROPIC_API_KEY }}"
        assert env["CLAUDE_CODE_OAUTH_TOKEN"] == "${{ secrets.CLAUDE_CODE_OAUTH_TOKEN }}"
        assert "${{" not in script
        assert (parsed.agent, parsed.model, parsed.runs) == ("live", "model-x", 3)
        assert (parsed.budget_usd, parsed.tasks, parsed.out) == (10.0, "all", Path(".evals/live"))

    def test_only_the_maintainer_can_start_or_rerun_it(self) -> None:
        """Ensure a run someone else starts, or re-runs, never reaches the environment.

        The secret may be the maintainer's own subscription token, and a
        contributor with write access could otherwise dispatch the workflow.
        """
        assert _evals_job()["if"] == (
            "github.actor == 'NickHarder' && github.triggering_actor == 'NickHarder'"
        )

    @staticmethod
    def _credentials(key: str, token: str) -> subprocess.CompletedProcess[str]:
        """Run the step's lines before the eval, then print which credentials are left set."""
        [step] = [s for s in _evals_job()["steps"] if "python -m evals.agent" in s.get("run", "")]
        script: str = step["run"]
        guard = script[: script.index("uv run python -m evals.agent")]
        probe = guard + 'echo "${ANTHROPIC_API_KEY-unset}" "${CLAUDE_CODE_OAUTH_TOKEN-unset}"\n'
        return subprocess.run(
            ["bash", "--noprofile", "--norc", "-e", "-c", probe],
            env={
                "PATH": os.environ["PATH"],
                "ANTHROPIC_API_KEY": key,
                "CLAUDE_CODE_OAUTH_TOKEN": token,
            },
            capture_output=True,
            text=True,
            check=False,
        )

    @pytest.mark.skipif(
        sys.platform == "win32",
        reason="The eval runs its step with bash on a Linux runner.",
    )
    @pytest.mark.parametrize(
        ("key", "token", "left"),
        [
            ("key", "", ["key", "unset"]),
            ("", "token", ["unset", "token"]),
            ("key", "token", ["key", "token"]),
        ],
    )
    def test_it_runs_on_either_secret(self, key: str, token: str, left: list[str]) -> None:
        """Ensure a secret the environment lacks, which arrives empty, is unset and shadows nothing."""
        ran = self._credentials(key, token)

        assert ran.returncode == 0, ran.stdout + ran.stderr
        assert ran.stdout.split() == left

    @pytest.mark.skipif(
        sys.platform == "win32",
        reason="The eval runs its step with bash on a Linux runner.",
    )
    def test_it_stops_before_the_eval_when_neither_secret_is_set(self) -> None:
        """Ensure a run without a credential fails with a reason, not inside the SDK."""
        ran = self._credentials("", "")

        assert ran.returncode == 1
        assert ran.stdout.startswith("::error::The evals environment holds neither")

    def test_the_report_reaches_the_summary_and_an_artifact_even_when_the_run_fails(self) -> None:
        """Ensure a failed run still shows its report, which is what the maintainer reads."""
        later = [step for step in _evals_job()["steps"][3:]]

        assert all(step.get("if") == "always()" for step in later)
        assert any("GITHUB_STEP_SUMMARY" in step.get("run", "") for step in later)
        assert any(
            str(step.get("uses", "")).startswith("actions/upload-artifact@") for step in later
        )

    def test_no_model_id_is_committed(self) -> None:
        """Ensure the model a live run uses is chosen at dispatch, never written into the repository.

        A committed id would silently decide what every run measures, and go
        stale. The changelog is history and is left as written.
        """
        tracked = subprocess.run(
            ["git", "ls-files"], cwd=_ROOT, capture_output=True, text=True, check=True
        ).stdout.split()
        found: list[str] = []
        for name in tracked:
            path = _ROOT / name
            if name == "CHANGELOG.md" or not path.is_file():
                continue
            try:
                text = path.read_text(encoding="utf-8")
            except UnicodeDecodeError:
                continue
            if _MODEL_ID.search(text):
                found.append(name)

        assert found == []
