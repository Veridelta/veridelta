# Copyright 2026 The Veridelta Contributors
# SPDX-License-Identifier: Apache-2.0

"""The run record: what a run read and where it ran, so a verdict can be traced.

`collect_provenance` hashes the configuration and baseline files with
SHA-256, asks git for the checked-out commit and whether a tracked file
changed, and builds the CI run's URL from the variables GitHub Actions sets.
Git and GitHub keep who declared a rule and who approved a run; the hashes and
the commit tie a verdict to them.

It also names what was compared and what computed the verdict: each side by
its type and its name without anything secret, the primary keys, the engine
and its SQL dialect, and the Python, Polars, and platform that ran. `finished`
stamps the time the comparison ended. The names do not fingerprint the data.

Nothing here fails a run. A missing git, a folder outside a repository, or an
unset variable leaves its field empty. A variable outside its expected shape
is treated as unset, so the record never links anywhere but GitHub's run page.
"""

import os
import platform
import re
import subprocess
from collections.abc import Mapping
from dataclasses import replace
from datetime import datetime
from hashlib import sha256
from pathlib import Path
from typing import Final, Literal
from urllib.parse import urlsplit

import polars as pl

from veridelta import __version__
from veridelta._warehouses import check_backend_pairing
from veridelta.exceptions import VerideltaError
from veridelta.models import (
    ComparedSide,
    DiffConfig,
    DiffResult,
    HashedFile,
    RunProvenance,
    SourceRef,
)
from veridelta.telemetry import side_name

_GIT_TIMEOUT_SECONDS: Final = 5.0
"""How long one git command may take before its field is left empty."""

_GIT_OPTIONS: Final = ("-c", "safe.bareRepository=explicit", "-c", "core.fsmonitor=false")
"""Settings for every git call: refuse a bare repository git finds on its own, run no monitor.

A folder holding `HEAD`, `objects/`, and `refs/` is a bare repository to git,
and those are ordinary files a commit can carry, so without the first setting
they could name any commit. The second stops `git status` from starting the
command `core.fsmonitor` names.
"""

_COMMIT_SHA: Final = re.compile(r"[0-9a-f]{40}|[0-9a-f]{64}")
"""A full SHA-1 or SHA-256 commit id, the forms git and `GITHUB_SHA` print."""

_REPOSITORY: Final = re.compile(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+")
"""`GITHUB_REPOSITORY`: an owner and a name, which GitHub limits to these characters."""

_DIGITS: Final = re.compile(r"[0-9]+")
"""`GITHUB_RUN_ID` and `GITHUB_RUN_ATTEMPT`."""

_SERVER_HOST: Final = re.compile(r"[A-Za-z0-9.-]+(:[0-9]+)?")
"""A GitHub server's host and optional port: a name, never an IPv6 literal or user info."""


def collect_provenance(
    config_path: str | None,
    baseline_path: str | None,
    *,
    started_at: datetime,
    environ: Mapping[str, str] | None = None,
    diff: DiffConfig | None = None,
    source: SourceRef | None = None,
    target: SourceRef | None = None,
) -> RunProvenance:
    """Record what a run read, what it compares, and where it runs.

    Args:
        config_path (str | None): The configuration file as given, or None for
            a run of two files.
        baseline_path (str | None): The `--baseline` file as given, or None.
        started_at (datetime): When the run started, with its time zone.
        environ (Mapping[str, str] | None): The environment to read GitHub
            Actions' variables from. None reads the process's own.
        diff (DiffConfig | None): The comparison settings, for the primary
            keys. None leaves them empty.
        source (SourceRef | None): The source side, for its type and name.
        target (SourceRef | None): The target side. The engine and its dialect
            are recorded when both sides are given.

    Returns:
        RunProvenance: The hashes, the commit, the CI run, the sides, the
            keys, the engine, and the versions, each empty when its source is
            missing. `finished_at` stays empty until `finished` stamps it.
    """
    environment = os.environ if environ is None else environ
    commit_sha, working_tree_clean = _git_state(environment)
    engine, dialect = _engine(source, target)
    return RunProvenance(
        veridelta_version=__version__,
        started_at=started_at,
        source=_compared(source),
        target=_compared(target),
        primary_keys=None if diff is None else tuple(diff.primary_keys),
        engine=engine,
        dialect=dialect,
        python_version=platform.python_version(),
        polars_version=pl.__version__,
        platform=platform.platform(),
        config_file=_hashed_file(config_path),
        baseline_file=_hashed_file(baseline_path),
        commit_sha=commit_sha,
        working_tree_clean=working_tree_clean,
        ci_run_url=_ci_run_url(environment),
    )


def finished(result: DiffResult, at: datetime) -> DiffResult:
    """Stamp the time a comparison ended on its run record.

    Args:
        result (DiffResult): The completed comparison.
        at (datetime): When it ended, with its time zone.

    Returns:
        DiffResult: The result with `finished_at` set on its run record, or the
            result itself when it carries no record.
    """
    record = result.summary.provenance
    if record is None:
        return result
    stamped = record.model_copy(update={"finished_at": at})
    return replace(result, summary=result.summary.model_copy(update={"provenance": stamped}))


def _compared(side: SourceRef | None) -> ComparedSide | None:
    """Name one side by its type and its path or table, without anything secret."""
    return None if side is None else ComparedSide(type=side.type, name=side_name(side))


def _engine(
    source: SourceRef | None, target: SourceRef | None
) -> tuple[Literal["local", "pushdown"] | None, str | None]:
    """Return the engine a pair runs on, and the SQL dialect of a pushdown pair.

    A missing side leaves both empty, and so does a pair no engine can
    compare: the run refuses that pair next, with its own error.
    """
    if source is None or target is None:
        return None, None
    try:
        pair = check_backend_pairing(source, target)
    except VerideltaError:
        return None, None
    return ("local", None) if pair is None else ("pushdown", pair.warehouse.dialect.value)


def _hashed_file(path: str | None) -> HashedFile | None:
    """Hash a file's bytes, keeping the path as given, or return None without one to read.

    The run has already read the file, so a failure here means it changed since,
    and the record leaves the field empty rather than failing the run.
    """
    if path is None:
        return None
    try:
        file_bytes = Path(path).read_bytes()
    except OSError:
        return None
    return HashedFile(path=path, sha256=sha256(file_bytes).hexdigest())


def _git_state(environment: Mapping[str, str]) -> tuple[str | None, bool | None]:
    """Return the checked-out commit and whether tracked files match it.

    Git answers first, since it sees the files this run read. Without git, or
    outside a repository, `GITHUB_SHA` names the commit and cleanliness stays
    unknown. Untracked files are ignored, so a run's own outputs leave it clean,
    and status writes nothing back to the index.
    """
    head_output = _git("rev-parse", "HEAD")
    if head_output is None or not _COMMIT_SHA.fullmatch(head_output):
        ci_commit_sha = environment.get("GITHUB_SHA", "")
        return (ci_commit_sha if _COMMIT_SHA.fullmatch(ci_commit_sha) else None), None
    status_output = _git("--no-optional-locks", "status", "--porcelain", "--untracked-files=no")
    working_tree_clean = None if status_output is None else status_output == ""
    return head_output, working_tree_clean


def _git(*arguments: str) -> str | None:
    """Run one read-only git command in the working folder, or return None if it fails."""
    try:
        completed = subprocess.run(  # fixed arguments, no shell, read-only commands
            ["git", *_GIT_OPTIONS, *arguments],  # git from PATH, as the user runs it
            capture_output=True,
            check=True,
            stdin=subprocess.DEVNULL,
            text=True,
            timeout=_GIT_TIMEOUT_SECONDS,
        )
    except (OSError, subprocess.SubprocessError, UnicodeDecodeError):
        return None
    return completed.stdout.strip()


def _ci_run_url(environment: Mapping[str, str]) -> str | None:
    """Build the GitHub Actions run's https URL, or return None outside a trusted shape."""
    try:
        server = urlsplit(environment.get("GITHUB_SERVER_URL", ""))
    except ValueError:
        return None
    repository = environment.get("GITHUB_REPOSITORY", "")
    run_id = environment.get("GITHUB_RUN_ID", "")
    server_is_plain_https = (
        server.scheme == "https"
        and _SERVER_HOST.fullmatch(server.netloc) is not None
        and server.path in ("", "/")
        and not server.query
        and not server.fragment
    )
    if not (
        server_is_plain_https
        and _REPOSITORY.fullmatch(repository)
        and _DIGITS.fullmatch(run_id)
        and ".." not in repository
    ):
        return None
    run_url = f"https://{server.netloc}/{repository}/actions/runs/{run_id}"
    attempt = environment.get("GITHUB_RUN_ATTEMPT", "")
    return f"{run_url}/attempts/{attempt}" if _DIGITS.fullmatch(attempt) else run_url
