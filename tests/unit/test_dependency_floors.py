# Copyright 2026 The Veridelta Contributors
# SPDX-License-Identifier: Apache-2.0

"""Hold the package's dependency floors past the releases they were raised for.

A floor is a promise to users. Someone who already has an older driver keeps
it, since Dependabot moves only the lockfile, so each floor stays at or above
the first release with no known advisory, or the first whose behavior the
package's checks follow, as `pyproject.toml` says beside it.
"""

import tomllib
from itertools import chain
from pathlib import Path
from typing import Any

import pytest
from packaging.requirements import Requirement
from packaging.version import Version

pytestmark = [pytest.mark.unit, pytest.mark.fast]

_ROOT = Path(__file__).resolve().parents[2]

_FIRST_WITHOUT_ADVISORY = {
    # CVE-2023-47248 and CVE-2026-25087, both in reading an Arrow IPC file.
    "pyarrow": Version("23.0.1"),
    # CVE-2024-49750 and CVE-2026-15925, among others.
    "snowflake-connector-python": Version("4.7.3"),
}

_FIRST_THE_CHECKS_FOLLOW = {
    # The MCP server names the reader a database URI runs on from
    # `connectorx_url`, which follows this release's scheme rewrite. 0.4.5
    # reads `clickhouse://` as MySQL and `redshift-iam://` as Postgres.
    "connectorx": Version("0.4.6"),
    # `checked_file_io` parses each location as this release does, with the
    # storage options, and reads a Windows path with a drive letter as a path
    # on this machine. Before 0.11.0, the listing and the scan could read a
    # manifest list from a cache an earlier scan filled, not from the file.
    "pyiceberg": Version("0.12.0"),
    # The first release on which every Delta Lake test passes. Below 1.0.0,
    # Polars' scan fails. Before 1.5.0, the MCP server's checked scan fails on
    # a table with a deletion vector, and before 1.6.1 deltalake reads no
    # `fs:` or `opendal+fs:` URI, which `_decoded_twice` is written for.
    "deltalake": Version("1.6.1"),
    # `ExcelLoader` reads a sheet once more with every cell as text, through
    # `dtypes: string`, which fastexcel takes for a whole sheet from 0.12.0.
    # On 0.11, a sheet with an empty cell in a typed column fails to load.
    "fastexcel": Version("0.12.0"),
}

_READS_THROUGH_PYARROW = ("databricks", "bigquery", "database", "delta", "duckdb", "iceberg")
"""The extras whose reader imports pyarrow, which no driver among them requires itself."""


def _project() -> dict[str, Any]:
    """Return the `[project]` table of `pyproject.toml`."""
    with (_ROOT / "pyproject.toml").open("rb") as file:
        project: dict[str, Any] = tomllib.load(file)["project"]
    return project


def _requirements(name: str) -> list[Requirement]:
    """Return every requirement on `name`, in the dependencies and in every extra."""
    project = _project()
    lines = chain(project["dependencies"], *project["optional-dependencies"].values())
    return [requirement for line in lines if (requirement := Requirement(line)).name == name]


@pytest.mark.parametrize(
    ("name", "first"), sorted({**_FIRST_WITHOUT_ADVISORY, **_FIRST_THE_CHECKS_FOLLOW}.items())
)
def test_every_requirement_starts_at_its_first_safe_release(name: str, first: Version) -> None:
    """Ensure no extra lets an install keep a release older than its floor's reason allows."""
    requirements = _requirements(name)

    assert requirements, f"pyproject.toml no longer requires {name}."
    for requirement in requirements:
        floors = [Version(spec.version) for spec in requirement.specifier if spec.operator == ">="]
        assert floors, f"{requirement} has no floor."
        assert max(floors) >= first, str(requirement)


@pytest.mark.parametrize("extra", _READS_THROUGH_PYARROW)
def test_an_extra_that_reads_through_pyarrow_requires_it(extra: str) -> None:
    """Ensure an extra installed alone brings pyarrow, so its first read does not fail.

    PyIceberg, deltalake 1.x, ConnectorX, and DuckDB each import pyarrow to
    read, and none requires it, so an extra without it installs and then
    cannot read.
    """
    lines = _project()["optional-dependencies"][extra]

    assert "pyarrow" in {Requirement(line).name for line in lines}


def test_polars_stops_below_the_next_major_release() -> None:
    """Ensure an install cannot resolve a Polars major release the suite has not run on.

    A verdict follows Polars' cast semantics, and a major release changes them.
    """
    (polars,) = _requirements("polars")

    assert polars.specifier.contains("2.999.0")
    assert not polars.specifier.contains("3.0.0")
