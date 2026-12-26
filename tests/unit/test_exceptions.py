# Copyright 2026 The Veridelta Contributors
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for the errors Veridelta raises and the messages they share."""

from pathlib import Path

import pytest

from veridelta.exceptions import failed_import, missing_extra

pytestmark = [pytest.mark.unit, pytest.mark.fast]

_SOURCE = Path(__file__).resolve().parents[2] / "src" / "veridelta"


def test_a_missing_extra_names_what_needs_it_and_how_to_install_it() -> None:
    """Ensure the message says what stopped, which extra, and a command for pip and for uv."""
    assert missing_extra("snowflake", "Connecting to Snowflake") == (
        "Connecting to Snowflake needs the optional 'snowflake' extra, which is not "
        "installed. Install it with: pip install 'veridelta[snowflake]', or with uv: "
        "uv add 'veridelta[snowflake]'"
    )


class TestFailedImport:
    """Validate the message for an import that failed while an extra was read through."""

    def test_it_names_the_module_that_failed(self) -> None:
        """Ensure an installed extra with one module absent is not called absent."""
        error = ModuleNotFoundError("No module named 'pyarrow'", name="pyarrow")

        assert failed_import("iceberg", "Reading an Iceberg table", error) == (
            "Reading an Iceberg table could not import the module 'pyarrow'. It reads "
            "through the optional 'iceberg' extra. Install it with: pip install "
            "'veridelta[iceberg]', or with uv: uv add 'veridelta[iceberg]'. If the extra is "
            "installed, install or upgrade the package that provides that module."
        )

    def test_it_does_not_say_the_extra_brings_a_module_it_does_not_name(self) -> None:
        """Ensure a module no extra names, as `adlfs` for Iceberg in Azure, is not laid on the extra."""
        error = ModuleNotFoundError("No module named 'adlfs'", name="adlfs")

        message = failed_import("iceberg", "Reading an Iceberg table", error)

        assert "installs" not in message
        assert message.endswith(
            "If the extra is installed, install or upgrade the package that provides that module."
        )

    def test_it_names_the_module_behind_an_error_that_names_none(self) -> None:
        """Ensure a library's own import error, raised from the one that names the module, names it.

        PyIceberg raises "Could not load a FileIO" from the `ModuleNotFoundError`
        for pyarrow, and an error raised while another is handled keeps it as
        its context.
        """
        absent = ModuleNotFoundError("No module named 'pyarrow'", name="pyarrow")
        caused = ModuleNotFoundError("Could not load a FileIO")
        caused.__cause__ = absent
        handled = ImportError("deltalake is required")
        handled.__context__ = ValueError("not an import")
        handled.__context__.__context__ = ImportError("deep", name="deltalake.table")

        assert "the module 'pyarrow'" in failed_import("iceberg", "Reading", caused)
        assert "the module 'deltalake.table'" in failed_import("delta", "Reading", handled)

    def test_it_names_no_module_when_the_error_names_none(self) -> None:
        """Ensure an error with no module, even one that is its own cause, still names the extra."""
        error = ImportError("cannot import name 'x' from 'y' (/srv/site-packages/y.py)")
        error.__cause__ = error

        message = failed_import("delta", "Reading a Delta Lake table", error)

        assert message == (
            "Reading a Delta Lake table could not import a module. It reads through the "
            "optional 'delta' extra. Install it with: pip install 'veridelta[delta]', or "
            "with uv: uv add 'veridelta[delta]'. If the extra is installed, install or "
            "upgrade the package that provides that module."
        )
        assert "/srv" not in message


def test_every_module_takes_the_message_from_one_place() -> None:
    """Ensure no module writes its own message for a missing extra, so they all read alike."""
    written = [
        path.relative_to(_SOURCE).as_posix()
        for path in sorted(_SOURCE.rglob("*.py"))
        if path.name != "exceptions.py" and "Install it with" in path.read_text(encoding="utf-8")
    ]

    assert written == []
