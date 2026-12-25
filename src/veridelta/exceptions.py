# Copyright 2026 The Veridelta Contributors
# SPDX-License-Identifier: Apache-2.0

"""The errors Veridelta raises.

Each derives from `VerideltaError`, so one `except` clause catches them all.
"""

from collections.abc import Sequence
from typing import NamedTuple


class ConfigLocation(NamedTuple):
    """Where in a configuration file a `ConfigError` points.

    Attributes:
        path (tuple[str | int, ...] | None): The keys and indexes from the file's
            root to the setting, such as `("rules", 0, "regex_replace")`.
        line (int | None): The line, counted from 1, when the file does not parse.
        column (int | None): The column on that line, counted from 1.
        message (str | None): What is wrong at this place, when the error
            bundles several.
    """

    path: tuple[str | int, ...] | None = None
    line: int | None = None
    column: int | None = None
    message: str | None = None


def _install(extra: str) -> str:
    """Return the commands that install an optional extra, for pip and for uv."""
    return (
        f"Install it with: pip install 'veridelta[{extra}]', "
        f"or with uv: uv add 'veridelta[{extra}]'"
    )


def missing_extra(extra: str, needed_for: str) -> str:
    """Return the one message for an optional extra that is not installed.

    The error that carries it stays the one its caller raises: a reader's
    `ConfigError` or a connector's `ConnectorError`.

    Args:
        extra (str): The extra, such as `snowflake`.
        needed_for (str): What needs it, as the subject of a sentence, such as
            `Connecting to Snowflake`.

    Returns:
        str: What needs the extra, and the commands that install it.
    """
    return (
        f"{needed_for} needs the optional '{extra}' extra, which is not installed. "
        f"{_install(extra)}"
    )


def failed_import(extra: str, needed_for: str, error: ImportError) -> str:
    """Return the one message for an import that failed while an optional extra was read through.

    An extra can be installed and an import still fail: a module the extra
    needs is absent, or a release of one is too old. So the message names the
    module that failed, from the error or from the import error that caused
    it, and never says the extra is absent. Nor does it say the extra brings
    the module: a reader can import one no extra names, as PyIceberg imports
    `adlfs` for a table in Azure. It quotes none of the error's own text,
    which can hold a path of this machine.

    Args:
        extra (str): The extra, such as `iceberg`.
        needed_for (str): What needs it, as the subject of a sentence, such as
            `Reading an Iceberg table`.
        error (ImportError): The import error the reader raised.

    Returns:
        str: The module that failed to import, the commands that install
            the extra, and what to do when the extra is already installed.
    """
    cause: BaseException | None = error
    module, seen = None, set[int]()
    while module is None and cause is not None and id(cause) not in seen:
        seen.add(id(cause))
        if isinstance(cause, ImportError):
            module = cause.name
        cause = cause.__cause__ or cause.__context__
    failed = f"the module '{module}'" if module else "a module"
    return (
        f"{needed_for} could not import {failed}. It reads through the optional '{extra}' "
        f"extra. {_install(extra)}. If the extra is installed, install or upgrade the "
        "package that provides that module."
    )


class VerideltaError(Exception):
    """Base class for every error Veridelta raises.

    Catch it to handle any Veridelta failure without also catching Python's own
    errors, such as `MemoryError` or `ValueError`.
    """


class ConfigError(VerideltaError):
    """Raised when a configuration is invalid or the data breaks its rules.

    Such failures include a primary key missing from a dataset, a rule the
    column types cannot satisfy, and a column that `schema_mode` forbids.

    Attributes:
        locations (tuple[ConfigLocation, ...]): Where in the file each problem
            is, when the loader knows. Empty for a failure the file's text does
            not place, such as a missing block or a key missing from the data.
    """

    def __init__(self, message: str = "", *, locations: Sequence[ConfigLocation] = ()) -> None:
        """Carry the message, and where in the file each problem is.

        Args:
            message (str): What is wrong and what to do about it.
            locations (Sequence[ConfigLocation]): Where in the file, when known.
        """
        super().__init__(message)
        self.locations = tuple(locations)


class DataIntegrityError(VerideltaError):
    """Raised when the data breaks an assumption the comparison relies on.

    Repeated primary keys in either dataset raise it before any join runs,
    since a repeated key multiplies the joined rows.
    """


class ConnectorError(VerideltaError):
    """Raised when a source connector cannot complete an operation.

    Such failures include a missing optional extra, a failed query or scan, a
    pair of backends that cannot be compared, and a call before a session opens.

    Attributes:
        quotes_data (bool): Whether the message quotes a reader's or a driver's
            own text, which can hold values from the data.
    """

    def __init__(self, message: str = "", *, quotes_data: bool = False) -> None:
        """Carry the message, and whether it quotes a reader's or a driver's text.

        Args:
            message (str): What failed and what to do about it.
            quotes_data (bool): Whether the message quotes a reader's or a
                driver's own text.
        """
        super().__init__(message)
        self.quotes_data = quotes_data


def is_panic(exc: BaseException) -> bool:
    """Return whether an error is a panic in the Rust code of a driver or of Polars.

    Each extension built on PyO3 raises a `PanicException` class of its own,
    which is a `BaseException` and no `Exception`. The class cannot be
    imported, so its name tells it.

    Args:
        exc (BaseException): The error.

    Returns:
        bool: Whether a Rust panic raised it.
    """
    return type(exc).__name__ == "PanicException"


def may_quote_data(exc: BaseException) -> bool:
    """Return whether an error's message can quote values from the data.

    Polars, a file reader, and a database driver can quote cells in their own
    messages, and so can a `ConnectorError` that passes one on, which sets
    `quotes_data`. Veridelta's other errors name columns, types, and counts.

    Args:
        exc (BaseException): The error.

    Returns:
        bool: Whether its message can hold a value from the data.
    """
    return not isinstance(exc, VerideltaError) or (
        isinstance(exc, ConnectorError) and exc.quotes_data
    )


class DatasetError(VerideltaError):
    """Raised when a sample dataset cannot be downloaded.

    `veridelta.datasets` fetches tutorial data over the network, and a failed
    or interrupted download raises this error.
    """
