# Copyright 2026 The Veridelta Contributors
# SPDX-License-Identifier: Apache-2.0

"""The connector contracts: the shared lifecycle, the readers, and the pushdown sessions."""

import importlib
import logging
import os
import re
import sys
from abc import ABC, abstractmethod
from collections.abc import Callable, Generator
from contextlib import contextmanager
from contextvars import ContextVar
from types import ModuleType, TracebackType
from typing import ClassVar, Final, Literal, Self

import polars as pl

from veridelta.connectors.sql import SQLPushdownCompiler
from veridelta.exceptions import ConnectorError, is_panic
from veridelta.models import redacted_location

logger = logging.getLogger(__name__)


_FIRST_MASK: ContextVar[Callable[[str], str] | None] = ContextVar("_FIRST_MASK", default=None)
"""The mask `masking_first` sets, which `redacted` applies before a connector's own secrets."""


@contextmanager
def masking_first(mask: Callable[[str], str]) -> Generator[None]:
    """Have `redacted` apply `mask` before it masks any secret a connector holds, while inside.

    A caller that masks values of its own in what a connector returns, such
    as `veridelta mcp` with each value it expanded from its environment, needs
    each one whole in the text. A connector's secret can be short, such as a
    password of one letter, and masking it first would cut such a value into
    pieces that the caller's mask no longer finds.

    Args:
        mask (Callable[[str], str]): Masks the caller's values in a text.

    Yields:
        None: Control, with the mask in place for this context.
    """
    token = _FIRST_MASK.set(mask)
    try:
        yield
    finally:
        _FIRST_MASK.reset(token)


def redacted(text: str, *secrets: str | None) -> str:
    """Replace each set secret in driver output with `***`, longest first.

    Inside `masking_first`, the caller's mask runs before any of these.

    The name says what the function returns. CodeQL reads a call to a function
    with `secret` in its name as a source of one, and reports each log line
    the result reaches.

    Args:
        text (str): Driver output that may repeat a credential.
        secrets (str | None): The credentials a connector holds. An unset one is skipped.

    Returns:
        str: The text with every secret replaced.
    """
    first = _FIRST_MASK.get()
    if first is not None:
        text = first(text)
    # Longest first, so a secret containing another is masked whole.
    for secret in sorted({secret for secret in secrets if secret}, key=len, reverse=True):
        text = text.replace(secret, "***")
    return text


def shown_location(location: str) -> str:
    """Name a path or URL in a log line or an error, with anything secret left out.

    Args:
        location (str): A file path, or the URL of a file or a table.

    Returns:
        str: The location as `redacted_location` returns it, or a note that it
            cannot be printed safely.
    """
    return redacted_location(location) or "a location that cannot be printed safely"


def without_location(text: str, location: str) -> str:
    """Replace a location inside driver text with the form `shown_location` gives.

    A reader's error can quote the location it was given whole, query included.

    Args:
        text (str): The driver's message.
        location (str): The location the driver was given.

    Returns:
        str: The message, with the location's secrets left out.
    """
    return text.replace(location, shown_location(location))


_URL_END: Final = r"(?P=quote)[.,;:)\]]?(?:\s|$)"
"""The quote that closes a quoted URL: a space or the end of the text follows it, perhaps after one mark."""

_URL_QUERY: Final = re.compile(
    rf"(?P<quoted>(?P<quote>['\"])[A-Za-z0-9+.-]{{0,32}}://(?:(?!{_URL_END})[^?])*)"
    rf"(?:\?(?:(?!{_URL_END}).)*)?"
    r"|(?P<bare>://[^\s?]*)(?:\?\S*)?",
    re.DOTALL,
)
"""A URL and its query: inside quotes, up to the quote that closes them, or else up to a space."""


def without_queries(text: str) -> str:
    """Leave the query out of each URL that driver text quotes.

    A reader can quote a URL it built with a credential, such as each request
    PyArrow signs with an Azure SAS token. The Azure SDK writes the token's
    parameters back sorted, so masking the token's own text misses them. A
    URL inside quotes keeps its path up to its first `?`, quotes in the path
    included, and loses everything from there up to the first quote of its
    kind that a space or the end of the text follows, perhaps after one mark
    such as a period, so spaces and other quotes in the query go too. With no
    such quote, it loses the rest of the text. Any other URL loses everything
    from its first `?` up to the next space. Each match takes the text it
    scans, so the time stays linear in the text's length.

    Args:
        text (str): The driver's message.

    Returns:
        str: The message, with no URL's query in it.
    """
    return _URL_QUERY.sub(r"\g<quoted>\g<bare>", text)


_ANSI: Final = re.compile(r"\x1b\[[0-9;?]*[ -/]*[@-~]|\x1b[@-Z\\-_]")
"""A terminal escape sequence, such as the colour codes deltalake writes into its errors."""

_PATH_QUERY: Final = re.compile(r"\?[^\s?=]*=\S*?(?P<end>[)\]'\".,;:]*)(?=\s|$)")
"""A query that follows a path with no scheme: a `?`, and text with a `=` in it, up to a space.

The `=` need not follow the first name: `?flag&sig=` and `?&sig=` are
queries too. A mark that closes the sentence around it, such as a `)` just
before the space, stays where it is.
"""


def driver_text(text: str, location: str | None = None) -> str:
    """Make a reader's or a driver's message safe to put in an error.

    A reader that fails on a file behind a signed link can quote the link
    three ways: whole, as a URL it rebuilt, or as the path and query alone,
    with no scheme. A query can hold a SAS token or a pre-signed signature,
    which stays valid after the read fails, so each form loses its query.
    Terminal escape sequences go too: an error is printed, written as JSON,
    and uploaded by CI, where a colour code is noise.

    Args:
        text (str): The driver's message.
        location (str | None): The location the driver was given, if one.

    Returns:
        str: The message with no escape sequence and no query in it.

    Examples:
        >>> driver_text("403 Forbidden (location: lake/orders.csv?sv=2021&sig=secret)")
        '403 Forbidden (location: lake/orders.csv)'
    """
    text = _ANSI.sub("", text)
    if location is not None:
        text = without_location(text, location)
    return _PATH_QUERY.sub(r"\g<end>", without_queries(text))


def names_another_machine(path: str) -> bool:
    r"""Say whether the system reads a path, as written, as one that can reach another machine.

    Windows reads a path that starts with two separators, of either kind, as a
    path on another machine, such as `\\host\share`, or as a device path, such
    as one after `\\?\` or `\\.\`, which can name another machine too. It hands
    a path that starts with `\??\` to the kernel as written, which can name one
    as well. Resolving, matching, or opening such a path reaches the host it
    names, and can send the user's credentials there, so a caller asks this
    before anything resolves the path. Cygwin and MSYS read such a path as
    Windows does. Any other system whose only separator is `/`, such as Linux
    or macOS, reads each of these as a path on this machine.

    Args:
        path (str): A path, before anything expands or resolves it.

    Returns:
        bool: Whether the path can name another machine or a device.
    """
    if os.path.sep != "\\" and sys.platform not in ("cygwin", "msys"):
        return False
    text = path.replace("/", "\\")
    return text.startswith(("\\\\", "\\??\\"))


PROBE_NEEDS_A_TABLE: Final = "A schema probe reads a 'table'; a 'query' would have to run in full."
"""Why a database or DuckDB schema probe refuses a side that sets `query`."""


def read_subject(table: str | None) -> str:
    """Name what a database or DuckDB side reads, without repeating any SQL."""
    if table is not None:
        return f"table '{table}'"
    return "the configured query"


def optional_module(name: str) -> ModuleType | None:
    """Import the module of an optional extra, or return None when it cannot be used.

    A module that reads through an extra binds the result to a module attribute,
    which its tests patch, so no test depends on the extras installed where it runs.

    A module that is installed but raises on import, as a driver does on an
    interpreter it does not support, counts as absent too, with a warning that
    names the error. Otherwise one broken extra would break `import veridelta`
    for everyone who does not use it.

    Args:
        name (str): The module to import, such as `snowflake.connector`.

    Returns:
        ModuleType | None: The module, or `None` when the import fails.
    """
    try:
        return importlib.import_module(name)
    except ImportError:
        return None
    except Exception as exc:
        logger.warning("The optional module %s is installed but does not import: %s", name, exc)
        return None


PushdownQueryType = Literal[
    "mismatch",
    "added",
    "missing",
    "count",
    "duplicates",
    "unparsed",
    "columns",
    "flags",
    "schema",
    "value_maps",
    "settings",
    "samples",
]
"""Warehouse pushdown round-trip: comparison rows, tallies, totals, key checks,
a count of the values a `datetime_format` does not fit, probes, value map
evidence, a check of the server's settings, or a sample of changed rows with
their values."""


_PANIC_ADVICE: Final = (
    "ConnectorX stops this way on a column type it cannot read, such as a Postgres interval "
    "or money column. Read the table through a query or a view that leaves the column out or "
    "casts it to text."
)


def driver_said(exc: BaseException) -> str:
    """Return a driver's message, with what to do about it when the driver panicked.

    Args:
        exc (BaseException): An error ConnectorX raised.

    Returns:
        str: The message, which the caller masks.
    """
    return f"{exc}. {_PANIC_ADVICE}" if is_panic(exc) else str(exc)


_STATEMENTS_OF_NO_ROW: Final = frozenset({"schema", "settings"})
"""The pushdown statements that read no row: a zero-row probe and a check of the server."""

_SQL_CONTEXT: Final = re.compile(r"\n+LINE \d+:.*", re.DOTALL)
"""The line of the statement DuckDB shows below its message, from its `LINE n:` on."""


def statement_failure(subject: str, query_type: str, said: str) -> ConnectorError:
    """Build the error for a pushdown statement the database refused.

    A probe or a server check reads no row, so what the database said holds
    no value from the data: it says that a login, a database, or a table
    failed, and the error passes it on without the line of SQL below it.
    Every other statement reads rows, and the database can quote a cell or
    part of the statement in what it says. A local run names a column, a side,
    and a count, and never a value, so that error leaves the database's text
    out and this module's logger records it at DEBUG.

    Args:
        subject (str): The statement and where it ran, such as `DuckDB mismatch
            statement on 'sales.duckdb'`.
        query_type (str): Which round-trip failed.
        said (str): The database's own message, with every secret masked.

    Returns:
        ConnectorError: The error to raise.
    """
    if query_type in _STATEMENTS_OF_NO_ROW:
        return ConnectorError(
            f"{subject} failed: {_SQL_CONTEXT.sub('', said).strip()}", quotes_data=True
        )
    logger.debug("%s failed, and the database said: %s", subject, said)
    return ConnectorError(
        f"{subject} failed. The database's own message can quote a value from the data or "
        "part of the statement, so this error leaves it out. The 'veridelta.connectors' "
        "logger records it at DEBUG."
    )


class VerideltaConnector(ABC):
    """The lifecycle every connector shares: `connect()`, `close()`, and the context manager.

    A connector is one of two kinds, and the engine routes each source to one
    by its configuration:

    - A `ReaderConnector` reads a source for the local engine. The lakehouse
      connectors (`DeltaLakeConnector`, `IcebergConnector`) open a Polars
      `scan_*` handle, and the database and DuckDB connectors
      (`DatabaseConnector`, `DuckDBConnector`) read one table or query when
      they connect. Each hands the rows to the engine through `lazyframe()`,
      and the diff runs in Polars.
    - A `PushdownSession` runs compiled SQL where the data lives. The
      warehouse connectors (`SnowflakeConnector`, `DatabricksConnector`,
      `BigQueryConnector`) hold a driver session, and the pushdown sessions
      (`PostgresPushdownSession`, `DuckDBPushdownSession`) serve two tables
      that both set `pushdown`. The engine compiles comparison SQL with the
      session's `compiler` and calls `execute_pushdown` for each round-trip;
      results come back as Arrow wrapped in a LazyFrame.

    Call `connect()` before anything else and `close()` when finished; the
    connector is also a context manager whose exit calls `close()`. After
    `close()` the connector is back in its unconnected state, so any further
    call raises `ConnectorError` until `connect()` runs again.
    """

    @abstractmethod
    def connect(self) -> None:
        """Open the driver session, the scan, or the read that later calls use.

        Raises:
            ConnectorError: If the backend cannot be reached or its extra is missing.
        """

    def close(self) -> None:  # noqa: B027 - deliberate no-op default, see below
        """Release what `connect()` opened.

        Safe to call before `connect()` and safe to call twice. The default
        holds no resources; connectors that open a driver session, a scan, or
        a read override it. It is not abstract, so a subclass that holds
        nothing need not define it.
        """

    def __enter__(self) -> Self:
        """Return the connector unchanged; `connect()` stays an explicit call.

        Returns:
            The connector itself, so `with SnowflakeConnector(cfg) as c:` binds it.
        """
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Close the connector when leaving the context, error or not.

        Args:
            exc_type (type[BaseException] | None): Pending exception type.
            exc (BaseException | None): Pending exception.
            traceback (TracebackType | None): Pending traceback.
        """
        self.close()


class ReaderConnector(VerideltaConnector):
    """A connector the local engine reads through `lazyframe()`.

    `connect()` opens a scan or reads the rows and keeps them as `_frame`,
    `lazyframe()` hands them to the engine, and the comparison runs in Polars.
    `close()` drops them. A reader has no `execute_pushdown`: nothing is pushed
    into a source that is compared locally.
    """

    _unconnected: ClassVar[str] = "Connector is not connected. Call connect() first."
    """What `lazyframe()` raises before `connect()`, naming the kind of source."""

    _frame: pl.LazyFrame | None = None
    """What `connect()` opened, and None before it and after `close()`."""

    def lazyframe(self) -> pl.LazyFrame:
        """Return what `connect()` opened, as an unevaluated LazyFrame.

        Returns:
            pl.LazyFrame: A lazy scan, or a lazy wrapper over the rows read.

        Raises:
            ConnectorError: If `connect()` has not been called.
        """
        if self._frame is None:
            raise ConnectorError(self._unconnected)
        return self._frame

    def close(self) -> None:
        """Drop what `connect()` opened. Idempotent; `connect()` opens it again."""
        self._frame = None


class PushdownSession(VerideltaConnector):
    """A connector that runs compiled comparison SQL where the data lives.

    The engine compiles every statement with `compiler` and runs it through
    `execute_pushdown`, one round-trip per `PushdownQueryType`. Only what a
    statement returns comes back: counts, keys, and the samples asked for,
    never the tables themselves.

    Attributes:
        compiler (SQLPushdownCompiler): The dialect's compiler, which the
            subclass sets before `connect()`.
    """

    compiler: SQLPushdownCompiler

    @abstractmethod
    def execute_pushdown(
        self, statement: str, query_type: PushdownQueryType = "mismatch"
    ) -> pl.LazyFrame:
        """Execute compiled SQL and return an unevaluated result graph.

        Args:
            statement (str): Compiler-produced SQL. Never user text.
            query_type (PushdownQueryType): Which round-trip the SQL represents
                (`mismatch`, `added`, `missing`, `count`, `duplicates`,
                `unparsed`, `columns`, `flags`, `schema`, `value_maps`,
                `settings`, or `samples`).

        Returns:
            pl.LazyFrame: Unevaluated result graph. Must not be collected here.

        Raises:
            ConnectorError: If the session is not connected or the statement
                fails.
        """
