# Copyright 2026 The Veridelta Contributors
# SPDX-License-Identifier: Apache-2.0

"""Lakehouse-native connectors for Delta Lake and Apache Iceberg.

Scanners return unevaluated Polars LazyFrames. The `deltalake` extra is
imported through `pl.scan_delta`, and here only for the checked scan the MCP
server runs. An Iceberg table's metadata is loaded here, through `pyiceberg`,
and the table handed to `pl.scan_iceberg`.

A missing extra and a failed scan are reported separately: the former names
the extra to install, the latter names the table and carries the scanner's own
message, so a bad snapshot or an unreachable bucket never reads as an install
problem. Scan lifecycle is logged under the `veridelta.connectors.lakehouse`
logger; log lines carry the table URI and pin, never `storage_options`.

Inside `checking_table_files`, which the MCP server opens, an Iceberg scan
reads every file through one PyIceberg FileIO, and a Delta Lake scan reads its
data files through one PyArrow file system. Each checks every file just before
it opens it.
"""

import json
import logging
import os
import re
import shutil
import sys
import tempfile
import uuid
import weakref
from collections.abc import Callable, Generator, Iterable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from importlib import import_module
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final
from urllib.parse import urlsplit
from urllib.request import url2pathname

import polars as pl

from veridelta.connectors.base import ReaderConnector, driver_text, shown_location
from veridelta.exceptions import (
    ConfigError,
    ConnectorError,
    VerideltaError,
    may_quote_data,
    missing_extra,
)
from veridelta.models import DeltaLakeConfig, IcebergConfig, names_a_pyiceberg_class

if TYPE_CHECKING:
    from deltalake import DeltaTable
    from pyiceberg.io import FileIO
    from pyiceberg.table import StaticTable

logger = logging.getLogger(__name__)

_UNCONNECTED = "Lakehouse connector is not connected. Call connect() first."
_DELTA_EXTRA = missing_extra("delta", "Reading a Delta Lake table")
_ICEBERG_EXTRA = missing_extra("iceberg", "Reading an Iceberg table")
# Before 2.2, Polars reads a Delta Lake partition's value from the file's
# folder, so a text value of `''` stays `''`. From 2.2 it reads the value from
# the log, as deltalake does, which reads `''` as null.
_POLARS_READS_PARTITION_FOLDERS: Final = tuple(
    int(part) for part in pl.__version__.split(".")[:2]
) < (2, 2)

_file_check: ContextVar[Callable[[str, bool], None] | None] = ContextVar(
    "veridelta_table_file_check", default=None
)
"""What checks each file a lakehouse scan opens, or None for no check.

It takes a path on this machine, with False, or the URI of a file on another
machine, with True."""

_delta_listing: ContextVar[Callable[[DeltaLakeConfig], "CheckedDeltaTable"] | None] = ContextVar(
    "veridelta_delta_listing", default=None
)
"""What lists and checks every file of a Delta Lake table, and returns the version it checked."""

_CHECKED_SCHEMES: Final = frozenset(
    {"file", "s3", "s3a", "s3n", "oss", "gs", "gcs", "abfs", "abfss", "wasb", "wasbs"}
)
"""The schemes a checked FileIO opens a file through: `file`, whose path it
checks, and the object stores', whose host it checks. The endpoint comes from
`storage_options`, which the MCP server checks, or is the service's own.

PyArrow opens `hdfs` and `viewfs` through libhdfs, which it can load from the
working directory, the server's first root. A table whose files name either
would then run a library that anyone who can write to that root put there."""

_AZURE_SCHEMES: Final = frozenset({"abfs", "abfss", "wasb", "wasbs"})
"""The schemes PyIceberg opens through PyArrow's `AzureFileSystem`."""

_AZURE_ENDPOINTS: Final = (".dfs.core.windows.net", ".blob.core.windows.net")
"""What follows the account's name in the host PyArrow's `AzureFileSystem` reaches it at."""

_AZURE_SIGN_INS: Final = ("adls.client-id", "adls.client-secret", "adls.tenant-id")
"""The storage options with which PyArrow's `AzureFileSystem` signs in through Microsoft Entra ID.

With them, PyArrow asks Entra ID for a token at a host no `--allow-host`
names, and ends the process when it gets none, as for a wrong client secret.
With no credential at all, it signs in as the machine does, through
`DefaultAzureCredential`, which can run the `az` command it finds on the
PATH, and can end the process too."""


def azure_account(scheme: str, authority: str) -> tuple[str, str] | None:
    """Split an Azure location's authority written as `container@host`, as Java Iceberg and Spark write it.

    `abfss://lake@acct.dfs.core.windows.net/t` names the container `lake` in
    the account at the host `acct.dfs.core.windows.net`.

    Args:
        scheme (str): The location's scheme, in lowercase.
        authority (str): The location's authority, up to the first `/`.

    Returns:
        tuple[str, str] | None: The container and the account's host, or None
            for another scheme than Azure's, or an authority with no `@`.
    """
    container, at, host = authority.partition("@")
    return (container, host) if at and scheme in _AZURE_SCHEMES else None


BASE64: Final = re.compile(r"(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?")
"""Base64 text with its padding, the only shape of account key PyArrow's `AzureFileSystem` decodes.

PyArrow ends the process on a key in any other shape, such as one with a
newline, a URL-safe letter, or too much padding. `binascii.a2b_base64` in
strict mode accepts extra padding on Python 3.11, so it is no check."""


_AZURE_ACCOUNT: Final = re.compile(r"[a-z0-9]{3,24}")
"""An Azure storage account's name: 3 to 24 lowercase letters and digits.

PyArrow's `AzureFileSystem` writes the name into the host it reaches, and ends
the process on a name with a port or brackets in it, such as `acct:99`."""


def _refuse_azure_options(properties: dict[str, str]) -> None:
    """Refuse Azure storage options on which PyArrow's `AzureFileSystem` can end the process.

    It ends the process on an account name that does not parse as a host, on
    an account key it cannot decode, and on a sign-in through an option in
    `_AZURE_SIGN_INS` that fails. With no credential, it signs in as the
    machine does.

    Raises:
        ConfigError: For an account name outside `_AZURE_ACCOUNT`, an option
            in `_AZURE_SIGN_INS`, an account key that is not base64, neither a
            key nor a SAS token, or a SAS token with a `#` in it.
    """
    if _AZURE_ACCOUNT.fullmatch(properties.get("adls.account-name", "")) is None:
        # The name is a value from a file, so the message leaves it out.
        raise ConfigError(
            "An Iceberg table in Azure needs the storage option 'adls.account-name' to be a "
            "storage account's name, 3 to 24 lowercase letters and digits, on this server, "
            "since PyArrow ends the server on a name with a port or brackets in it."
        )
    if any(properties.get(key) for key in _AZURE_SIGN_INS):
        raise ConfigError(
            "An Iceberg table in Azure cannot sign in with 'adls.client-id', "
            "'adls.client-secret', or 'adls.tenant-id' on this server, since PyArrow ends the "
            "server when that sign-in fails. Give 'adls.account-key' or 'adls.sas-token' instead."
        )
    key = properties.get("adls.account-key")
    if key:
        if BASE64.fullmatch(key) is None:
            # The key is a secret, so the message leaves it out.
            raise ConfigError(
                "The storage option 'adls.account-key' is not base64 text, and PyArrow ends the "
                "server on such a key."
            )
    elif not properties.get("adls.sas-token", "").removeprefix("?").strip():
        raise ConfigError(
            "An Iceberg table in Azure needs 'adls.account-key' or 'adls.sas-token' in its "
            "storage_options on this server. With neither, PyArrow signs in as this machine "
            "does, which can run the az command and end the server."
        )
    if "#" in properties.get("adls.sas-token", ""):
        # The token is a secret, so the message leaves it out.
        raise ConfigError(
            "The storage option 'adls.sas-token' holds a '#', and PyArrow drops the text "
            "after one, which can leave each request unsigned."
        )


@contextmanager
def checking_table_files(
    check: Callable[[str, bool], None],
    delta_table: Callable[[DeltaLakeConfig], "CheckedDeltaTable"],
) -> Generator[None]:
    """Check each file that a Delta Lake or Iceberg scan inside the block opens.

    Polars plans an Iceberg scan with the `polars_iceberg` plugin when it is
    installed, which reads the metadata, the manifest lists, and the
    manifests through Polars' own storage, and it reads the data files
    itself. Polars parses a location otherwise than PyIceberg does, and keeps
    a cache of metadata files across scans. So inside the block, an Iceberg
    scan plans and reads through PyIceberg alone, with one FileIO that calls
    `check` with the path PyArrow is about to open, just before it opens it.
    No other reader opens a file, and Polars' cache never serves a FileIO of
    this kind.

    Polars and deltalake read a Delta Lake table's files in Rust, where no
    check can run. So inside the block, `delta_table` lists and checks every
    file of the version a scan reads, and the scan reads that version's data
    files through one PyArrow file system that calls `check` with each one
    just before it opens it. deltalake reads the log and the deletion vectors
    in Rust: those of a table on this machine from the copy `delta_table`
    made of the files it checked, and those of a table elsewhere right after
    `delta_table` checks them.

    Args:
        check (Callable[[str, bool], None]): Raises to refuse a file: a path on
            this machine, absolute or relative to the working directory, with
            False, or the URI of a file on another machine, with True.
        delta_table (Callable[[DeltaLakeConfig], CheckedDeltaTable]): Lists
            and checks every file of a Delta Lake table, and returns the table
            at the version it checked.

    Yields:
        None: Control, for the scans to run inside the block.
    """
    check_token = _file_check.set(check)
    listing_token = _delta_listing.set(delta_table)
    try:
        yield
    finally:
        _delta_listing.reset(listing_token)
        _file_check.reset(check_token)


def checked_file_io(properties: dict[str, str], check: Callable[[str, bool], None]) -> "FileIO":
    """Build a PyArrow FileIO that calls `check` before it opens a file.

    The file checked is the one the FileIO opens, since both come from its own
    `parse_location`. PyArrow opens a location from this machine's disk only
    when its scheme parses as `file`, as a location with none does unless
    `DEFAULT_SCHEME` names another, and `check` gets its path. Any other
    location reaches the host the location names, and `check` gets it as a
    URI, with that host. A scheme outside `_CHECKED_SCHEMES` is refused before
    PyArrow builds a file system for it.

    PyIceberg reads an Azure location's whole authority as the container, so
    this FileIO opens one written as `container@host`, as Java Iceberg and
    Spark write it, itself: the file lies in that container, at the account
    `adls.account-name` names, and a host other than that account's is
    refused, so a table cannot send the FileIO's credential to another
    account. An Azure file system is built only with an account name in
    `_AZURE_ACCOUNT`'s shape, an account key in base64 or a SAS token, and
    no option in `_AZURE_SIGN_INS`, since PyArrow ends the process when the
    name holds a port, or when it fails to sign in or to decode the key. A SAS
    token reaches PyArrow with one `?` before it, since PyArrow puts the text
    before a token's `?` into the path of each request, ahead of the
    container, where it would name another container than the one checked. A
    SAS token with a `#` in it is refused, since PyArrow drops the text after
    one.

    Args:
        properties (dict[str, str]): The validated storage options.
        check (Callable[[str, bool], None]): Raises to refuse a file: a path
            on this machine, absolute or relative to the working directory,
            with False, or a URI, with True.

    Returns:
        FileIO: The FileIO, which raises `ConnectorError` for a refused scheme
            or account, and `ConfigError` for Azure options on which PyArrow
            could end the process.
    """
    from pyiceberg.io.pyarrow import BUFFER_SIZE, ONE_MEGABYTE, PyArrowFile, PyArrowFileIO

    class CheckedFileIO(PyArrowFileIO):  # type: ignore[misc]  # mypy skips PyIceberg, so its classes read as Any.
        """A PyArrow FileIO that checks each file before it opens it."""

        def new_input(self, location: str) -> PyArrowFile:
            """Check the path or the host PyArrow opens for a location, then open it."""
            scheme, netloc, path = self.parse_location(location, self.properties)
            if scheme not in _CHECKED_SCHEMES:
                # The scheme is a value from a file, so the message leaves it out.
                raise ConnectorError(
                    "An Iceberg scan was about to open a file through a scheme other than "
                    "file: or an object store's, so it was stopped."
                )
            if scheme == "file":
                check(path, False)
                return super().new_input(location)
            # An object store's path starts with the host PyArrow reads it from.
            check(f"{scheme}://{path}", True)
            account = azure_account(scheme, netloc)
            if account is None:
                return super().new_input(location)
            container, host = account
            name = self.properties.get("adls.account-name", "")
            hosts = {name + suffix for suffix in _AZURE_ENDPOINTS}
            if not name or not host.isascii() or host.lower() not in hosts:
                # The host is a value from a file, so the message leaves it out.
                raise ConnectorError(
                    "An Iceberg scan was about to open a file in another Azure storage account "
                    "than the storage option 'adls.account-name' names, so it was stopped."
                )
            # PyArrow's Azure file system starts at the account, with the container first.
            return PyArrowFile(
                fs=self.fs_by_scheme(scheme, netloc),  # pyright: ignore[reportUnknownMemberType, reportUnknownArgumentType] - PyArrow ships no stubs, so its FileSystem reads as unknown.
                location=location,
                path=container + path.removeprefix(netloc),
                buffer_size=int(self.properties.get(BUFFER_SIZE, ONE_MEGABYTE)),
            )

        def _initialize_azure_fs(self) -> Any:
            """Refuse to build an Azure file system that could end the process."""
            _refuse_azure_options(self.properties)
            return super()._initialize_azure_fs()  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType] - PyArrow ships no stubs, so its FileSystem reads as unknown.

    token = properties.get("adls.sas-token")
    if token:
        properties = {**properties, "adls.sas-token": "?" + token.removeprefix("?")}
    return CheckedFileIO(properties)


_DELTA_LOCAL_SCHEMES: Final = frozenset({"file", "fs", "opendal+fs"})
"""The schemes whose table deltalake reads from this machine's disk, whatever host they name."""


def delta_reads_here(table_uri: str) -> bool:
    """Tell whether deltalake reads a table from this machine's disk: a path, or a URI of a local scheme.

    A one-letter scheme is a Windows drive.
    """
    scheme = urlsplit(table_uri).scheme
    return len(scheme) < 2 or scheme in _DELTA_LOCAL_SCHEMES


class DeltaLogCopy:
    """A private folder for a copy of a Delta Lake table's log, removed once nothing refers to it.

    Attributes:
        folder (Path): The folder.
        block (int): The room the folder's file system gives a file at the
            least: its `st_blksize`, or 4 KiB, whichever is larger.
        files (int): The files copied into it so far, and the folders made
            for them.
        size (int): The room they take: the files' bytes, and a block for
            each file and folder.
    """

    def __init__(self) -> None:
        """Make the folder in the system's temporary folder, with mode 0o700, as `mkdtemp` makes it.

        On Windows before Python 3.13, the mode is not applied, and the folder
        takes the access of the temporary folder it lies in. Windows gives no
        `st_blksize`, so a block there counts 4 KiB.
        """
        self.folder = Path(tempfile.mkdtemp(prefix="veridelta-delta-log-"))
        self.block = max(getattr(os.stat(self.folder), "st_blksize", 0), 4096)
        self.files = 0
        self.size = 0
        weakref.finalize(self, shutil.rmtree, self.folder, ignore_errors=True)


@dataclass(frozen=True)
class CheckedDeltaTable:
    """A Delta Lake table at the version a listing checked, and where each file it names lies.

    deltalake reads a table's log as it loads the table, in Rust, where no
    check runs. So the MCP server copies the log of a table on this machine,
    each file just after its check, into a `DeltaLogCopy`, and loads `table`
    from the copy: deltalake then reads the log the server read, and nothing
    else. Such a table names a file of its own in the copy, and `located`
    names it in `folder`, the table's own folder, where a scan opens it.

    Attributes:
        table (DeltaTable): The table, at the version checked.
        folder (Path | None): The folder of a table on this machine whose log
            `table` was loaded from a copy of, or None for a table deltalake
            loaded itself.
        copy (DeltaLogCopy | None): The copy, kept while the table is.
    """

    table: "DeltaTable"
    folder: Path | None = None
    copy: DeltaLogCopy | None = None

    def located(self, name: str) -> str:
        """Name the file a scan opens for one the table names, by path or by URI.

        deltalake names a file of the table by its path, but a deletion
        vector by URI, each from the table's URI, with every `%` escape kept.
        A file that lies elsewhere keeps its name.
        """
        if self.folder is None:
            return name
        uri = self.table.table_uri
        for start in (uri, uri.removeprefix("file:///" if sys.platform == "win32" else "file://")):
            if name.startswith(start):
                return os.path.join(self.folder, name[len(start) :])
        return name


_Z85: Final = (
    "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ.-:+=^!/*?&<>()[]{}@%$#"
)
"""The Z85 alphabet, in which a Delta Lake log writes a deletion vector's UUID."""

_VECTOR_PREFIX: Final = re.compile(r"[A-Za-z0-9]*")
"""The folder a deletion vector at a relative path may name: letters and digits, as Delta writers choose.

Delta Lake joins the folder to the table's URI as a URL, so a `/`, a `..`, or a
scheme in it would lead elsewhere."""


def _vector_uuid(text: str) -> uuid.UUID:
    """Decode the UUID a deletion vector's relative path ends with, from 20 characters of Z85."""
    value = bytearray()
    for start in range(0, len(text), 5):
        number = 0
        for character in text[start : start + 5]:
            number = number * 85 + _Z85.index(character)
        value += number.to_bytes(4, "big")
    return uuid.UUID(bytes=bytes(value))


def _vector_location(table_uri: str, vector: dict[str, Any]) -> str | None:
    """Name the file a deletion vector is stored in, as Delta Lake reads it, or None for one inline.

    A vector stored at its own path (`p`) names an absolute URI. One at a
    relative path (`u`) names a folder, then a UUID in its last 20 characters,
    and lies in the table's folder as `<folder>/deletion_vector_<uuid>.bin`.

    Raises:
        ConnectorError: If the vector is of an unknown kind, or its relative
            path names a folder of other characters than letters and digits.
    """
    kind, text = vector.get("storageType"), str(vector.get("pathOrInlineDv"))
    if kind == "i":
        return None
    if kind == "p":
        return text
    if kind != "u":
        raise ConnectorError("the log records a deletion vector of an unknown kind")
    folder, name = text[:-20], f"deletion_vector_{_vector_uuid(text[-20:])}.bin"
    if _VECTOR_PREFIX.fullmatch(folder) is None:
        raise ConnectorError(
            "the log records a deletion vector in a folder named with other characters "
            "than letters and digits"
        )
    return (
        f"{table_uri.rstrip('/')}/{folder}/{name}" if folder else f"{table_uri.rstrip('/')}/{name}"
    )


def _arrow() -> Any:
    """Import PyArrow, with the parts this module reads through, as a module of no known type.

    PyArrow ships no type stubs, so a checker would type every call into it as
    unknown.
    """
    for part in ("dataset", "fs", "parquet"):
        import_module(f"pyarrow.{part}")
    return import_module("pyarrow")


def _log_actions(store: Any, path: str) -> tuple[list[Any], list[Any]]:
    """Read the deletion vectors of the `add` actions, and the `sidecar` actions, that one log file records.

    Args:
        store (Any): The PyArrow file system that reads the file.
        path (str): The file, a commit or a checkpoint, as `store` names it.

    Returns:
        tuple[list[Any], list[Any]]: The vectors, and the sidecars, each None
            where an action records none.
    """
    arrow = _arrow()
    if path.endswith(".json"):
        with store.open_input_stream(path) as stream:
            text: str = stream.read().decode("utf-8")
        # A commit is JSON, one action to a line that ends at `\n` alone: a writer leaves a
        # character such as U+2028, which `splitlines` would also split at, unescaped in a value.
        actions: list[dict[str, Any]] = [
            json.loads(line) for line in text.split("\n") if line.strip()
        ]
        added: list[dict[str, Any]] = [action.get("add") or {} for action in actions]
        return (
            [action.get("deletionVector") for action in added],
            [action.get("sidecar") for action in actions],
        )
    if not path.endswith(".parquet"):
        return [], []
    schema = arrow.parquet.read_schema(path, filesystem=store)
    vectors: list[Any] = []
    index = schema.get_field_index("add")
    if index >= 0 and schema.field(index).type.get_field_index("deletionVector") >= 0:
        # The vectors alone, so a large checkpoint's statistics stay unread.
        read = arrow.parquet.read_table(path, filesystem=store, columns=["add.deletionVector"])
        vectors = read[0].to_pylist()
    sidecars: list[Any] = []
    if "sidecar" in schema.names:
        read = arrow.parquet.read_table(path, filesystem=store, columns=["sidecar"])
        sidecars = read[0].to_pylist()
    return vectors, sidecars


def delta_log_vectors(
    table_uri: str, storage_options: dict[str, str], files: Iterable[str]
) -> list[dict[str, Any]]:
    """Read each deletion vector a Delta Lake table's log records, and refuse a log that records a sidecar.

    deltalake reports which rows a vector deletes, but never where it read
    them. As it loads a table, it also reads each sidecar a checkpoint names,
    wherever the sidecar lies and whatever the table's protocol says, and
    reports none either. So this reads the log before deltalake does: the
    files of a log on this machine that the caller checked, and, for a table
    on another machine, each file in its log through deltalake's own storage,
    with `storage_options`. A vector a later commit removed counts too, so the
    vectors can name more files than a scan reads, but never fewer.

    Args:
        table_uri (str): The table, as its configuration names it.
        storage_options (dict[str, str]): The validated storage options.
        files (Iterable[str]): The files of the table's log on this machine,
            each a path the caller checked.

    Returns:
        list[dict[str, Any]]: Each vector an `add` action records.

    Raises:
        ConnectorError: If the log records a sidecar.
    """
    from deltalake.fs import DeltaStorageHandler

    arrow = _arrow()
    found: list[tuple[Any, str]] = [(arrow.fs.LocalFileSystem(), path) for path in files]
    if not delta_reads_here(table_uri):
        # deltalake's storage of a table on this machine can crash as it lists a folder,
        # so only a table elsewhere is read through it.
        store = arrow.fs.PyFileSystem(DeltaStorageHandler(table_uri, storage_options or None))
        selector = arrow.fs.FileSelector("_delta_log", allow_not_found=True, recursive=True)
        found += [(store, each.path) for each in store.get_file_info(selector)]
    vectors: list[dict[str, Any]] = []
    for store, path in found:
        added, sidecars = _log_actions(store, path)
        if any(sidecar is not None for sidecar in sidecars):
            raise ConnectorError(
                "the log records a checkpoint sidecar, a file this server does not check, "
                "so it reads none of the table"
            )
        vectors += [vector for vector in added if vector is not None]
    return vectors


def deletion_vector_files(table: "DeltaTable", vectors: list[dict[str, Any]]) -> Iterator[str]:
    """Name the file of each deletion vector that `delta_log_vectors` read from a table's log.

    A table whose protocol has no deletion vectors has none a scan reads.

    Args:
        table (DeltaTable): The table, at any version.
        vectors (list[dict[str, Any]]): The vectors its log records.

    Yields:
        str: Each vector's file, as a URI, or as a path on this machine.

    Raises:
        ConnectorError: If the log records a vector this cannot place.
    """
    if "deletionVectors" not in (table.protocol().reader_features or []):
        return
    for vector in vectors:
        location = _vector_location(table.table_uri, vector)
        if location is not None:
            yield location


def _deleted_rows(table: "DeltaTable") -> dict[str, list[int]]:
    """Map each data file a deletion vector covers to the rows it deletes, keyed as `file_uris` names it.

    deltalake names a file by URI, where `file_uris` names one on this machine
    by its path, so the `file:` scheme comes off, as Polars' own scan takes it.
    """
    if "deletionVectors" not in (table.protocol().reader_features or []):
        return {}
    vectors = pl.DataFrame(table.deletion_vectors())
    scheme = "file:///" if sys.platform == "win32" else "file://"
    return {
        str(path).removeprefix(scheme): [row for row, kept in enumerate(keep) if not kept]
        for path, keep in zip(vectors["filepath"], vectors["selection_vector"], strict=True)
    }


def _checked_delta_scan(
    checked: CheckedDeltaTable, check: Callable[[str, bool], None], storage_options: dict[str, str]
) -> pl.LazyFrame:
    """Scan a Delta Lake table's data files through a file system that checks each just before it opens it.

    Polars' own scan reads the data files in Rust, where no check can run. So
    this builds the PyArrow fragments deltalake's `to_pyarrow_dataset` builds,
    one for each file the table's version lists, and hands their reads to
    Polars. deltalake refuses that dataset for a table with deletion vectors,
    so this reads the rows each vector deletes once, right after the listing
    checked the vector's file, and drops them from the file's rows as Polars'
    scan does. Polars checks the table's protocol first, and refuses a table
    it cannot read.

    Before 2.2, Polars reads a partition's value from the file's folder, where
    deltalake reads `''` in a text column as null. So under such a Polars, a
    file in a folder such as `k=` has its null values of `k` read as `''`, as
    Polars reads them. From 2.2, Polars reads null there too.

    A table on this machine, under any scheme deltalake reads from its disk,
    has each file opened here, at the path that `check` gets: the one
    `file_uris` names, or the path of the URI it names, in the table's own
    folder where the table was loaded from a copy of its log. One in an object
    store has each file opened through deltalake's own storage, which reaches
    only the table's host, and `check` gets the file's URI.

    Args:
        checked (CheckedDeltaTable): The table, at the version that the
            listing checked.
        check (Callable[[str, bool], None]): Raises to refuse a file.
        storage_options (dict[str, str]): The validated storage options.

    Returns:
        pl.LazyFrame: The table's rows, in the order of its files.

    Raises:
        ConnectorError: If the files the table lists and the fragments it
            builds do not pair up.
    """
    from deltalake.fs import DeltaStorageHandler

    table = checked.table
    arrow = _arrow()
    # deltalake's handler returns PyArrow files, of no known type.
    handler: Any = DeltaStorageHandler

    class CheckedDeltaFiles(handler):  # type: ignore[misc]  # mypy cannot check a subclass of Any.
        """Open only the data files a table's version lists, each checked just before it opens."""

        def __init__(self, files: dict[str, str]) -> None:
            handler.__init__(self, table.table_uri, storage_options or None)
            self.files = files
            self.here = urlsplit(table.table_uri).scheme in _DELTA_LOCAL_SCHEMES

        def open_input_file(self, path: str) -> Any:
            """Check the file a fragment names, then open it."""
            # A path the version does not list raises a KeyError, and opens nothing.
            location = self.files[path]
            if not self.here:
                check(location, True)
                return handler.open_input_file(self, path)
            # `file_uris` names a file of a `file:` table by its path, and one of an
            # `fs:` or `opendal+fs:` table by a URI, whose path deltalake would open.
            parts = urlsplit(location)
            if parts.scheme in _DELTA_LOCAL_SCHEMES:
                location = url2pathname(parts.path)
            check(location, False)
            return arrow.fs.LocalFileSystem().open_input_file(location)

        open_input_stream = open_input_file

    # Polars refuses a protocol it cannot read, as `veridelta run` does.
    pl.scan_delta(table).collect_schema()
    schema = arrow.schema(table.schema().to_arrow())
    # deltalake's own fragments, which its `to_pyarrow_dataset` builds the same way.
    fragments = table._table.dataset_partitions(schema)  # pyright: ignore[reportPrivateUsage] - deltalake offers no public way to them.
    pairs = list(zip(table.file_uris(), fragments, strict=True))
    if any(not uri.replace("\\", "/").endswith(f"/{path}") for uri, (path, _) in pairs):
        raise ConnectorError(
            "The files a Delta Lake table lists do not pair up with the fragments it builds, "
            "so this server reads none of them."
        )
    files = arrow.fs.PyFileSystem(
        CheckedDeltaFiles({path: checked.located(uri) for uri, (path, _) in pairs})
    )
    form = arrow.dataset.ParquetFileFormat(
        default_fragment_scan_options=arrow.dataset.ParquetFragmentScanOptions(pre_buffer=True)
    )

    def scan(fragments: list[Any]) -> pl.LazyFrame:
        dataset = arrow.dataset.FileSystemDataset(fragments, schema, form, files)
        return pl.scan_pyarrow_dataset(dataset)  # pyright: ignore[reportUnknownMemberType] - Polars types the dataset as PyArrow's, which ships no stubs.

    deleted = _deleted_rows(table)
    texts = [
        field.name
        for field in table.schema().fields
        if _POLARS_READS_PARTITION_FOLDERS
        and field.name in table.metadata().partition_columns
        and getattr(field.type, "type", None) == "string"
    ]
    names: list[str] = schema.names
    # Longer than every column's name, so it is none of them.
    row = max(names, key=len, default="") + "_row"
    frames: list[pl.LazyFrame] = []
    run: list[Any] = []
    for uri, (path, partition) in pairs:
        fragment = form.make_fragment(path, filesystem=files, partition_expression=partition)
        blank = [name for name in texts if f"{name}=" in path.split("/")[:-1]]
        if uri not in deleted and not blank:
            run.append(fragment)
            continue
        # A file no vector covers deletes no row.
        dropped = pl.Series(deleted.get(uri, []), dtype=pl.get_index_type())
        kept = scan([fragment]).with_row_index(row).filter(~pl.col(row).is_in(dropped)).drop(row)
        frames += [scan(run), kept.with_columns(pl.col(name).fill_null("") for name in blank)]
        run = []
    return pl.concat([*frames, scan(run)])


class DeltaLakeConnector(ReaderConnector):
    """Delta Lake scanner backed by `pl.scan_delta`.

    `connect()` opens a lazy scan of `DeltaLakeConfig.table_uri`, pinned to
    `version` when one is set, and `lazyframe()` hands that scan to the local
    engine. No SQL is involved: the comparison runs in Polars. Requires the
    `delta` extra (`uv add 'veridelta[delta]'`).
    """

    _unconnected = _UNCONNECTED

    def __init__(self, config: DeltaLakeConfig) -> None:
        """Initialize the connector with validated Delta Lake settings.

        Args:
            config (DeltaLakeConfig): Frozen table URI and optional version.
        """
        self._config = config

    def connect(self) -> None:
        """Open a lazy `pl.scan_delta` of the configured table and read its log.

        Inside `checking_table_files`, the table's files are listed and
        checked, and the scan reads the version they were listed from, each
        data file checked again just before it is opened.

        Raises:
            ConnectorError: If the `deltalake` extra is missing, or the table
                or version cannot be read.
            VerideltaError: Inside `checking_table_files`, if the listing
                refuses a file of the table.
        """
        storage_options = self._config.storage_options or None
        listing, check = _delta_listing.get(), _file_check.get()
        try:
            if listing is None or check is None:
                frame = pl.scan_delta(
                    self._config.table_uri,
                    version=self._config.version,
                    storage_options=storage_options,
                )
            else:
                frame = _checked_delta_scan(
                    listing(self._config), check, self._config.storage_options
                )
            # Polars defers the scan, so read the log now: a missing table or
            # version then fails here, named, instead of partway through a run.
            frame.collect_schema()
        except ImportError as exc:
            raise ConnectorError(_DELTA_EXTRA) from exc
        except VerideltaError:
            # A refusal of a file the table lists, which names the file itself.
            raise
        except Exception as exc:
            where = shown_location(self._config.table_uri)
            logger.warning("Delta Lake scan of %s failed", where)
            # deltalake and Polars can quote a value from the table's files. The error is
            # not chained: a traceback would print the driver's message with a link's query.
            raise ConnectorError(
                f"Delta Lake scan of '{where}' failed: "
                f"{driver_text(str(exc), self._config.table_uri)}",
                quotes_data=True,
            ) from None
        self._frame = frame
        logger.info(
            "Opened Delta Lake scan of %s (version=%s)",
            shown_location(self._config.table_uri),
            "latest" if self._config.version is None else self._config.version,
        )


def _metadata_location(table_uri: str, io: "FileIO") -> str:
    """Name the metadata file of a table, from its folder's version hint when it is a folder.

    This follows PyIceberg's `StaticTable.from_metadata`.

    Args:
        table_uri (str): The table's metadata file or folder.
        io (FileIO): Reads the table's files.

    Returns:
        str: The location of the table's current metadata file.
    """
    if table_uri.endswith(".metadata.json"):
        return table_uri
    folder = os.path.join(table_uri, "metadata")
    with io.new_input(os.path.join(folder, "version-hint.text")).open() as stream:
        hint = stream.read().decode("utf-8")
    if hint.endswith(".metadata.json"):
        return os.path.join(folder, hint)
    if hint.isnumeric():
        return os.path.join(folder, f"v{hint}.metadata.json")
    return os.path.join(folder, f"{hint}.metadata.json")


def _static_table(table_uri: str, storage_options: dict[str, str]) -> "StaticTable":
    """Load an Iceberg table from its metadata, with a FileIO built from `storage_options` alone.

    PyIceberg's `StaticTable.from_metadata`, and Polars when given a path,
    build the table's FileIO from its metadata properties too, and import the
    class a `py-io-impl` property names. Whoever writes a table writes those
    properties. So this FileIO reads `storage_options` only, which the model
    has already refused any key in that names a class, and the table keeps no
    such property for a later reader to import. Inside
    `checking_table_files`, the FileIO checks each file before it opens it.

    Args:
        table_uri (str): The table's metadata file or folder.
        storage_options (dict[str, str]): The validated storage options.

    Returns:
        StaticTable: The table, to hand to `pl.scan_iceberg`.
    """
    from pyiceberg.catalog.noop import NoopCatalog
    from pyiceberg.io import load_file_io
    from pyiceberg.serializers import FromInputFile
    from pyiceberg.table import StaticTable

    check = _file_check.get()
    io = (
        load_file_io(dict(storage_options), location=table_uri)
        if check is None
        else checked_file_io(dict(storage_options), check)
    )
    location = _metadata_location(table_uri, io)
    metadata = FromInputFile.table_metadata(io.new_input(location))
    properties = {
        key: value for key, value in metadata.properties.items() if not names_a_pyiceberg_class(key)
    }
    return StaticTable(
        identifier=("static-table", location),
        metadata_location=location,
        metadata=metadata.model_copy(update={"properties": properties}),
        io=io,
        catalog=NoopCatalog("static-table"),
    )


class IcebergConnector(ReaderConnector):
    """Apache Iceberg scanner backed by `pl.scan_iceberg`.

    `connect()` loads the metadata of `IcebergConfig.table_uri` itself, with a
    FileIO built from `storage_options` alone, and opens a lazy scan of that
    table, pinned to `snapshot_id` when one is set. `lazyframe()` hands that
    scan to the local engine. As with Delta Lake, the comparison runs in
    Polars. Requires the `iceberg` extra (`uv add 'veridelta[iceberg]'`).
    """

    _unconnected = _UNCONNECTED

    def __init__(self, config: IcebergConfig) -> None:
        """Initialize the connector with validated Iceberg settings.

        Args:
            config (IcebergConfig): Frozen table URI and storage options.
        """
        self._config = config

    def connect(self) -> None:
        """Read the configured table's metadata and open a lazy `pl.scan_iceberg` of it.

        Raises:
            ConnectorError: If the `pyiceberg` extra is missing, or the table
                or snapshot cannot be read.
        """
        try:
            frame = pl.scan_iceberg(
                _static_table(self._config.table_uri, self._config.storage_options),
                snapshot_id=self._config.snapshot_id,
                storage_options=self._config.storage_options or None,
                # PyIceberg then plans the scan and reads every file, through
                # the table's FileIO, where Polars would read them itself.
                reader_override=None if _file_check.get() is None else "pyiceberg",
            )
            # Polars looks a snapshot up only to read rows, so time travel reads
            # one now: a missing snapshot then fails here, named, instead of
            # partway through a run.
            if self._config.snapshot_id is None:
                frame.collect_schema()
            else:
                frame.head(1).collect()
        except ImportError as exc:
            raise ConnectorError(_ICEBERG_EXTRA) from exc
        except Exception as exc:
            where = shown_location(self._config.table_uri)
            logger.warning("Iceberg scan of %s failed", where)
            # PyIceberg and Polars can quote a value from the table's files, where a
            # refusal of a file in Veridelta's words quotes none. The error is not
            # chained: a traceback would print the driver's message with a link's query.
            raise ConnectorError(
                f"Iceberg scan of '{where}' failed: "
                f"{driver_text(str(exc), self._config.table_uri)}",
                quotes_data=may_quote_data(exc),
            ) from None
        self._frame = frame
        logger.info(
            "Opened Iceberg scan of %s (snapshot_id=%s)",
            shown_location(self._config.table_uri),
            "latest" if self._config.snapshot_id is None else self._config.snapshot_id,
        )
