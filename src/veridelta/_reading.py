# Copyright 2026 The Veridelta Contributors
# SPDX-License-Identifier: Apache-2.0

"""Read one side of a comparison into a lazy frame: a file, a lakehouse table, or a database.

`LoaderFactory` picks the loader for a file format, or the connector for a source
that names one. `veridelta.engine` re-exports the loaders as public API.
"""

import codecs
import difflib
import inspect
import logging
import os
import re
from abc import ABC, abstractmethod
from collections.abc import Callable, Generator, Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from pathlib import Path
from typing import Any, ClassVar, Final, cast

import polars as pl

from veridelta._csv_types import column_types, given_types
from veridelta._resolution import CAST_TARGETS, quoted_list
from veridelta.connectors.base import (
    ReaderConnector,
    driver_text,
    optional_module,
    shown_location,
)
from veridelta.connectors.database import DatabaseConnector
from veridelta.connectors.duckdb import DuckDBConnector
from veridelta.connectors.lakehouse import DeltaLakeConnector, IcebergConnector
from veridelta.exceptions import ConfigError, ConfigLocation, ConnectorError, missing_extra
from veridelta.models import (
    DatabaseConfig,
    DeltaLakeConfig,
    DuckDBConfig,
    IcebergConfig,
    SourceConfig,
    SourceRef,
    infer_format,
)

# Named for the module the loaders lived in. `--verbose` prints the name, and the
# 0.14.4 changelog promised it, so it stays `veridelta.engine` wherever they live.
logger = logging.getLogger("veridelta.engine")


_FILES_NAMED: Final = 10
"""The most data files a missing file's error names from its folder."""

NamesCheck = Callable[[SourceConfig, pl.LazyFrame], None]
"""Raises to refuse a file side, given its configuration and the frame its loader returned."""

_names_check: ContextVar[NamesCheck | None] = ContextVar("veridelta_file_names_check", default=None)
"""What each file side's column names are held to as it loads, or None for no check."""


@contextmanager
def checking_file_names(check: NamesCheck) -> Generator[None]:
    """Check each file side that `LoaderFactory` loads inside the block, as it loads.

    A file's loader takes its column names from the file: a CSV file's first
    line, a sheet's first row, or the keys of a JSON file. The check runs on
    the frame a caller is about to get, before any name of it is returned, so
    a caller that may not show a value from the data can refuse a file whose
    names may hold one. The MCP server opens every side inside this block.

    Args:
        check (NamesCheck): Raises to refuse a side, given its configuration
            and the frame its loader returned.

    Yields:
        None: Control, for the loads to run inside the block.
    """
    token = _names_check.set(check)
    try:
        yield
    finally:
        _names_check.reset(token)


def _files_beside(path: str) -> str:
    """Name the data files in the folder a missing local file was looked for in.

    A misspelled or renamed path is the usual cause, and an agent that cannot list
    a folder learns the right name from the error alone. A file counts when its
    suffix names a format and its name does not start with a dot. Only names are
    read, never a file's content, and a cloud path is not listed.

    Args:
        path (str): The path the configuration gave.

    Returns:
        str: A sentence to append, starting with a space, or nothing for a cloud
            path or a folder that cannot be read.
    """
    if "://" in path:
        return ""
    try:
        # `os.path.expanduser` on the text as written, as the readers expand it. `Path` drops a
        # leading `./` first, so it would list the home folder for `./~/x`.
        with os.scandir(Path(os.path.expanduser(path)).parent) as entries:
            names = sorted(
                entry.name
                for entry in entries
                if not entry.name.startswith(".") and infer_format(entry.name)
            )
    except OSError:
        return ""
    if not names:
        return " Its folder holds no file whose suffix names a format."
    shown = names[:_FILES_NAMED]
    if len(names) > len(shown):
        listed = f"{', '.join(repr(name) for name in shown)}, and {len(names) - len(shown)} more"
    else:
        listed = quoted_list(shown)
    return f" Its folder holds {listed}."


def _with_the_suffix_format(config: SourceConfig, detail: str) -> str:
    """Add the format the path's suffix names to a failed read's detail, when it differs.

    A file whose `format` disagrees with its suffix fails with the reader's own
    words, such as a missing Parquet footer, which do not say what to change.

    Args:
        config (SourceConfig): The file the read failed on.
        detail (str): The reader's message.

    Returns:
        str: The detail, with the fix added when the suffix names another format.
    """
    named = infer_format(config.path)
    if named is None or named == config.format:
        return detail
    return (
        f"{detail.rstrip().rstrip('.')}. The path's suffix names {named}. "
        f"Set format to {named}, or leave format out."
    )


fastexcel = optional_module("fastexcel")
"""Presence probe for the `excel` extra. Polars imports this itself, but only
at call time, so checking here turns a bare ImportError into an install hint."""


_TYPE_OPTIONS: Final = ("schema", "schema_overrides")
"""The reader options that give columns a type, which YAML can only name."""

_OTHER_NAMES: Final = {
    "delimiter": "separator",
    "sep": "separator",
    "dtypes": "schema_overrides",
    "dtype": "schema_overrides",
    "header": "has_header",
    "na_values": "null_values",
    "nrows": "n_rows",
    "skiprows": "skip_rows",
    "quotechar": "quote_char",
    "sheet": "sheet_name",
}
"""What another reader, or an older Polars, calls an option, and the name Polars gives it now.

It only words a hint. The options a reader takes come from its own signature.
"""

_CSV_TYPING: Final = frozenset({"infer_schema", "infer_schema_length", "schema_overrides"})
"""The CSV reader options that `CSVLoader` reads itself, in place of handing them to Polars."""

_POLARS_ENCODINGS: Final = ("utf8", "utf8-lossy")
"""The values of a CSV file's `encoding` that Polars' lazy reader takes."""

_PAST_SCHEMA: Final = (
    "got non-null value for NULL-typed column",
    "extra field in struct data",
    "error deserializing value",
)
"""How Polars opens its message for a JSON record that a schema read from earlier ones cannot hold."""

_UNPARSED: Final = re.compile(
    r"could not parse .* as dtype `(?P<dtype>[^`]+)` "
    r"at column '(?P<column>.*)' \(column number (?P<place>\d+)\)",
    re.DOTALL,
)
"""Polars' message for a CSV value that does not fit its column's type, which quotes the value."""


def _unparsed(
    config: SourceConfig, found: re.Match[str], dtype: pl.DataType | None = None
) -> ConnectorError:
    """Build the error for a CSV value Polars could not parse, with the value left out.

    Text fails to parse only where its quotes break CSV's rules. Any other
    type fails on a value the type cannot hold, and a column has such a type
    only where the reader options gave it one.

    Args:
        config (SourceConfig): The file side.
        found (re.Match[str]): Polars' message, as `_UNPARSED` matched it.
        dtype (pl.DataType | None): The column's type, when the caller holds the scan.

    Returns:
        ConnectorError: The error, which names the column and so sets `quotes_data`.
    """
    where = (
        f"Column '{found['column']}' (column {found['place']}) of the csv file "
        f"'{shown_location(config.path)}'"
    )
    if found["dtype"] == "str":
        return ConnectorError(
            f"{where} holds a field whose quotes break the rules of CSV: a field that opens "
            "with a quote character ends with one, and a quote inside it is written twice. "
            "Correct the field in the file. If the file's quotes are plain characters, set "
            "quote_char to null in the file's options, and if its fields are separated by "
            "another character than a comma, set separator.",
            quotes_data=True,
        )
    return ConnectorError(
        f"{where} holds a value that does not read as {dtype or found['dtype']}, the type its "
        "reader options give it: through schema or schema_overrides, or from the first rows "
        "that infer_schema_length names. In the file's options, give the column a type that "
        "every value fits, such as String under schema_overrides, or remove "
        "infer_schema_length, so that the whole file decides each column's type.",
        quotes_data=True,
    )


def _named_type(option: str, written: object) -> object:
    """Resolve a type that a reader option names as `cast_to` names it, such as `String`."""
    if not isinstance(written, str):
        return written
    dtype = cast("Mapping[str, pl.DataType]", CAST_TARGETS).get(written)
    if dtype is None:
        raise ConfigError(
            f"The reader option '{option}' names the type '{written}', which is none it "
            f"takes. A type is one of {quoted_list(sorted(CAST_TARGETS))}."
        )
    return dtype


def _reader_options(config: SourceConfig) -> dict[str, Any]:
    """Return a file's reader options as Polars takes them.

    A configuration file cannot hold a Polars type, so `schema` and
    `schema_overrides` name each type as `cast_to` does, and the name is
    resolved here. A type that is not text, as the Python API passes it, stays.

    Args:
        config (SourceConfig): The file side.

    Returns:
        dict[str, Any]: A copy of the options, with each named type resolved.

    Raises:
        ConfigError: If a type's name is none `cast_to` takes.
    """
    options = dict(config.options)
    for option in _TYPE_OPTIONS:
        given: object = options.get(option)
        if isinstance(given, Mapping):
            columns = cast("Mapping[object, object]", given)
            options[option] = {
                column: _named_type(option, written) for column, written in columns.items()
            }
        elif isinstance(given, list | tuple):
            listed = cast("Sequence[object]", given)
            options[option] = [_named_type(option, written) for written in listed]
    return options


def _read_through(config: SourceConfig, frame: pl.LazyFrame) -> None:
    """Read every row of a file once, so a value its column's type cannot hold fails here.

    A scan parses nothing until the comparison collects it, where a failure
    would reach the user as Polars words it. A file whose types the whole file
    decided needs no such pass. One read under `schema`, `schema_overrides`,
    `infer_schema: false`, or `infer_schema_length` does.

    Args:
        config (SourceConfig): The file side.
        frame (pl.LazyFrame): The scan a comparison would read.

    Raises:
        ConnectorError: If a CSV value does not fit the type its column was
            given. The message names the column and never the value.
    """
    try:
        frame.select(pl.all().count()).collect()
    except pl.exceptions.ComputeError as exc:
        found = _UNPARSED.search(str(exc))
        if found is None:
            raise
        dtype = frame.collect_schema().get(found["column"])
        raise _unparsed(config, found, dtype) from None


class BaseLoader(ABC):
    """Base class for the file loaders, each turning a `SourceConfig` into a LazyFrame.

    Each file format has a subclass registered in `LoaderFactory._loaders`, keyed by
    its `SourceType`. A loader prefers a Polars `scan_*` reader, so the comparison
    stays lazy end to end; the eager loaders say why in their own docstrings.
    `SourceConfig.options` reach the reader the loader names, so any keyword that
    Polars function accepts is valid, and any other is refused by name. A loader
    changes a reader's default only where the default can hide a value, and says
    so in its own docstring.
    """

    @staticmethod
    @abstractmethod
    def reader() -> Callable[..., Any]:
        """Return the Polars function this loader hands its options to."""

    def option_names(self) -> frozenset[str]:
        """Name the options this loader's reader takes, from the reader's own signature.

        Returns:
            frozenset[str]: Every keyword of the installed Polars' reader, but the
                source itself and the private ones.
        """
        keywords = list(inspect.signature(self.reader()).parameters)[1:]
        return frozenset(name for name in keywords if not name.startswith("_"))

    @abstractmethod
    def load(self, config: SourceConfig) -> pl.LazyFrame:
        """Load a source into a LazyFrame.

        Args:
            config (SourceConfig): Path, format, and reader options.

        Returns:
            pl.LazyFrame: The unevaluated rows.
        """


class CSVLoader(BaseLoader):
    """Streaming CSV loader over `pl.scan_csv`, which decides each column's type itself.

    Polars infers a CSV column's type from its first 100 rows and reads `007`
    as the number 7, so text that tells two values apart is gone before they
    are compared. This loader reads the whole file as text once, and a column
    is a number or a boolean only when no value in it would lose text by that,
    as `veridelta._csv_types` decides. The scan it returns names every type, so
    the comparison infers nothing and stays lazy.

    The reader options still say how the file is read. `infer_schema: false`
    reads every column as text, `schema` gives every type, `schema_overrides`
    gives some, and `infer_schema_length` types the columns from that many
    rows in place of the whole file. A type is a Polars type, or the name
    `cast_to` gives it, such as `String`. Under any of them the file is read
    through once more, so a value its type cannot hold fails as the file loads.

    With an `encoding` other than Polars' own `utf8` and `utf8-lossy`, such as
    `windows-1252`, the loader is eager: it reads the file whole, decodes it,
    and scans the result in memory, since Polars' lazy reader takes only UTF-8.
    Such a file is one file on this machine.
    """

    @staticmethod
    def reader() -> Callable[..., Any]:
        """Return `pl.scan_csv`."""
        return pl.scan_csv

    def load(self, config: SourceConfig) -> pl.LazyFrame:
        """Scan a CSV file, with each column's type decided over the whole file.

        Args:
            config (SourceConfig): Source configuration, whose options go to `pl.scan_csv`.

        Returns:
            pl.LazyFrame: The unevaluated rows.

        Raises:
            ConfigError: If `encoding` names no text encoding, or names one for
                a file that is not on this machine.
            ConnectorError: If the file does not decode as its `encoding`, or a
                value does not fit the type the options give its column.
        """
        options = _reader_options(config)
        source = _csv_source(config, options)
        if options.get("infer_schema") is False or "schema" in options:
            frame = pl.scan_csv(source, **options)
            _refuse_undecoded_names(config, options, frame.collect_schema().names())
            _read_through(config, frame)
            return frame
        plain = {name: value for name, value in options.items() if name not in _CSV_TYPING}
        text = pl.scan_csv(source, **plain, infer_schema=False)
        names = text.collect_schema().names()
        _refuse_undecoded_names(config, options, names)
        added = (options.get("row_index_name"), options.get("include_file_paths"))
        held = [name for name in names if name not in added]
        given = given_types(options.get("schema_overrides"), held)
        length = options.get("infer_schema_length")
        decided = column_types(
            text if length is None else text.head(length),
            [name for name in held if name not in given],
            comma=bool(options.get("decimal_comma")),
        )
        types = {**decided.types, **given}
        if decided.kept_as_text:
            logger.info(
                "Read %s of the csv file '%s' as text: as a number, a value would lose a "
                "leading zero, a plus sign, or digits",
                quoted_list(decided.kept_as_text),
                shown_location(config.path),
            )
        if options.get("try_parse_dates"):
            # Polars alone tells a date from other text, so it reads the file once more, with
            # every other column's type given. A column of numbers kept as text stays text.
            settled = {
                name: dtype
                for name, dtype in types.items()
                if name in given or name in decided.kept_as_text or dtype != pl.String
            }
            dated = pl.scan_csv(
                source, **plain, infer_schema_length=length, schema_overrides=settled
            ).collect_schema()
            types.update((name, dtype) for name, dtype in dated.items() if dtype.is_temporal())
        frame = pl.scan_csv(source, **plain, infer_schema=False, schema_overrides=types)
        if given or length is not None:
            _read_through(config, frame)
        return frame


def _csv_source(config: SourceConfig, options: dict[str, Any]) -> str | bytes:
    """Return what `pl.scan_csv` reads for a file: its path, or its text decoded into UTF-8.

    Polars' lazy reader takes UTF-8 alone. For any other `encoding`, the file
    is read whole and decoded here, and the option is taken out of `options`.

    Args:
        config (SourceConfig): The file side.
        options (dict[str, Any]): Its reader options, which lose `encoding`
            when the file is decoded here.

    Returns:
        str | bytes: The path, or the file's text as UTF-8.

    Raises:
        ConfigError: If `encoding` names no text encoding, or the path is not
            one on this machine.
        ConnectorError: If the file does not decode as the encoding.
    """
    encoding = options.get("encoding")
    if encoding is None or encoding in _POLARS_ENCODINGS:
        return config.path
    del options["encoding"]
    unknown = ConfigError(
        f"The csv reader option 'encoding' names '{encoding}', which is no text encoding "
        "Python knows. Name one such as utf8, windows-1252, or latin-1."
    )
    try:
        codec = codecs.lookup(encoding)
    except LookupError:
        raise unknown from None
    if codec.name == "utf-8":
        return config.path
    shown = shown_location(config.path)
    if "://" in config.path:
        raise ConfigError(
            f"The csv file '{shown}' sets encoding to {encoding}, and a file in another "
            "encoding than UTF-8 is read whole from this machine. Copy the file here, or "
            "convert it to UTF-8 where it is."
        )
    data = Path(os.path.expanduser(config.path)).read_bytes()
    try:
        return data.decode(encoding).encode("utf-8")
    except LookupError:
        raise unknown from None
    except UnicodeDecodeError as exc:
        raise ConnectorError(
            f"The csv file '{shown}' does not decode as {encoding}: the byte at offset "
            f"{exc.start} is no text in that encoding. Set encoding, in the file's options, "
            "to the encoding the file was written in."
        ) from None


def _not_utf8(config: SourceConfig) -> ConnectorError:
    """Build the error for a file read as CSV that is not UTF-8, naming the settings that read it.

    A file in another format, read as CSV because its suffix names none, fails
    the same way, so the message names `format` first when the user did not set it.
    """
    other_format = (
        ""
        if "format" in config.model_fields_set
        else " If it is no CSV file, set format to the format it holds."
    )
    return ConnectorError(
        f"The file {_describe_source(config)}, is not UTF-8 text, which a CSV file is read "
        f"as.{other_format} For a CSV file in another encoding, set encoding in the file's "
        "options to the one it was written in, such as encoding: windows-1252 for an export "
        "from Excel on Windows, or convert the file to UTF-8, as iconv -f WINDOWS-1252 -t "
        "UTF-8 does."
    )


def _refuse_undecoded_names(
    config: SourceConfig, options: Mapping[str, Any], names: Sequence[str]
) -> None:
    """Refuse a CSV file whose header is not UTF-8, which Polars reads with no error.

    Polars writes U+FFFD for each byte of a header that is not UTF-8, so a
    column named `Größe` in Windows-1252 would be compared under another name.
    """
    if options.get("encoding") != "utf8-lossy" and any("\ufffd" in name for name in names):
        raise _not_utf8(config)


class ParquetLoader(BaseLoader):
    """Streaming Parquet loader over `pl.scan_parquet`.

    Accepts whatever path or glob the Polars scanner accepts. Because the scan
    stays lazy, columns dropped by `ignore` rules are never read from disk.
    """

    @staticmethod
    def reader() -> Callable[..., Any]:
        """Return `pl.scan_parquet`."""
        return pl.scan_parquet

    def load(self, config: SourceConfig) -> pl.LazyFrame:
        """Scan a Parquet file.

        Args:
            config (SourceConfig): Source configuration, whose options go to `pl.scan_parquet`.

        Returns:
            pl.LazyFrame: The unevaluated rows.
        """
        return pl.scan_parquet(config.path, **config.options)


class NDJSONLoader(BaseLoader):
    """Streaming loader for newline-delimited JSON over `pl.scan_ndjson`.

    One record per line is the JSON shape Polars can read incrementally, so
    this is the format to prefer over `json` for large exports.

    Polars takes a file's fields and types from its first 100 lines, and drops
    a field that first appears later without a word. This loader reads the
    schema from the whole file once and hands it to the scan, so no field is
    dropped and the comparison infers nothing. `infer_schema_length` and
    `schema` are the user's to set: under either, Polars reads the schema as
    they say, and the file is read through once, so a line the schema cannot
    hold fails as the file loads.
    """

    @staticmethod
    def reader() -> Callable[..., Any]:
        """Return `pl.scan_ndjson`."""
        return pl.scan_ndjson

    def load(self, config: SourceConfig) -> pl.LazyFrame:
        """Scan a newline-delimited JSON file, with its schema read from every line.

        Args:
            config (SourceConfig): Source configuration, whose options go to `pl.scan_ndjson`.

        Returns:
            pl.LazyFrame: The unevaluated rows.
        """
        options = _reader_options(config)
        if "schema" in options or "infer_schema_length" in options:
            frame = pl.scan_ndjson(config.path, **options)
            _read_through(config, frame)
            return frame
        whole = pl.scan_ndjson(config.path, **options, infer_schema_length=None).collect_schema()
        added = (options.get("row_index_name"), options.get("include_file_paths"))
        schema = {name: dtype for name, dtype in whole.items() if name not in added}
        rest = {name: value for name, value in options.items() if name != "schema_overrides"}
        return pl.scan_ndjson(config.path, **rest, schema=schema)


class ArrowLoader(BaseLoader):
    """Streaming loader for Arrow IPC (Feather v2) files over `pl.scan_ipc`.

    IPC files carry their schema, so no type inference runs and the dtypes the
    engine compares are exactly the ones the writer stored.
    """

    @staticmethod
    def reader() -> Callable[..., Any]:
        """Return `pl.scan_ipc`."""
        return pl.scan_ipc

    def load(self, config: SourceConfig) -> pl.LazyFrame:
        """Scan an Arrow IPC file.

        Args:
            config (SourceConfig): Source configuration, whose options go to `pl.scan_ipc`.

        Returns:
            pl.LazyFrame: The unevaluated rows.
        """
        return pl.scan_ipc(config.path, **config.options)


class AvroLoader(BaseLoader):
    """Loader for Avro object container files, read eagerly with `pl.read_avro`.

    Polars has no lazy Avro reader, so the file is read whole and wrapped, like
    JSON and Excel. Avro carries its schema, so the dtypes compared are the
    writer's, with no inference. The reader takes a local path only.
    """

    @staticmethod
    def reader() -> Callable[..., Any]:
        """Return `pl.read_avro`."""
        return pl.read_avro

    def load(self, config: SourceConfig) -> pl.LazyFrame:
        """Read an Avro file.

        Args:
            config (SourceConfig): Source configuration, whose `columns` and `n_rows`
                options go to `pl.read_avro`.

        Returns:
            pl.LazyFrame: A lazy wrapper over the rows read.
        """
        return pl.read_avro(config.path, **config.options).lazy()


class JSONLoader(BaseLoader):
    """Loader for a JSON file holding one array of records.

    Polars has no lazy JSON reader: a JSON array cannot be parsed incrementally the
    way newline-delimited records can. The file is read whole and wrapped. Prefer
    `ndjson` for large files. The schema comes from every record, where Polars
    alone reads the first 100, unless `infer_schema_length` says otherwise.
    """

    @staticmethod
    def reader() -> Callable[..., Any]:
        """Return `pl.read_json`."""
        return pl.read_json

    def load(self, config: SourceConfig) -> pl.LazyFrame:
        """Read a JSON file.

        Args:
            config (SourceConfig): Source configuration, whose options go to `pl.read_json`.

        Returns:
            pl.LazyFrame: A lazy wrapper over the rows read.
        """
        options = {"infer_schema_length": None, **_reader_options(config)}
        return pl.read_json(config.path, **options).lazy()


class ExcelLoader(BaseLoader):
    """Loader for Excel workbooks, backed by the optional `excel` extra.

    Like JSON, this is eager: a spreadsheet is a random-access container with
    no streaming reader. Each column's type comes from every row of the sheet.
    Polars alone reads the first 100, and a later cell that does not fit the
    type comes back empty, with no error, so `SourceConfig` refuses an
    `infer_schema_length` on a workbook.
    """

    @staticmethod
    def reader() -> Callable[..., Any]:
        """Return `pl.read_excel`."""
        return pl.read_excel

    def load(self, config: SourceConfig) -> pl.LazyFrame:
        """Read one worksheet.

        Args:
            config (SourceConfig): Source configuration, whose options go to
                `pl.read_excel`, such as `sheet_name`.

        Returns:
            pl.LazyFrame: A lazy wrapper over the rows read.

        Raises:
            ConfigError: If the `excel` extra is missing, or the options select more
                than one worksheet.
        """
        if fastexcel is None:
            raise ConfigError(missing_extra("excel", "Reading an Excel file"))
        options: dict[str, Any] = {"infer_schema_length": None, **_reader_options(config)}
        loaded = pl.read_excel(  # pyright: ignore[reportUnknownVariableType] - untyped **options
            config.path, **options
        )
        if not isinstance(loaded, pl.DataFrame):
            raise ConfigError(
                f"Excel source '{shown_location(config.path)}' resolved to multiple worksheets. "
                "Name exactly one with the 'sheet_name' or 'sheet_id' option."
            )
        return loaded.lazy()


def _describe_source(config: SourceRef) -> str:
    """Name a side by the settings the user wrote, and never by a credential.

    Args:
        config (SourceRef): The side's configuration.

    Returns:
        str: The file and the format it was read as, or the table, query, or
            table URI under the `type` the user wrote.
    """
    if isinstance(config, SourceConfig):
        described = f"`{shown_location(config.path)}` read as {config.format}"
        if "format" in config.model_fields_set:
            return described
        return f"{described} since `format` is not set"
    if isinstance(config, (DeltaLakeConfig, IcebergConfig)):
        return f"the `{config.type}` source `{shown_location(config.table_uri)}`"
    if config.table is not None:
        return f"the `{config.type}` table `{config.table}`"
    return f"the `{config.type}` query"


def describe_sides(source: SourceRef, target: SourceRef) -> dict[str, str]:
    """Name both sides as `_describe_source` does, for an error about their columns."""
    return {"source": _describe_source(source), "target": _describe_source(target)}


_READERS: Final[dict[type[object], Callable[[Any], ReaderConnector]]] = {
    # The lambdas look the connector class up when a source is read, as the
    # warehouse table does, so a test that patches one still intercepts it.
    DeltaLakeConfig: lambda config: DeltaLakeConnector(config),
    IcebergConfig: lambda config: IcebergConnector(config),
    DatabaseConfig: lambda config: DatabaseConnector(config),
    DuckDBConfig: lambda config: DuckDBConnector(config),
}
"""Every source the local engine reads through a connector, keyed by config type."""


class LoaderFactory:
    """Resolve a file, lakehouse, database, or DuckDB `SourceRef` to a LazyFrame.

    A file source goes to the loader for its `format`, and its schema is read
    before it returns, so a file that cannot be read fails here, by name. A
    Delta Lake or Iceberg source returns its connector's lazy scan, and a database or DuckDB source is
    read once through its connector, which then closes. A warehouse source is
    refused: its comparison runs as SQL pushdown through
    `DiffEngine.run_from_configs`.

    Attributes:
        _loaders (ClassVar[dict[str, BaseLoader]]): Format name to loader. It is
            the one list of formats, and `SourceType` names the same set. Error
            messages list the supported formats from it.
    """

    _loaders: ClassVar[dict[str, BaseLoader]] = {
        "csv": CSVLoader(),
        "parquet": ParquetLoader(),
        "json": JSONLoader(),
        "ndjson": NDJSONLoader(),
        "arrow": ArrowLoader(),
        "avro": AvroLoader(),
        "excel": ExcelLoader(),
    }

    @classmethod
    def get_loader(cls, source_type: str) -> BaseLoader:
        """Return the loader for a file format.

        Args:
            source_type (str): Format name, such as `csv` or `parquet`.

        Returns:
            BaseLoader: The loader.

        Raises:
            ConfigError: If the format has no loader.
        """
        loader = cls._loaders.get(source_type)
        if loader is None:
            supported = ", ".join(sorted(cls._loaders))
            raise ConfigError(
                f"Source format '{source_type}' has no loader. Supported formats: {supported}."
            )
        return loader

    @classmethod
    def check_options(cls, config: SourceConfig, *, block: str | None = None) -> None:
        """Refuse a file side with a reader option its format's reader does not take.

        The names come from the signature of the Polars function the loader
        calls, so they follow the installed Polars. A name another reader uses
        for an option, such as `delimiter`, is answered with Polars' name.

        Args:
            config (SourceConfig): The file side.
            block (str | None): The block of a configuration file the side came
                from, `source` or `target`, which the error then points to.

        Raises:
            ConfigError: If an option is none the reader takes, naming the option
                and the ones the reader has.
        """
        known = cls.get_loader(config.format).option_names()
        for name in config.options:
            if name in known:
                continue
            likely = _OTHER_NAMES.get(name)
            if likely not in known:
                likely = next(iter(difflib.get_close_matches(name, sorted(known), n=1)), None)
            hint = f" Its name for that is '{likely}'." if likely else ""
            path = () if block is None else (ConfigLocation(path=(block, "options", name)),)
            raise ConfigError(
                f"The {config.format} reader takes no option '{name}'.{hint} "
                # `SourceConfig` refuses ignore_errors, so the list leaves it out.
                f"Its options are {quoted_list(sorted(known - {'ignore_errors'}))}.",
                locations=path,
            )

    @classmethod
    def load(cls, config: SourceRef) -> pl.LazyFrame:
        """Load a file, lakehouse, database, or DuckDB source into a LazyFrame.

        Args:
            config (SourceRef): File, Delta, Iceberg, database, or DuckDB
                configuration.

        Returns:
            pl.LazyFrame: Unevaluated scan graph, or a lazy wrapper over the
                rows a database or DuckDB source read.

        Raises:
            ConnectorError: If `config` is a warehouse source, a file is missing
                or cannot be read, its reader refuses an option's value, or a
                lakehouse scan, database read, or DuckDB read fails.
            ConfigError: If the file format has no loader, a reader option is
                none the format's reader takes, a database `table` names a
                scheme Veridelta cannot quote for, or the check that
                `checking_file_names` set refuses a file's column names.
        """
        reader = _READERS.get(type(config))
        if reader is not None:
            with reader(config) as connector:
                connector.connect()
                return connector.lazyframe()
        if isinstance(config, SourceConfig):
            loader = cls.get_loader(config.format)
            cls.check_options(config)
            # None of these errors is chained: a traceback would print the reader's own
            # message, which can quote a signed link whole.
            try:
                frame = loader.load(config)
                # A scan reads nothing until the comparison runs, where a missing file
                # would fail unexplained. Reading the schema opens the file now.
                columns = len(frame.collect_schema())
                check = _names_check.get()
                if check is not None:
                    check(config, frame)
            except FileNotFoundError:
                raise ConnectorError(
                    f"The {config.format} file '{shown_location(config.path)}' does not exist."
                    f"{_files_beside(config.path)}"
                ) from None
            except (TypeError, ValueError) as exc:
                if not config.options:
                    raise
                raise ConnectorError(
                    f"The {config.format} reader refused the options of "
                    f"'{shown_location(config.path)}': {driver_text(str(exc), config.path)}. "
                    f"The file sets {quoted_list(sorted(config.options))}. Correct the "
                    "option's value in the file's options.",
                    quotes_data=True,
                ) from None
            except (OSError, pl.exceptions.PolarsError) as exc:
                raise _read_failure(config, exc) from None
            logger.info(
                "Opened the %s file '%s' (%d columns)",
                config.format,
                shown_location(config.path),
                columns,
            )
            return frame
        raise ConnectorError(
            "Warehouse sources cannot be loaded via LoaderFactory; "
            "use DiffEngine.run_from_configs for SQL pushdown."
        )


def _read_failure(config: SourceConfig, exc: Exception) -> ConnectorError:
    """Build the error for a file that a reader could not read.

    Three failures of a CSV file get words of Veridelta's own, with the option
    that fixes each: text that is not UTF-8, a line with more fields than the
    header names, and a file with nothing in it. Any other failure quotes the
    reader's message up to its first blank line. Polars follows that line with
    advice written for Python, which names `ignore_errors`: a setting that
    reads what does not parse as empty on both sides, where it then matches.

    Args:
        config (SourceConfig): The file the read failed on.
        exc (Exception): The reader's error.

    Returns:
        ConnectorError: The error to raise, which never holds a signed link's query.
    """
    shown = shown_location(config.path)
    text = str(exc)
    if config.format == "csv":
        found = _UNPARSED.search(text)
        if found is not None:
            return _unparsed(config, found)
        if "invalid utf-8" in text:
            return _not_utf8(config)
        if "found more fields than defined" in text:
            return ConnectorError(
                f"A line of the csv file '{shown}' holds more fields than its header names. "
                "The usual cause is a field that holds the separator with no quotes around "
                "it, or a file that separates its fields with another character than the "
                "header's. Quote such a field in the file, or set separator, in the file's "
                "options, to the character that separates every line's fields. Setting "
                "truncate_ragged_lines: true reads such a line without its extra fields, "
                "which are then compared with nothing."
            )
        if isinstance(exc, pl.exceptions.NoDataError):
            return ConnectorError(
                f"The csv file '{shown}' is empty: it holds no header and no rows."
            )
    if "infer_schema_length" in config.options and any(cause in text for cause in _PAST_SCHEMA):
        return ConnectorError(
            f"A record of the {config.format} file '{shown}' holds a field or a value that "
            "its schema does not, and the file sets infer_schema_length, so its first records "
            "alone decided the schema. Remove infer_schema_length from the file's options, so "
            "that every record decides it."
        )
    detail = driver_text(text, config.path).split("\n\n", 1)[0]
    return ConnectorError(
        f"Reading the {config.format} file '{shown}' failed: "
        f"{_with_the_suffix_format(config, detail)}",
        quotes_data=True,
    )


def schema_frame(config: SourceRef) -> pl.LazyFrame:
    """Read one local side's columns and types, as a frame with no rows."""
    if isinstance(config, DatabaseConfig):
        with DatabaseConnector(config, probe=True) as database:
            database.connect()
            return database.lazyframe()
    if isinstance(config, DuckDBConfig):
        with DuckDBConnector(config, probe=True) as duck:
            duck.connect()
            return duck.lazyframe()
    return pl.LazyFrame(schema=LoaderFactory.load(config).collect_schema())
