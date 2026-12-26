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
from collections.abc import Callable, Collection, Generator, Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from pathlib import Path
from typing import Any, ClassVar, Final, NamedTuple, TypeGuard, cast

import polars as pl

from veridelta._csv_types import HEAD_ROWS, ColumnTypes, column_types, given_types
from veridelta._resolution import CAST_TARGETS, match_rule, quoted_list, rename_pairs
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
    DiffConfig,
    DuckDBConfig,
    IcebergConfig,
    SourceConfig,
    SourceRef,
    infer_format,
    normalize_column_name,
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

_TEXT_CELL_TYPE: Final = "string"
"""The type fastexcel is given to read every cell of a sheet as the text it shows."""

_PAST_SCHEMA: Final = (
    "got non-null value for NULL-typed column",
    "extra field in struct data",
    "error deserializing value",
)
"""How Polars opens its message for a JSON record that a schema read from earlier ones cannot hold."""

_UTC_OFFSET: Final = r"(?:[Zz]|[+-][0-9]{2}:?[0-9]{2})$"
"""How a timestamp's text ends when it names its offset from UTC."""

_TWO_KINDS: Final = ("error deserializing value", "unexpected value while building Series")
"""How Polars opens its message for a JSON value of another kind than its field's type, which
quotes the value."""

_UNPARSED_JSON: Final = re.compile(
    r"cannot parse '.*' \((?P<kind>\w+)\) as (?P<dtype>\w+)", re.DOTALL
)
"""Polars' message for a JSON value that does not fit its field's type, which quotes the value."""

_PAST_INT64: Final = re.compile(
    r"conversion from `f64` to `i64` failed in column '(?P<column>.*)' for"
)
"""Polars' message for a column of whole numbers one of which no 64-bit integer holds, which
quotes the number. An Excel sheet stores each number as a float."""

_UNPARSED: Final = re.compile(
    r"could not parse .* as dtype `(?P<dtype>[^`]+)` "
    r"at column '(?P<column>.*)' \(column number (?P<place>\d+)\)",
    re.DOTALL,
)
"""Polars' message for a CSV value that does not fit its column's type, which quotes the value."""

_UNCONVERTED: Final = re.compile(
    r"conversion from `str` to `(?P<dtype>[^`]+)` failed in column '(?P<column>.*)' for"
)
"""Polars' message for a CSV column of times of day that holds a value that is no time, which
quotes the value. The reader takes such a column as text and converts it whole, so the
message names no place in the file."""


def _unfit(exc: Exception) -> re.Match[str] | None:
    """Find the column and the type in Polars' message for a CSV value its column cannot hold."""
    text = str(exc)
    return _UNPARSED.search(text) or _UNCONVERTED.search(text)


def _unparsed(
    config: SourceConfig, found: re.Match[str], dtype: pl.DataType | None = None
) -> ConnectorError:
    """Build the error for a CSV value Polars could not parse, with the value left out.

    Text fails to parse only where its quotes break CSV's rules. Any other
    type fails on a value the type cannot hold, and a column has such a type
    only where the reader options gave it one.

    Args:
        config (SourceConfig): The file side.
        found (re.Match[str]): Polars' message, as `_unfit` matched it.
        dtype (pl.DataType | None): The column's type, when the caller holds the scan.

    Returns:
        ConnectorError: The error, which names the column and so sets `quotes_data`.
    """
    place = found.groupdict().get("place")
    where = (
        f"Column '{found['column']}'{f' (column {place})' if place else ''} of the csv file "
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
    except (pl.exceptions.ComputeError, pl.exceptions.InvalidOperationError) as exc:
        found = _unfit(exc)
        if found is None:
            raise
        dtype = frame.collect_schema().get(found["column"])
        raise _unparsed(config, found, dtype) from None


def _loses(read: pl.Series, held: pl.Series) -> bool:
    """Say whether a JSON field read under a named type lost a value its records hold.

    A value is lost when the type reads it as empty, when a boolean becomes a
    number, or when a number does not come back from the type as it was:
    `1.5` under `Int64` comes back as `1`, and `9007199254740993` under
    `Float64` as its neighbor. Text is held to the count of its values alone,
    since a date read from a string has no text to come back to. A field read
    as text loses nothing.

    Args:
        read (pl.Series): The field as its named type read it.
        held (pl.Series): The field as the file's own records type it.

    Returns:
        bool: Whether the named type reads the file's values as other values.
    """
    if read.dtype == held.dtype:
        return False
    if read.null_count() != held.null_count():
        return True
    if isinstance(read.dtype, pl.Datetime) and held.dtype == pl.String:
        return _loses_an_offset(read, held)
    if read.dtype == pl.String or not (held.dtype.is_numeric() or held.dtype == pl.Boolean):
        return False
    if held.dtype == pl.Boolean:
        return True
    return not (read.cast(held.dtype, strict=False) == held).fill_null(value=True).all()


def _loses_an_offset(read: pl.Series, held: pl.Series) -> bool:
    """Say whether a timestamp read from JSON text is another instant than its UTC offset names.

    Before 2.0, Polars' JSON reader drops the offset of `10:00:00+02:00`
    under a timestamp type with no zone, and reads 10:00. Two instants then
    match. Since 2.0 it reads the instant, 08:00. So each string that ends in
    an offset or a `Z` is read once more as RFC 3339, and the timestamp must
    be that instant. A string that is no RFC 3339 is left to the reader.
    """
    zoned = held.str.contains(_UTC_OFFSET).fill_null(value=False)
    if not zoned.any():
        return False
    instants = held.filter(zoned).str.to_datetime("%+", time_zone="UTC", strict=False)
    stamps = read.filter(zoned)
    if cast("pl.Datetime", read.dtype).time_zone is None:
        stamps = stamps.dt.replace_time_zone("UTC")
    return not (stamps == instants).fill_null(value=True).all()


def _hold_json_types(config: SourceConfig, options: Mapping[str, Any], frame: pl.DataFrame) -> None:
    """Stop on a JSON value that the type its reader options name does not hold.

    Polars' JSON reader gives no error for most such values. It reads a
    string that is no date as empty, a whole number past the type as empty,
    `1.5` as the integer `1`, and `true` as `1`. Two sides read that way
    match where their files differ. So the file is read once more with no
    type named, and each field must hold under its named type what that
    reading holds.

    Args:
        config (SourceConfig): The file side.
        options (Mapping[str, Any]): The options the file was read with.
        frame (pl.DataFrame): The file as those options read it.

    Raises:
        ConnectorError: If a field's named type loses a value. The message
            names the field, and so sets `quotes_data`, and never the value.
    """
    untyped = {key: value for key, value in options.items() if key not in _TYPE_OPTIONS}
    held = pl.read_json(config.path, **untyped)
    for name in [name for name in frame.columns if name in held.columns]:
        if _loses(frame[name], held[name]):
            raise ConnectorError(
                f"The field '{name}' of the json file '{shown_location(config.path)}' holds a "
                f"value that does not read as {frame[name].dtype}, the type its reader options "
                "give it: the type reads the value as empty, or as another value. In the "
                "file's options, give the field a type that every record fits, such as "
                "String, or remove the type, so that every record decides it.",
                quotes_data=True,
            )


def _numbers_as_text(dtype: pl.DataType) -> pl.DataType | None:
    """Return a JSON field's type with each number in it read as text, or None when it holds none.

    The type is the field's own at every other place, so a second read of
    the file takes each list and object as the first did.
    """
    if dtype.is_numeric():
        return pl.String()
    if isinstance(dtype, pl.List):
        inner = _numbers_as_text(cast("pl.DataType", dtype.inner))
        return None if inner is None else pl.List(inner)
    if not isinstance(dtype, pl.Struct):
        return None
    fields = {field.name: cast("pl.DataType", field.dtype) for field in dtype.fields}
    as_text = {name: _numbers_as_text(member) for name, member in fields.items()}
    if all(member is None for member in as_text.values()):
        return None
    return pl.Struct({name: as_text[name] or member for name, member in fields.items()})


def _a_boolean_among(values: pl.Expr, dtype: pl.DataType, numbers: pl.DataType) -> pl.Expr:
    """Say of each record whether a number of a JSON field, read as text, is `true` or `false`.

    Args:
        values (pl.Expr): The field as `numbers` reads it.
        dtype (pl.DataType): The type the comparison reads the field as.
        numbers (pl.DataType): That type with each number in it read as text.

    Returns:
        pl.Expr: Whether the record holds a boolean where the type holds a number.
    """
    if isinstance(dtype, pl.List) and isinstance(numbers, pl.List):
        inner = cast("pl.DataType", dtype.inner), cast("pl.DataType", numbers.inner)
        return values.list.eval(_a_boolean_among(pl.element(), *inner)).list.any()
    if isinstance(dtype, pl.Struct) and isinstance(numbers, pl.Struct):
        pairs = zip(dtype.fields, numbers.fields, strict=True)
        return pl.any_horizontal(
            _a_boolean_among(
                values.struct.field(ours.name),
                cast("pl.DataType", ours.dtype),
                cast("pl.DataType", theirs.dtype),
            )
            for ours, theirs in pairs
            if ours.dtype != theirs.dtype
        )
    return values.is_in(["true", "false"])


def _hold_json_numbers(config: SourceConfig, frame: pl.DataFrame) -> None:
    """Stop on a JSON field that holds a boolean in one record and a number in another.

    Polars' JSON reader types such a field as the number, and reads `true`
    as `1` and `false` as `0` with no error, so a file that holds `true`
    matches one that holds `1`. A JSON Lines file with the same records is
    refused. So each field that holds a number, at any depth, is read once
    more with its numbers as text, where a boolean alone reads `true` or
    `false`. A field typed as text holds both kinds as text, and passes.

    Args:
        config (SourceConfig): The file side.
        frame (pl.DataFrame): The file as the comparison would read it.

    Raises:
        ConnectorError: If a field holds both kinds. The message names the
            field, and so sets `quotes_data`, and never the value.
    """
    numbers = {name: _numbers_as_text(dtype) for name, dtype in frame.schema.items()}
    as_text = {name: dtype for name, dtype in numbers.items() if dtype is not None}
    if not as_text:
        return
    written = pl.read_json(config.path, schema=as_text)
    found = written.select(
        _a_boolean_among(pl.col(name), frame.schema[name], dtype).any().alias(name)
        for name, dtype in as_text.items()
    ).row(0, named=True)
    for name, mixed in found.items():
        if not mixed:
            continue
        shown = f"the field '{name}' of the json file '{shown_location(config.path)}'"
        if frame.schema[name].is_nested():
            opening = f"A list or an object in {shown} holds a boolean where another record"
            as_string = ""
        else:
            opening = f"T{shown[1:]} holds a boolean in one record where another"
            as_string = (
                ", or give the field the type String in the file's options, as "
                "schema_overrides does, so that both compare as text"
            )
        raise ConnectorError(
            f"{opening} holds a number. The reader would read true as 1 and false as 0, and "
            "the file would match one that holds those numbers. Write the field as one kind "
            f"of value in the file{as_string}.",
            quotes_data=True,
        )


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
    rows in place of the whole file, and then holds every later value to the
    same rule. A type is a Polars type, or the name `cast_to` gives it, such
    as `String`. Under any of them the file is read through once more, so a
    value its type cannot hold fails as the file loads.

    With an `encoding` other than `utf8`, such as `windows-1252`, the loader
    is eager: it reads the file whole, decodes it, and scans the result in
    memory, since Polars' lazy reader takes only UTF-8. Such a file is one
    file on this machine. `SourceConfig` refuses `utf8-lossy`, which reads
    every byte that is not UTF-8 as one character.

    `settle_csv_types` reads a column as text where the other side of the
    comparison holds text there, through `with_text`.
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
            _refuse_undecoded_names(config, frame.collect_schema().names())
            _read_through(config, frame)
            return frame
        plain = {name: value for name, value in options.items() if name not in _CSV_TYPING}
        text = pl.scan_csv(source, **plain, infer_schema=False)
        names = text.collect_schema().names()
        _refuse_undecoded_names(config, names)
        added = (options.get("row_index_name"), options.get("include_file_paths"))
        held = [name for name in names if name not in added]
        given = given_types(options.get("schema_overrides"), held)
        _refuse_types_for_no_column(config, given, names)
        length = options.get("infer_schema_length")
        comma = bool(options.get("decimal_comma"))
        decided = column_types(
            text if length is None else text.head(length),
            [name for name in held if name not in given],
            comma=comma,
        )
        if length is not None:
            _hold_to_first_rows(config, text, decided, comma=comma)
        types = {**decided.types, **given}
        if decided.kept_as_text:
            logger.info(
                "Read %s of the csv file '%s' as text: as a number, a value would lose a "
                "leading zero, a plus sign, or digits",
                quoted_list(decided.kept_as_text),
                shown_location(config.path),
            )
        if options.get("try_parse_dates"):
            # A column of numbers kept as text stays text, as does one whose type an option gave.
            candidates = [
                name
                for name, dtype in types.items()
                if dtype == pl.String and name not in given and name not in decided.kept_as_text
            ]
            types.update(_date_types(source, plain, text, candidates, length))
        frame = pl.scan_csv(source, **plain, infer_schema=False, schema_overrides=types)
        if given or length is not None:
            _read_through(config, frame)
        return frame

    def why_text(self, config: SourceConfig, column: str) -> str:
        """Say why the loader's rule read one column of a CSV file as text.

        The column's values are typed once more, alone, so this reads the
        file again. A warning about a setting the text skips calls it.

        Args:
            config (SourceConfig): The file side, as `load` took it.
            column (str): A column `load` read as text, by the name the file gives it.

        Returns:
            str: The reason, as the end of a sentence, which names no value.
        """
        options = _reader_options(config)
        source = _csv_source(config, options)
        plain = {name: value for name, value in options.items() if name not in _CSV_TYPING}
        text = pl.scan_csv(source, **plain, infer_schema=False)
        length = options.get("infer_schema_length")
        decided = column_types(
            text if length is None else text.head(length),
            [column],
            comma=bool(options.get("decimal_comma")),
        )
        if column in decided.kept_as_text:
            return (
                "every value in it reads as a number, and one would lose a leading zero, a "
                "plus sign, or digits as a number"
            )
        if decided.types[column] != pl.String:
            return (
                "the other side holds text in that column, and a CSV file reads a column as "
                "text where the other side holds text"
            )
        return "it holds a value that is no number, or no value at all"

    def with_text(
        self, config: SourceConfig, frame: pl.LazyFrame, columns: Collection[str]
    ) -> pl.LazyFrame:
        """Scan a CSV file again with some columns as text, and every other type as it was read.

        No value is typed again, so this costs no pass over the file.

        Args:
            config (SourceConfig): The file side, as `load` took it.
            frame (pl.LazyFrame): What `load` returned for it, or a frame with that schema.
            columns (Collection[str]): The columns to read as the text the file holds.

        Returns:
            pl.LazyFrame: The unevaluated rows.
        """
        options = _reader_options(config)
        source = _csv_source(config, options)
        plain = {name: value for name, value in options.items() if name not in _CSV_TYPING}
        added = (options.get("row_index_name"), options.get("include_file_paths"))
        types = {
            name: pl.String() if name in columns else dtype
            for name, dtype in frame.collect_schema().items()
            if name not in added
        }
        return pl.scan_csv(source, **plain, infer_schema=False, schema_overrides=types)


_DATE_CHARS: Final = 10
"""The most characters a date with no time of day is written in, as `2026-01-05` is."""


def _date_types(
    source: str | bytes,
    plain: Mapping[str, Any],
    text: pl.LazyFrame,
    candidates: Sequence[str],
    length: int | None,
) -> dict[str, pl.DataType]:
    """Decide which text columns of a CSV file `try_parse_dates` reads as dates or timestamps.

    Polars alone tells a date from other text, and its own inference over a
    whole file reads one value at a time, on one thread. So Polars infers each
    column's type from the first `HEAD_ROWS` values the column holds, and the
    whole file is then held to that type in one pass: a column with a value
    the type does not parse stays text. A timestamp type parses a date with
    no time of day as midnight, so a column that holds both stays text too,
    as the two are written two ways.

    Under `infer_schema_length`, the first rows alone decide, and the read
    through that follows stops on a later value that does not fit.

    Args:
        source (str | bytes): What `pl.scan_csv` reads.
        plain (Mapping[str, Any]): The reader options but those that type columns.
        text (pl.LazyFrame): The file, with every column read as text.
        candidates (Sequence[str]): The text columns that may hold dates.
        length (int | None): The file's `infer_schema_length`, if it sets one.

    Returns:
        dict[str, pl.DataType]: The type of each column that holds dates or timestamps.
    """
    names = text.collect_schema().names()
    places = {str(names.index(name)): name for name in candidates}
    if not places:
        return {}
    first = (text if length is None else text.head(length)).select(
        pl.nth(int(place)).drop_nulls().head(HEAD_ROWS).implode().alias(place) for place in places
    )
    values = {place: column.explode() for place, column in first.collect().to_dict().items()}
    height = max(len(column) for column in values.values())
    sample = pl.DataFrame(
        [column.extend_constant(None, height - len(column)) for column in values.values()]
    )
    inferred = pl.read_csv(sample.write_csv().encode(), try_parse_dates=True).schema
    dated = {places[place]: dtype for place, dtype in inferred.items() if dtype.is_temporal()}
    if length is not None:
        return dated
    stamps = [place for place, name in places.items() if isinstance(dated.get(name), pl.Datetime)]
    if stamps:
        shortest = (
            text.select(pl.nth(int(place)).str.len_chars().min().alias(place) for place in stamps)
            .collect()
            .row(0, named=True)
        )
        for place in stamps:
            if shortest[place] <= _DATE_CHARS:
                del dated[places[place]]
    while dated:
        typed = pl.scan_csv(source, **plain, infer_schema=False, schema_overrides=dated)
        try:
            typed.select(pl.nth(names.index(name)).count() for name in dated).collect()
        except (pl.exceptions.ComputeError, pl.exceptions.InvalidOperationError) as exc:
            # A date or a timestamp fails as it is parsed, and a time of day as it is converted.
            found = _unfit(exc)
            # A failure that names none of these columns leaves them all text, and the
            # read through that follows reports what the file holds.
            failed = [found["column"]] if found and found["column"] in dated else list(dated)
            for name in failed:
                del dated[name]
        else:
            break
    return dated


def _refuse_types_for_no_column(
    config: SourceConfig, given: Mapping[str, Any], names: Sequence[str]
) -> None:
    """Refuse a `schema_overrides` that types a column the CSV file does not hold.

    Polars passes over such a name without a word, so a misspelled one would
    leave its column to be typed as if the option were not set.

    Raises:
        ConfigError: If a name is no column of the file. It names what the
            option wrote, and none of the file's columns.
    """
    unheld = [name for name in given if name not in names]
    if unheld:
        raise ConfigError(
            f"The reader option schema_overrides names {quoted_list(unheld)}, and the csv file "
            f"'{shown_location(config.path)}' holds no such column. Write each name as the "
            "file's header does, before normalize_column_names or a rename_to changes it."
        )


def _hold_to_first_rows(
    config: SourceConfig, text: pl.LazyFrame, decided: ColumnTypes, *, comma: bool
) -> None:
    """Refuse a CSV file whose later rows would lose text under the types its first rows gave.

    Under `infer_schema_length`, the first rows alone type each column. A
    later `00150` in a column of integers would parse as 150 with no error,
    so every value of such a column is held to the rule that typed the first.

    Args:
        config (SourceConfig): The file side, which sets `infer_schema_length`.
        text (pl.LazyFrame): The whole file, read as text.
        decided (ColumnTypes): The types the first rows gave.
        comma (bool): Whether a comma is the decimal separator.

    Raises:
        ConnectorError: If the whole file gives a column another type. The
            message names the column and never a value.
    """
    numbers = [name for name, dtype in decided.types.items() if dtype != pl.String]
    whole = column_types(text, numbers, comma=comma)
    changed = [name for name in numbers if whole.types[name] != decided.types[name]]
    if changed:
        raise ConnectorError(
            f"The csv file '{shown_location(config.path)}' sets infer_schema_length, so its "
            f"first {config.options['infer_schema_length']} rows alone gave "
            f"{quoted_list(changed)} a type, and a later value does not fit that type, or "
            "would lose a leading zero, a plus sign, or digits as it. Remove "
            "infer_schema_length from the file's options, so that the whole file decides "
            "each column's type, or give the column a type under schema_overrides, such as "
            "String.",
            quotes_data=True,
        )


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
    if encoding is None or encoding == "utf8":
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
    read = _describe_source(config).replace("` read as ", "` was read as ", 1)
    return ConnectorError(
        f"The file {read}, and it is not UTF-8 text, which a CSV file is read "
        f"as.{other_format} For a CSV file in another encoding, set encoding in the file's "
        "options to the one it was written in, such as encoding: windows-1252 for an export "
        "from Excel on Windows, or convert the file to UTF-8, as iconv -f WINDOWS-1252 -t "
        "UTF-8 does."
    )


def _refuse_undecoded_names(config: SourceConfig, names: Sequence[str]) -> None:
    """Refuse a CSV file whose header is not UTF-8, which Polars reads with no error.

    Polars writes U+FFFD for each byte of a header that is not UTF-8, so a
    column named `Größe` in Windows-1252 would be compared under another name.
    """
    if any("\ufffd" in name for name in names):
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
    dropped and the comparison infers nothing. Under `infer_schema_length`,
    the first lines give the schema, and a file whose later lines hold another
    field or type is refused. Under `schema`, Polars reads the fields it
    names, and under `schema_overrides` a field as the type it names. Either
    way the file is read through once, so a line the type cannot hold fails
    as the file loads.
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
        if "schema" in options:
            frame = pl.scan_ndjson(config.path, **options)
            _read_through(config, frame)
            return frame
        everything: dict[str, Any] = {**options, "infer_schema_length": None}
        whole = pl.scan_ndjson(config.path, **everything).collect_schema()
        if options.get("infer_schema_length") is not None:
            frame = pl.scan_ndjson(config.path, **options)
            if frame.collect_schema() != whole:
                raise _past_schema(config)
            return frame
        added = (options.get("row_index_name"), options.get("include_file_paths"))
        schema = {name: dtype for name, dtype in whole.items() if name not in added}
        rest = {name: value for name, value in options.items() if name != "schema_overrides"}
        frame = pl.scan_ndjson(config.path, **rest, schema=schema)
        if "schema_overrides" in options:
            _read_through(config, frame)
        return frame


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

    Under a type from `schema` or `schema_overrides`, Polars reads a value the
    type cannot hold as empty, or as another number, with no error. So such a
    file is read once more as its records type it, and a field whose named
    type lost a value stops the load.

    Polars also reads a boolean as `1` or `0` in a field whose other records
    hold a number, where its JSON Lines reader stops. So the fields that hold
    a number are read once more as text, and one that holds a boolean too
    stops the load.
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
        frame = pl.read_json(config.path, **options)
        if any(option in options for option in _TYPE_OPTIONS):
            _hold_json_types(config, options, frame)
        _hold_json_numbers(config, frame)
        return frame.lazy()


class ExcelLoader(BaseLoader):
    """Loader for Excel workbooks, backed by the optional `excel` extra.

    Like JSON, this is eager: a spreadsheet is a random-access container with
    no streaming reader. Each column's type comes from every row of the sheet.
    Polars alone reads the first 100, and a later cell that does not fit the
    type comes back empty, with no error, so `SourceConfig` refuses an
    `infer_schema_length` on a workbook.

    The Excel reader also reads a few text cells under numbers as empty, such
    as `N/A` and `null`, and any cell that a type from the reader options
    cannot hold. So a sheet with an empty cell in a typed column is read once
    more as text. A text cell found that way makes its column text, as any
    other text cell does, or stops the run when the options gave the type.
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
        # Empty rows go last, here: the two reads below pair their rows by place.
        drop_empty_rows = options.pop("drop_empty_rows", True)
        try:
            loaded = self._sheet(config, options)
            if _may_hide_text(loaded):
                loaded = _with_hidden_text(config, loaded, self._sheet(config, _as_text(options)))
        except fastexcel.FastExcelError as exc:
            detail = driver_text(str(exc), config.path).split("\n", 1)[0]
            raise ConnectorError(
                f"Reading the excel file '{shown_location(config.path)}' failed: "
                f"{_with_the_suffix_format(config, detail)}",
                quotes_data=True,
            ) from None
        if drop_empty_rows:
            loaded = loaded.filter(~pl.all_horizontal(pl.all().is_null()))
        return loaded.lazy()

    @staticmethod
    def _sheet(config: SourceConfig, options: Mapping[str, Any]) -> pl.DataFrame:
        """Read the one worksheet the options select, with its empty rows kept."""
        loaded = pl.read_excel(  # pyright: ignore[reportUnknownVariableType] - untyped **options
            config.path, **options, drop_empty_rows=False
        )
        if not isinstance(loaded, pl.DataFrame):
            raise ConfigError(
                f"Excel source '{shown_location(config.path)}' resolved to multiple worksheets. "
                "Name exactly one with the 'sheet_name' or 'sheet_id' option."
            )
        return loaded


def _empty_cells(column: pl.Series) -> pl.Series:
    """Say of each cell of a typed column whether it holds no value, or no number."""
    empty = column.is_null()
    return empty | column.is_nan().fill_null(value=False) if column.dtype.is_float() else empty


def _may_hide_text(sheet: pl.DataFrame) -> bool:
    """Say whether a sheet read with types has a column that could hold a text cell read as empty.

    The Excel reader types a column of numbers that also holds `N/A`, `NA`,
    `null`, `#N/A`, or `nan` as numbers, and reads those cells as empty, or
    as no number. A type that the reader options give does the same to any
    cell it cannot hold. A column of text hides nothing, nor does one with a
    value in every row.
    """
    return any(column.dtype != pl.String and _empty_cells(column).any() for column in sheet)


def _as_text(options: Mapping[str, Any]) -> dict[str, Any]:
    """Return an Excel reader's options changed to read every cell as the text it shows."""
    given: Mapping[str, Any] = options.get("read_options") or {}
    kept = {name: value for name, value in options.items() if name != "schema_overrides"}
    return {**kept, "read_options": {**given, "dtypes": _TEXT_CELL_TYPE}}


def _with_hidden_text(
    config: SourceConfig, typed: pl.DataFrame, text: pl.DataFrame
) -> pl.DataFrame:
    """Give back the text of each cell that a sheet's types read as empty.

    A column whose type the Excel reader chose is read as text, cell by cell,
    as the reader reads a column that mixes numbers with any other text. A
    column whose type the reader options gave stops the run, since the user
    asked for that type and a cell does not fit it.

    Args:
        config (SourceConfig): The file side.
        typed (pl.DataFrame): The sheet as its types read it, with empty rows kept.
        text (pl.DataFrame): The same sheet with every cell read as text.

    Returns:
        pl.DataFrame: The typed sheet, with each column that hid a text cell read as text.

    Raises:
        ConnectorError: If a column typed by the reader options holds a cell
            its type cannot hold. The message names the column and never the cell.
    """
    given = _given_excel_types(config)
    hiding = [
        column.name
        for column in typed
        if (_empty_cells(column) & text[column.name].is_not_null()).any()
    ]
    refused = [name for name in hiding if given is None or name in given]
    if refused:
        raise ConnectorError(
            f"{'Column' if len(refused) == 1 else 'Columns'} {quoted_list(refused)} of the "
            f"excel file '{shown_location(config.path)}' "
            f"{'holds' if len(refused) == 1 else 'hold'} a cell that does not read as the "
            "type the reader options give it, through schema_overrides or the dtypes of "
            "read_options. Such a cell would be read as empty, and two empty cells match. "
            "Give the column a type that every cell fits, such as String, or remove the "
            "type, so that the sheet's own cells decide it.",
            quotes_data=True,
        )
    return typed.with_columns(text[name] for name in hiding)


def _given_excel_types(config: SourceConfig) -> Collection[str] | None:
    """Name the columns whose type an Excel file's reader options give, or None for every column."""
    options = _reader_options(config)
    read_options: Mapping[str, object] = options.get("read_options") or {}
    dtypes = read_options.get("dtypes")
    if dtypes is not None and not isinstance(dtypes, Mapping):
        return None
    named = cast("Mapping[str, object]", dtypes or {})
    return {*named, *given_types(options.get("schema_overrides"), ())}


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
            takers = sorted(
                kind for kind, loader in cls._loaders.items() if name in loader.option_names()
            )
            if likely not in known and not takers:
                likely = next(iter(difflib.get_close_matches(name, sorted(known), n=1)), None)
            if likely in known:
                hint = f" Its name for that is '{likely}'."
            elif takers:
                hint = f" It is an option of another format alone: {', '.join(takers)}."
            else:
                hint = ""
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


def _past_schema(config: SourceConfig) -> ConnectorError:
    """Build the error for a JSON file whose later records do not fit its first ones' schema."""
    return ConnectorError(
        f"A record of the {config.format} file '{shown_location(config.path)}' holds a field "
        "or a value that its schema does not, and the file sets infer_schema_length, so its "
        "first records alone decided the schema. Remove infer_schema_length from the file's "
        "options, so that every record decides it."
    )


def _two_kinds(config: SourceConfig, *, typed: bool) -> ConnectorError:
    """Build the error for a JSON value of another kind than its field's type, with no value in it.

    Polars' own message quotes the value. A field has its type from the
    reader options, or from its other records: a field that holds a number
    in one record and a boolean or an object in another is read as one of
    the two, which the other value does not fit.

    Args:
        config (SourceConfig): The file side.
        typed (bool): Whether the reader options name a type.

    Returns:
        ConnectorError: The error, which names the file and no field or value.
    """
    where = f"A record of the {config.format} file '{shown_location(config.path)}'"
    if typed:
        return ConnectorError(
            f"{where} holds a value that does not read as the type its reader options give "
            "the field, through schema or schema_overrides. In the file's options, give the "
            "field a type that every record fits, such as String, or remove the type, so "
            "that every record decides it."
        )
    as_text = (
        ", or name the field's type in the file's options, as schema_overrides does with String"
        if config.format == "ndjson"
        else ""
    )
    return ConnectorError(
        f"{where} holds a value of another kind than the same field holds in other records, "
        "such as a boolean, a list, or an object where they hold a number or text. A field "
        f"is read as one type. Write the field as one kind of value in the file{as_text}."
    )


def reread_failure(config: SourceRef) -> ConnectorError | None:
    """Read a JSON Lines side through after a run failed on it, and word the failure.

    A scan of a JSON Lines file parses no value until the comparison collects
    it, so a value its field's type cannot hold fails there, in Polars' words
    and with the value quoted. Reading every file through as it loads would
    cost each run a pass. So a run that fails calls this, which reads the
    file once more and finds whether the file is the cause. It reads every
    value, as the comparison does: Polars 2 counts the values of a list or
    an object without parsing what is inside.

    Args:
        config (SourceRef): One side of the run that failed.

    Returns:
        ConnectorError | None: The error to raise, or None when the side is
            no JSON Lines file, or reads through with no error.
    """
    if not (isinstance(config, SourceConfig) and config.format == "ndjson"):
        return None
    try:
        NDJSONLoader().load(config).collect()
    except pl.exceptions.PolarsError as exc:
        return _read_failure(config, exc)
    return None


def _csv_failure(config: SourceConfig, exc: Exception) -> ConnectorError | None:
    """Build the error for a failure of a CSV file that Veridelta has words for, if it is one."""
    shown = shown_location(config.path)
    text = str(exc)
    found = _unfit(exc)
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
        return ConnectorError(f"The csv file '{shown}' is empty: it holds no header and no rows.")
    return None


def _unheld_value(config: SourceConfig, text: str) -> ConnectorError | None:
    """Build the error for a file with no record, or with a value its column cannot hold.

    Polars' own message for each such value quotes it, so these name the file
    and the column alone.

    Args:
        config (SourceConfig): The file the read failed on.
        text (str): The reader's message.

    Returns:
        ConnectorError | None: The error, or None for a failure of another kind.
    """
    shown = shown_location(config.path)
    if config.format == "ndjson" and "on empty reader" in text:
        return ConnectorError(f"The ndjson file '{shown}' is empty: it holds no record.")
    past = _PAST_INT64.search(text)
    if past is not None:
        return ConnectorError(
            f"Column '{past['column']}' of the {config.format} file '{shown}' holds a whole "
            "number past the range of a 64-bit integer, which the reader cannot hold as one. "
            "Give the column a type in the file's options, as schema_overrides does with "
            "Float64, which rounds such a number, or with String.",
            quotes_data=True,
        )
    typed = any(option in config.options for option in _TYPE_OPTIONS)
    unparsed = _UNPARSED_JSON.search(text)
    if any(cause in text for cause in _TWO_KINDS) or (unparsed is not None and not typed):
        return _two_kinds(config, typed=typed)
    if unparsed is not None:
        return ConnectorError(
            f"A record of the {config.format} file '{shown}' holds a {unparsed['kind']} value "
            f"that does not read as {unparsed['dtype']}, the type its reader options give the "
            "field. In the file's options, give the field a type that every record fits, or "
            "remove the type, so that every record decides it.",
            # The two words come from the reader's own message.
            quotes_data=True,
        )
    return None


def _read_failure(config: SourceConfig, exc: Exception) -> ConnectorError:
    """Build the error for a file that a reader could not read.

    Three failures of a CSV file get words of Veridelta's own, with the option
    that fixes each: text that is not UTF-8, a line with more fields than the
    header names, and a file with nothing in it. Any other failure quotes the
    reader's message up to its first blank line. Polars follows that line with
    advice written for Python, which names `ignore_errors`: a setting that
    reads what does not parse as empty on both sides, where it then matches.
    A JSON value of another kind than its field's type gets words of
    Veridelta's own too, since Polars' message quotes the value.

    Args:
        config (SourceConfig): The file the read failed on.
        exc (Exception): The reader's error.

    Returns:
        ConnectorError: The error to raise, which never holds a signed link's query.
    """
    shown = shown_location(config.path)
    text = str(exc)
    known = _csv_failure(config, exc) if config.format == "csv" else None
    held = "infer_schema_length" in config.options
    if known is None and held and any(cause in text for cause in _PAST_SCHEMA):
        known = _past_schema(config)
    known = known or _unheld_value(config, text)
    if known is not None:
        return known
    # Polars follows its first sentence with advice written for Python, such as a keyword
    # to pass, and its first paragraph with more of it.
    detail, advice, _ = driver_text(text, config.path).split("\n\n", 1)[0].partition(", or pass `")
    if advice:
        detail += "."
    return ConnectorError(
        f"Reading the {config.format} file '{shown}' failed: "
        f"{_with_the_suffix_format(config, detail)}",
        quotes_data=True,
    )


class _Side(NamedTuple):
    """One side of a comparison, as `settle_csv_types` pairs its columns with the other's."""

    config: SourceRef
    frame: pl.LazyFrame
    schema: pl.Schema
    by_rule: frozenset[str]
    """The columns whose type `CSVLoader`'s own rule decided, which is none for any other side."""
    stored: dict[str, str]
    """Each column's stored name, by the name the comparison pairs it under."""


def _is_csv(config: SourceRef) -> TypeGuard[SourceConfig]:
    """Say whether a side is a CSV file, whose columns `CSVLoader` types."""
    return isinstance(config, SourceConfig) and config.format == "csv"


def _side(diff: DiffConfig, config: SourceRef, frame: pl.LazyFrame, *, renames: bool) -> _Side:
    """Describe one side: its types, which of them `CSVLoader`'s rule decided, and its paired names."""
    schema = frame.collect_schema()
    by_rule: frozenset[str] = frozenset()
    if _is_csv(config):
        options = _reader_options(config)
        added = (options.get("row_index_name"), options.get("include_file_paths"))
        held = [name for name in schema.names() if name not in added]
        if options.get("infer_schema") is not False and "schema" not in options:
            given = given_types(options.get("schema_overrides"), held)
            by_rule = frozenset(held) - frozenset(given)
    pairs = rename_pairs(diff.rules) if renames else {}
    stored: dict[str, str] = {}
    for name in schema.names():
        shown = normalize_column_name(name) if diff.normalize_column_names else name
        stored[pairs.get(shown, shown)] = name
    return _Side(config, frame, schema, by_rule, stored)


def _holds_text(dtype: pl.DataType) -> bool:
    """Say whether a type holds text: a string, or a category, which is a string under a code."""
    return isinstance(dtype, (pl.String, pl.Categorical, pl.Enum))


def _parsed_by_rule(diff: DiffConfig, paired: str) -> bool:
    """Say whether a rule on a column parses its text with a `datetime_format`."""
    rule = match_rule(diff.rules, paired)
    return rule is not None and rule.datetime_format is not None


def _stays_as_read(diff: DiffConfig, dtype: pl.DataType, paired: str) -> bool:
    """Say whether a column that `try_parse_dates` typed keeps that type beside text.

    A date or a timestamp stays where a rule on the column reads the other
    side's text as dates, with a `datetime_format` or a cast to one. It stays
    in a primary key too. Rows pair only on keys of one type, so the run then
    stops and names the `cast_to` that reads both sides, where a key read as
    text would pair no row with a date the other side writes another way.

    A key whose rule casts it to `String` is read as text all the same. Both
    sides are text after that cast, so nothing stops the run, and a date
    written as `2026-02-01` would pair no row with the `01/02/2026` that both
    files hold.

    A `datetime_format` reads text as a timestamp, which equals no time of
    day. So a time of day under one is read as text, and the format then
    reads both sides. Under a cast to a date alone it stays a time, which no
    cast turns into a date, so the run stops and names the type.
    """
    if not dtype.is_temporal():
        return False
    rule = match_rule(diff.rules, paired)
    cast = rule is not None and rule.cast_to in ("Date", "Datetime")
    if isinstance(dtype, pl.Time):
        return cast and not _parsed_by_rule(diff, paired)
    if cast or _parsed_by_rule(diff, paired):
        return True
    return paired in diff.primary_keys and (rule is None or rule.cast_to != "String")


def _text_on_the_other_side(diff: DiffConfig, side: _Side, other: _Side) -> list[str]:
    """Name the columns one side reads as another type, and the other side as text.

    Only `try_parse_dates` gives a column of `by_rule` a date, a timestamp, or
    a time of day, and it takes the type from the column's values, as the
    loader's rule takes a number. Text matches a date only in ISO 8601 form,
    so a date the option read from `05/01/2026` would differ from that same
    text on the other side, on every row. Such a column is read as text too,
    unless `_stays_as_read` keeps its type: where a rule reads the other
    side's text as dates, the file's dates are what that text is compared with.
    """
    return [
        name
        for paired, name in side.stored.items()
        if name in side.by_rule
        and side.schema[name] != pl.String
        and (theirs := other.stored.get(paired)) is not None
        and _holds_text(other.schema[theirs])
        and not _stays_as_read(diff, side.schema[name], paired)
    ]


def settle_csv_types(
    diff: DiffConfig,
    source: SourceRef,
    target: SourceRef,
    frames: tuple[pl.LazyFrame, pl.LazyFrame],
) -> tuple[pl.LazyFrame, pl.LazyFrame]:
    """Read a column of a CSV file as text, where the other side holds text there.

    A CSV file's own values type its columns, so `00123` makes a column text
    in one file while `123` leaves it a number in the other, and `250.00` is
    a number beside a Parquet column of text that holds `250.0`. Compared
    across the two types, a number is converted, which drops the zeros or
    writes `10.50` as `10.5`: text that differs then matches, and a table
    differs from its own CSV export. So a column that `CSVLoader` typed by
    its rule is read as text where the other side's column of the same name
    is text, whatever the other side is: a CSV file, a file of another
    format, or a table. Equal cells then match, and cells that differ in any
    character are reported. Names pair as the comparison pairs them, after
    `normalize_column_names` and each `rename_to`. A type that `schema` or
    `schema_overrides` names is the user's, and stays. A date or a timestamp
    that `try_parse_dates` read stays only where `_stays_as_read` keeps it:
    under a rule that reads the other side's text as dates, with
    `datetime_format` or a `cast_to`, and in a primary key that no rule casts
    to `String`. Read as text, it no longer matches ISO 8601 text on the other
    side unless the file writes that form, so a warning names each such column
    and the rule. A time of day read as text has a warning of its own, which
    names no rule.

    A primary key of numbers read as text this way pairs rows only where
    both sides write the key with the same characters. Between two CSV files
    that means one of them writes a key another way, so a warning names the key.

    Args:
        diff (DiffConfig): The comparison's settings, for how names pair.
        source (SourceRef): The source side.
        target (SourceRef): The target side.
        frames (tuple[pl.LazyFrame, pl.LazyFrame]): What `LoaderFactory.load`
            returned for each, or frames with those schemas.

    Returns:
        tuple[pl.LazyFrame, pl.LazyFrame]: The frames, each scanned again where
            a column changes type, and unchanged where neither side is a CSV file.
    """
    if not (_is_csv(source) or _is_csv(target)):
        return frames
    sides = (
        _side(diff, source, frames[0], renames=True),
        _side(diff, target, frames[1], renames=False),
    )
    settled: list[pl.LazyFrame] = []
    for side, other in (sides, sides[::-1]):
        columns = _text_on_the_other_side(diff, side, other)
        if not columns:
            settled.append(side.frame)
            continue
        # Only a CSV side has a column that `CSVLoader`'s rule typed.
        config = cast("SourceConfig", side.config)
        shown = shown_location(config.path)
        logger.info(
            "Read %s of the csv file '%s' as text, as the other side holds text there",
            quoted_list(columns),
            shown,
        )
        paired = {name: pair for pair, name in side.stored.items()}
        dated = [name for name in columns if isinstance(side.schema[name], (pl.Date, pl.Datetime))]
        if dated:
            logger.warning(
                "Read %s of the csv file '%s' as the text the file holds, since the other side "
                "holds text there, though try_parse_dates reads a date or a time in it. Text "
                "that writes a date another way then differs, as 2026-01-05 does from "
                "05/01/2026. To compare the column as dates, give it a rule with cast_to, as "
                "Date or Datetime, or with datetime_format.",
                quoted_list(dated),
                shown,
            )
        # Under a `datetime_format`, the rule reads the time on both sides.
        timed = [
            name
            for name in columns
            if isinstance(side.schema[name], pl.Time) and not _parsed_by_rule(diff, paired[name])
        ]
        if timed:
            logger.warning(
                "Read %s of the csv file '%s' as the text the file holds, since the other side "
                "holds text there, though try_parse_dates reads a time of day in it. Text that "
                "writes a time another way then differs, as 10:00 does from 10:00:00. The "
                "column compares as times only where both sides hold times: where the other "
                "side is a csv file, set try_parse_dates there too, and name each value that "
                "is no time in its null_values option.",
                quoted_list(timed),
                shown,
            )
        # A time of day is no number, and the warning above speaks for it.
        keys = [
            name
            for name in columns
            if paired[name] in diff.primary_keys and not side.schema[name].is_temporal()
        ]
        if keys and _is_csv(other.config):
            logger.warning(
                "Read the primary key %s of the csv file '%s' as text, since the other csv "
                "file writes a key there that is no plain number, such as one with a leading "
                "zero or a space. Rows pair only where both files write a key with the same "
                "characters. A rule on the key, such as pad_zeros or whitespace_mode, makes "
                "both sides write it one way.",
                quoted_list(keys),
                shown,
            )
        settled.append(CSVLoader().with_text(config, side.frame, columns))
    return settled[0], settled[1]


def csv_text_reason(
    diff: DiffConfig,
    sources: tuple[SourceRef, SourceRef],
    frames: tuple[pl.LazyFrame, pl.LazyFrame],
    column: str,
) -> str:
    """Say why a CSV side reads a compared column as text, and how to read it as numbers.

    A tolerance set on such a column does nothing, and the file shows
    numbers there, so the warning about the tolerance ends with this. A side
    that is no CSV file, or whose options gave the column its type, adds
    nothing: its type is the file's or the user's own.

    Args:
        diff (DiffConfig): The comparison's settings, for how names pair.
        sources (tuple[SourceRef, SourceRef]): The source side and the target side.
        frames (tuple[pl.LazyFrame, pl.LazyFrame]): What `settle_csv_types`
            returned for them, or frames with those schemas.
        column (str): The column, under the name the comparison pairs it by.

    Returns:
        str: Sentences that follow a warning, each opening with a space, or
            no text when no CSV side's own rule made the column text.
    """
    reasons: list[str] = []
    for label, config, frame in zip(("source", "target"), sources, frames, strict=True):
        if not _is_csv(config):
            continue
        side = _side(diff, config, frame, renames=label == "source")
        stored = side.stored.get(column)
        if stored is None or stored not in side.by_rule or side.schema[stored] != pl.String:
            continue
        reasons.append(
            f" The {label}'s csv file reads '{stored}' as text because "
            f"{CSVLoader().why_text(config, stored)}."
        )
    if not reasons:
        return ""
    return "".join(reasons) + (
        " To compare the column as numbers, name its type in the options of each csv file "
        "named here, as schema_overrides does with Float64. A value that is no number then "
        "stops the run, unless the reader option null_values names it."
    )


def csv_dates_reason(
    diff: DiffConfig,
    sources: tuple[SourceRef, SourceRef],
    frames: tuple[pl.LazyFrame, pl.LazyFrame],
    column: str,
) -> str:
    """Say which side `try_parse_dates` read a compared column of as dates, and what to do.

    A `datetime_format` on such a column reads the other side's text alone,
    since the file's dates are read before any rule. `try_parse_dates` reads
    a date day first, so a format that puts the month first then differs from
    the same cells on every row, and the warning about the format ends with this.

    Args:
        diff (DiffConfig): The comparison's settings, for how names pair.
        sources (tuple[SourceRef, SourceRef]): The source side and the target side.
        frames (tuple[pl.LazyFrame, pl.LazyFrame]): What `settle_csv_types`
            returned for them, or frames with those schemas.
        column (str): The column, under the name the comparison pairs it by.

    Returns:
        str: Sentences that follow a warning, or no text when no CSV side
            holds the column as a date or a timestamp that the option read.
    """
    for label, config, frame in zip(("source", "target"), sources, frames, strict=True):
        if not _is_csv(config):
            continue
        side = _side(diff, config, frame, renames=label == "source")
        stored = side.stored.get(column)
        if stored in side.by_rule and isinstance(side.schema[stored], (pl.Date, pl.Datetime)):
            return (
                f"try_parse_dates read '{stored}' of the {label}'s csv file as dates before any "
                "rule, and takes 01/02/2026 for 1 February whatever the format says. If that "
                f"file writes its dates in the format, name '{stored}' as String under "
                "schema_overrides in its options, so the format reads both sides."
            )
    return ""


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
