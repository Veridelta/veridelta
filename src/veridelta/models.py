# Copyright 2026 The Veridelta Contributors
# SPDX-License-Identifier: Apache-2.0

"""Configuration and result models.

The Pydantic models here define every configuration setting, in YAML or in
Python, and the results a comparison returns.
"""

import math
import os
import re
import warnings
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Annotated, Any, Final, Literal, cast
from urllib.parse import urlsplit, urlunsplit

import polars as pl
from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    ValidationError,
    ValidationInfo,
    ValidatorFunctionWrapHandler,
    computed_field,
    field_validator,
    model_validator,
)
from pydantic_core import PydanticCustomError

from veridelta._terminal import printable
from veridelta.exceptions import ConfigError

if TYPE_CHECKING:
    import pandas as pd  # pyright: ignore[reportMissingTypeStubs] - no pandas-stubs

_CONTAINER_SCHEMES: Final[frozenset[str]] = frozenset({"abfs", "abfss", "wasb", "wasbs"})
"""Azure schemes whose `container@account` user part names a container, not a login."""


def _has_hidden_user_part(location: str, netloc: str) -> bool:
    """Tell whether a URL holds an `@` past the host part its parser found.

    An unencoded `/`, `?`, or `#` in a password ends the host part early, so
    the parser sees no password, and the `@` that ends it lands in the path,
    query, or fragment.
    """
    return location.count("@") > netloc.count("@")


def redacted_location(location: str) -> str | None:
    """Return a path or URL with anything secret left out, safe to print or log.

    A URL keeps its scheme, host, and path. Its query goes, since it can hold a
    token or the signature of a pre-signed link, and so does its user part,
    which can hold a login, unless an Azure scheme names a container there. A
    URL with an `@` past its host part comes back as None, since that `@` can
    end a password that holds an unencoded `/`, `?`, or `#`. A path on this
    machine comes back as it is.

    Args:
        location (str): A file path, or the URL of a file or a table.

    Returns:
        str | None: The location without its secrets, or None when it does not
            parse as a URL or has an `@` past its host part.

    Examples:
        >>> redacted_location("s3://bucket/events.parquet?X-Amz-Signature=abc")
        's3://bucket/events.parquet'
        >>> redacted_location("abfss://lake@account.dfs.core.windows.net/events")
        'abfss://lake@account.dfs.core.windows.net/events'
    """
    try:
        parts = urlsplit(location)
    except ValueError:
        return None
    # A one-letter scheme with no host part is a Windows drive, as in C:\me@corp\orders.csv.
    if (len(parts.scheme) > 1 or parts.netloc) and _has_hidden_user_part(location, parts.netloc):
        return None
    if not (parts.scheme and parts.netloc):
        return location
    user, _, host = parts.netloc.rpartition("@")
    if user and parts.scheme in _CONTAINER_SCHEMES and ":" not in user:
        host = f"{user}@{host}"
    return urlunsplit((parts.scheme, host, parts.path, "", ""))


SQL_IDENTIFIER_SEGMENT_PATTERN = r"^[A-Za-z_][A-Za-z0-9_]*$"
"""Unquoted SQL identifier: letter or underscore, then alphanumeric or underscore."""

SQL_IDENTIFIER_SEGMENT = re.compile(SQL_IDENTIFIER_SEGMENT_PATTERN)
"""Compiled allowlist applied by the warehouse SQL compiler before quoting."""

SQL_RELATION_PATTERN = r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){0,2}$"
"""Warehouse table path: one to three identifier segments joined by dots."""

BIGQUERY_TABLE_PATTERN = r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$"
"""BigQuery table path: a table, or a dataset and table. The project is set
separately, since project ids may hold hyphens, which an identifier may not."""

BIGQUERY_PROJECT_PATTERN = r"^[a-z][a-z0-9-]{4,28}[a-z0-9]$"
"""Google Cloud project id: six to thirty lowercase letters, digits, or hyphens,
starting with a letter and not ending with a hyphen. Older domain-scoped ids,
such as `example.com:project`, are refused rather than guessed at."""

SourceType = Literal[
    "csv",
    "parquet",
    "json",
    "ndjson",
    "arrow",
    "avro",
    "excel",
]
"""File formats Veridelta can read.

Exactly the set `LoaderFactory` implements. Delta Lake is not here: it is a
table format, read through the `delta` source type rather than as a file.
"""

_SUFFIX_FORMATS: dict[str, SourceType] = {
    ".csv": "csv",
    ".parquet": "parquet",
    ".pq": "parquet",
    ".json": "json",
    ".ndjson": "ndjson",
    ".jsonl": "ndjson",
    ".arrow": "arrow",
    ".ipc": "arrow",
    ".feather": "arrow",
    ".avro": "avro",
    ".xlsx": "excel",
    ".xls": "excel",
}
"""The format each file suffix names, in lowercase. A suffix not here keeps the default."""


def normalize_column_name(name: str) -> str:
    """Strip and lowercase a column name, as `normalize_column_names` asks.

    Args:
        name (str): A header, or a name a configuration gives.

    Returns:
        str: The name the engine compares by.
    """
    return name.strip().lower()


def mismatch_ratio_of(mismatches: int, source_rows: int) -> float:
    """Divide the mismatches by the source row count, which the threshold applies to.

    Args:
        mismatches (int): Added, removed, and changed rows together.
        source_rows (int): The rows the source holds. An empty source counts as one.

    Returns:
        float: The ratio, which can exceed 1.
    """
    return float(mismatches) / float(max(source_rows, 1))


def infer_format(path: str) -> SourceType | None:
    """Return the format a path's suffix names, or None when the suffix says nothing.

    The suffix is the file name's, after any `?` query or `#` fragment is
    dropped, and its case does not matter: `data.PARQUET?version=3` names `parquet`.
    """
    name = path.split("?", 1)[0].split("#", 1)[0].replace("\\", "/").rsplit("/", 1)[-1]
    return _SUFFIX_FORMATS.get(PurePosixPath(name).suffix.lower())


SchemaMode = Literal[
    "exact",
    "allow_additions",
    "allow_removals",
    "intersection",
]
"""How strictly the two datasets' columns must agree.

- `exact`, the default: both sides have the same columns, in any order, once
  ignored columns are left out.
- `allow_additions`: the target may add columns, but keeps every source column.
- `allow_removals`: the target may drop columns, but adds none.
- `intersection`: compare only the columns on both sides.

Whatever the mode, a run that leaves a column out as one-sided compares at
least one column besides the primary keys, or it stops.
"""

SentinelValue = str | int | float | bool
"""One `null_values` entry, which keeps the type written in the config.

In YAML, `-999` is an integer sentinel and `"-999"` a text one. Each applies only
to columns of a matching type.
"""

ArtifactFormat = Literal[
    "csv",
    "parquet",
    "json",
    "ndjson",
    "arrow",
]
"""File format for exported discrepancy artifacts.

A closed set that matches the engine's writers, so a typo fails when the config
loads instead of after the comparison runs. Excel can be read but not written:
writing a workbook needs another dependency.
"""

CastTarget = Literal[
    "Int64",
    "Float64",
    "String",
    "Boolean",
    "Date",
    "Datetime",
]
"""Polars type a column may be cast to before comparison.

A closed set rather than a free-form name, for two reasons. A typo fails when
the config loads instead of skipping the cast. And the SQL compiler renders
this field into `CAST(x AS <type>)`, where a type name cannot be quoted or
bound, so only a closed set keeps configuration text out of the SQL. Every
member maps to a fixed keyword in each dialect.
"""

WhitespaceMode = Literal[
    "none",
    "left",
    "right",
    "both",
]
"""Which ends of a string to strip whitespace from.

- `none`: strip nothing.
- `left`: strip leading whitespace.
- `right`: strip trailing whitespace.
- `both`: strip both ends.
"""


class SourceConfig(BaseModel):
    """Settings for a file source.

    Attributes:
        type (Literal["file"]): Source kind. A YAML file source may omit it.
        path (str): Local path or URI of the file.
        format (SourceType): File format, such as `parquet`. When absent, the path's
            suffix decides it, and `csv` is the default for a suffix Veridelta does
            not know.
        options (dict[str, Any]): Keyword arguments for the Polars reader, such as
            `{'separator': ';'}`. A nested `storage_options` map is left out when the
            config is printed, but kept by `model_dump()`, which the reader needs.
    """

    # Reader options can carry object-store credentials, which Pydantic would
    # otherwise quote in its errors.
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)

    type: Literal["file"] = Field("file", description="Discriminator for file-backed sources.")
    path: str = Field(..., description="File system path or URI to the data.")
    format: SourceType = Field(
        "csv",
        description=(
            "The format of the file. When absent, the path's suffix decides it, and csv "
            "is the default for a suffix Veridelta does not know."
        ),
    )
    options: dict[str, Any] = Field(
        default_factory=dict,
        description=(
            "Options for the format's Polars reader, such as {'separator': ';'}. A name the "
            "reader does not take is refused, and so is ignore_errors. schema and "
            "schema_overrides name each type as cast_to does, such as String."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _format_from_suffix(cls, data: Any) -> Any:
        """Fill an absent `format` from the path's suffix.

        A `format` the user wrote always wins. A suffix Veridelta does not know
        leaves the key absent, so the default applies and the error for a
        missing primary key can say that `format` is not set.
        """
        if not isinstance(data, dict):
            return data
        values = cast("dict[str, Any]", data)
        if "format" in values:
            return values
        inferred = infer_format(str(values.get("path", "")))
        return values if inferred is None else {**values, "format": inferred}

    @field_validator("format", mode="wrap")
    @classmethod
    def _format_the_suffix_names(
        cls, value: Any, handler: ValidatorFunctionWrapHandler, info: ValidationInfo
    ) -> SourceType:
        """Name the format the path's suffix names, when `format` is not one Veridelta reads.

        The nearest spelling can be the wrong format: `parquett` on a `.csv` file
        means csv, not parquet. The error keeps Pydantic's type and location.
        """
        try:
            return cast("SourceType", handler(value))
        except ValidationError as exc:
            path = info.data.get("path")
            named = infer_format(path) if isinstance(path, str) else None
            if named is None:
                raise
            raise PydanticCustomError(
                "literal_error",
                "{message}. The path's suffix names {named}. "
                "Set format to {named}, or leave format out.",
                {"message": exc.errors()[0]["msg"], "named": named},
            ) from exc

    @model_validator(mode="after")
    def _refuse_options_that_hide_values(self) -> "SourceConfig":
        """Refuse a reader option that reads a value as empty where it does not fit its column.

        Two empty values match, so a difference between two such values would
        pass. `ignore_errors` does that in every reader that takes it, and
        Polars' own errors recommend it. An Excel sheet typed from its first
        rows does the same to a later cell. A CSV file read as `utf8-lossy`
        holds one replacement character for every byte that is not UTF-8, so
        two different characters match the same way.
        """
        if self.options.get("ignore_errors"):
            raise ValueError(
                "The reader option ignore_errors is refused. It reads each value that does "
                "not fit its column's type as empty, on both sides, and two empty values "
                "match, so a difference between them would pass. Remove it. A CSV column "
                "that mixes numbers and text is read as text, and schema_overrides gives a "
                "column a type by name."
            )
        if self.options.get("encoding") == "utf8-lossy":
            raise ValueError(
                "The reader option encoding: utf8-lossy is refused. It reads every byte that "
                "is not UTF-8 as one replacement character, on both sides, so two different "
                "characters would match. Set encoding to the encoding the file was written "
                "in, such as windows-1252, or to latin-1, which reads every byte as a "
                "character of its own."
            )
        if self.format == "excel" and self.options.get("infer_schema_length") is not None:
            raise ValueError(
                "The reader option infer_schema_length is refused for an Excel file. A cell "
                "past those rows that does not fit its column's type is read as empty, with "
                "no error, on both sides, and two empty values match. Remove it: every row "
                "of the sheet then decides each column's type."
            )
        return self

    def __repr_args__(self) -> Iterable[tuple[str | None, Any]]:
        """Leave object-store credentials out of the printed reader options.

        A cloud path's credentials travel in a nested `storage_options` map.
        Printing drops that one key and keeps the other options, which are the
        useful part when debugging. `repr()`, `str()`, and rich displays all
        read from here, while `model_dump()` and the reader get the full map.

        Yields:
            tuple[str | None, Any]: Each field name with the value to print.
        """
        for name, value in super().__repr_args__():
            if name == "options" and "storage_options" in self.options:
                yield (
                    name,
                    {key: item for key, item in self.options.items() if key != "storage_options"},
                )
            else:
                yield name, value


def _reject_non_finite_sentinels(values: Iterable[SentinelValue] | None) -> None:
    """Reject NaN and infinity in a sentinel list."""
    for value in values or ():
        if isinstance(value, float) and not math.isfinite(value):
            raise ValueError(
                f"null_values cannot contain the non-finite value {value!r}. "
                "NaN never compares equal, and infinities have no SQL literal."
            )


class DiffRule(BaseModel):
    """Overrides for one or more columns, chosen by exact name or by pattern.

    Each setting runs at a fixed stage of the
    [transform order](https://veridelta.github.io/veridelta/rules/#transform-order),
    the same in a local run and in a warehouse.

    Attributes:
        column_names (list[str]): Exact source column names the rule governs.
        pattern (str | None): Regular expression that selects columns by name, such
            as `^AMT_.*`.
        absolute_tolerance (float | None): Largest absolute difference that still
            matches, for numeric columns. Must be finite.
        relative_tolerance (float | None): Largest difference relative to the source
            value that still matches, such as `0.01` for 1%. Must be finite. Neither
            tolerance forgives a non-finite value: NaN matches only NaN, and an
            infinity only itself.
        max_levenshtein_distance (int | None): Most single-character insertions,
            deletions, and substitutions that still match, for columns compared as
            text. Needs the `fuzzy` extra locally.
        min_jaro_winkler_similarity (float | None): Lowest Jaro-Winkler similarity,
            above 0 and at most 1, that still matches, for columns compared as text.
            Needs the `fuzzy` extra, and runs locally only: warehouse pushdown refuses
            it before any query runs. A rule sets at most one of the two limits.
        case_insensitive (bool | None): Whether to ignore case in text.
        whitespace_mode (WhitespaceMode | None): Which ends of text to strip
            whitespace from.
        regex_replace (dict[str, str] | None): `{pattern: replacement}` pairs applied
            to text columns.
        pad_zeros (int | None): Width to left-pad values to with zeros, such as `5`
            for `00123`. Other types become text first, so a numeric `123` matches a
            text `'00123'`.
        value_map (dict[str, str] | None): Source values to translate to target
            values before comparison, such as `{'M': 'Male'}`.
        null_values (list[SentinelValue] | None): Values to read as NULL, such as
            `['N/A', -999, false]`. Each applies only to columns whose type can hold
            it: text reaches string, categorical, and enum columns, numbers reach
            numeric columns, decimals included, and booleans reach boolean columns.
            An explicit rule whose sentinels fit the column's type on neither side
            raises `ConfigError`.
        treat_null_as_equal (bool | None): Whether two NULLs match.
        datetime_format (str | None): Format for `strptime`, such as
            `%Y-%m-%d %H:%M:%S`, that parses text columns into datetimes. A value the format
            does not fit stops the run with a `DataIntegrityError`, since read as NULL it
            would match every other such value; `null_values` maps a placeholder to null
            first. Pushdown translates the directives from a fixed table and
            raises `ConfigError` for any directive outside it.
        timezone (str | None): Timezone to convert timestamps to, such as `UTC`. The
            column must be timezone-aware once parsed: a naive timestamp raises
            `ConfigError` instead of being assigned a guessed zone.
        cast_to (CastTarget | None): Polars type to cast the column to, such as
            `Float64`. A closed set, so a typo fails when the config loads.
        ignore (bool): Whether to leave the column out of the comparison. Defaults
            to False.
        rename_to (str | None): Target column name, when it differs from the source.
            Valid only when `column_names` holds exactly one name.
    """

    model_config = ConfigDict(extra="forbid")

    column_names: list[str] = Field(
        default_factory=list, description="Exact names of the columns in the source."
    )
    pattern: str | None = Field(
        default=None, description="Regex pattern that selects columns by name, such as '^AMT_.*'."
    )

    absolute_tolerance: float | None = Field(
        default=None,
        ge=0.0,
        strict=True,
        allow_inf_nan=False,
        description="Absolute tolerance for numeric differences.",
    )
    relative_tolerance: float | None = Field(
        default=None,
        ge=0.0,
        strict=True,
        allow_inf_nan=False,
        description="Relative tolerance, such as 0.01 for 1%.",
    )
    max_levenshtein_distance: int | None = Field(
        default=None,
        ge=1,
        strict=True,
        description="Most character edits between two text values that still match.",
    )
    min_jaro_winkler_similarity: float | None = Field(
        default=None,
        gt=0.0,
        le=1.0,
        strict=True,
        allow_inf_nan=False,
        description="Lowest Jaro-Winkler similarity between two text values that still matches.",
    )

    case_insensitive: bool | None = Field(
        default=None, description="Ignore case for string comparisons."
    )
    whitespace_mode: WhitespaceMode | None = Field(
        default=None,
        description="Whitespace stripping mode: 'none', 'left', 'right', or 'both'.",
    )
    regex_replace: dict[str, str] | None = Field(
        default=None,
        description="Dictionary of {regex_pattern: replacement_string} to sanitize text.",
    )
    pad_zeros: int | None = Field(
        default=None,
        ge=0,
        strict=True,
        description="Left-pad numeric strings to this length, such as 5 for '00123'.",
    )

    value_map: dict[str, str] | None = Field(
        default=None,
        description="Source values to translate to target values, such as {'M': 'Male'}.",
    )
    null_values: list[SentinelValue] | None = Field(
        default=None,
        strict=True,
        description="Values to read as NULL, such as ['N/A', -999, false].",
    )
    treat_null_as_equal: bool | None = Field(
        default=None, description="Treat missing values (NULL/None) in both sources as a match."
    )

    datetime_format: str | None = Field(
        default=None, description="Format for strptime, such as '%Y-%m-%d %H:%M:%S'."
    )
    timezone: str | None = Field(
        default=None, description="Target timezone to normalize dates to before comparison."
    )

    cast_to: CastTarget | None = Field(
        default=None,
        description="Polars type to cast the column to, such as 'Float64'.",
    )
    ignore: bool = Field(
        default=False, description="Whether to leave this column out of the comparison."
    )
    rename_to: str | None = Field(
        default=None,
        description="Name in target dataset if different (use only for single columns).",
    )

    @field_validator("pattern")
    @classmethod
    def validate_pattern(cls, v: str | None) -> str | None:
        """Reject a `pattern` that is not a valid regular expression.

        Args:
            v (str | None): Configured pattern.

        Returns:
            str | None: The pattern, unchanged.

        Raises:
            ValueError: If the pattern does not compile.
        """
        if v is not None:
            try:
                re.compile(v)
            except re.error as err:
                raise ValueError(f"Invalid regex pattern '{v}': {err}") from err
        return v

    @field_validator("null_values")
    @classmethod
    def validate_null_values(cls, v: list[SentinelValue] | None) -> list[SentinelValue] | None:
        """Reject a sentinel that can never match, such as NaN.

        Args:
            v (list[SentinelValue] | None): Configured sentinels.

        Returns:
            list[SentinelValue] | None: The sentinels, unchanged.

        Raises:
            ValueError: If any entry is a non-finite float.
        """
        _reject_non_finite_sentinels(v)
        return v

    @field_validator("regex_replace")
    @classmethod
    def validate_regex_replace(cls, v: dict[str, str] | None) -> dict[str, str] | None:
        """Reject a `regex_replace` key that is not a valid regular expression.

        Args:
            v (dict[str, str] | None): Patterns and their replacements.

        Returns:
            dict[str, str] | None: The mapping, unchanged.

        Raises:
            ValueError: If a pattern does not compile.
        """
        if v is not None:
            for pattern in v:
                try:
                    # Python warns that a set inside a class, such as `[[:alpha:]]`, may change
                    # meaning in its own `re`. Polars reads the pattern, so the warning says
                    # nothing about a run, and it would print on each one.
                    with warnings.catch_warnings():
                        warnings.simplefilter("ignore", FutureWarning)
                        re.compile(pattern)
                except re.error as err:
                    raise ValueError(f"Invalid regex replace pattern '{pattern}': {err}") from err
        return v

    @model_validator(mode="after")
    def validate_similarity_measure(self) -> "DiffRule":
        """Reject a rule that sets both text similarity limits.

        Returns:
            DiffRule: The validated rule.

        Raises:
            ValueError: If both `max_levenshtein_distance` and
                `min_jaro_winkler_similarity` are set.
        """
        if (
            self.max_levenshtein_distance is not None
            and self.min_jaro_winkler_similarity is not None
        ):
            raise ValueError(
                "Set max_levenshtein_distance or min_jaro_winkler_similarity, not both: "
                "a rule compares text with one similarity measure."
            )
        return self


class DiffConfig(BaseModel):
    """Settings and rules for one comparison.

    Attributes:
        primary_keys (list[str]): Columns that join the datasets. At least one is
            required, and together they must be unique in each dataset.
        schema_mode (SchemaMode): How strictly the two sides' columns must agree.
            Defaults to `exact`, so a column on one side only stops the run
            unless a rule ignores it.
        strict_types (bool): Whether a column stored as different types on the two
            sides fails every row. Defaults to False, which compares such a column
            anyway: two numeric types compare by exact value, so an integer `10` and
            a float `10.7` differ, and any other pair converts the target to the
            source type, where a value matches only when it converts back to
            itself. A timestamp with a timezone against one without raises
            `ConfigError`, since no zone is assumed for the other side.
        normalize_column_names (bool): Whether to strip whitespace from column
            names and lowercase them before alignment. Defaults to False.
        default_absolute_tolerance (float): Absolute tolerance for numeric columns
            whose rule sets none. Defaults to 0.
        default_relative_tolerance (float): Relative tolerance for numeric columns
            whose rule sets none. Defaults to 0.
        default_treat_null_as_equal (bool): Whether two NULLs match in columns whose
            rule does not say. Defaults to True.
        default_whitespace_mode (WhitespaceMode): Whitespace mode for text columns
            whose rule sets none. Defaults to `none`.
        default_null_values (list[SentinelValue]): Values to read as NULL in every
            column. Each applies only to columns whose type can hold it, and the
            rest are skipped without an error.
        rules (list[DiffRule]): Per-column overrides. A rule naming a column wins
            over a `pattern` rule.
        threshold (float): Largest share of mismatched rows, from 0 to 1, that
            still counts as a match. Defaults to 0.
        report_top_columns_limit (int): Most drifted columns to list in
            `report_summary` and the Markdown summary. Defaults to 5.
        pushdown_sample_rows (int): Changed rows a pushdown run fetches with both
            sides' values, so the HTML report and the result can show values
            instead of keys. Defaults to 0, which fetches none, so no value leaves
            the warehouse. A local run holds every row already.
        count_forgiven_values (bool): Whether a local run counts, per column
            with a rule, the values its rules made match although the original
            values differ. Off by default: each such column keeps a copy of its
            original values through the join, which costs memory and some run
            time. Pushdown never counts.
        output_path (str | None): Folder to write the added, removed, and changed
            rows to. None, the default, writes nothing.
        output_format (ArtifactFormat): File format of those rows. Defaults to
            `parquet`.
    """

    model_config = ConfigDict(extra="forbid")

    primary_keys: list[str] = Field(
        ..., min_length=1, description="Columns used to join datasets (at least one)."
    )

    schema_mode: SchemaMode = Field(
        default="exact",
        description=(
            "Which columns the two sides must share: 'exact', 'allow_additions', "
            "'allow_removals', or 'intersection'. Under 'exact', a column on one side only "
            "stops the run unless a rule ignores it."
        ),
    )
    strict_types: bool = Field(
        default=False,
        description=(
            "Whether differing column types fail every row. If False, numeric types compare "
            "by exact value, and other types convert the target to the source type, where a "
            "value matches only when it converts back to itself."
        ),
    )

    normalize_column_names: bool = Field(
        default=False,
        description="Whether to strip whitespace from column names and lowercase them.",
    )

    default_absolute_tolerance: float = Field(
        default=0.0,
        ge=0.0,
        strict=True,
        allow_inf_nan=False,
        description="Global absolute tolerance for numeric columns.",
    )
    default_relative_tolerance: float = Field(
        default=0.0,
        ge=0.0,
        strict=True,
        allow_inf_nan=False,
        description="Global relative tolerance for numeric columns.",
    )
    default_treat_null_as_equal: bool = Field(
        default=True, description="Globally treat NULL == NULL as a match."
    )
    default_whitespace_mode: WhitespaceMode = Field(
        default="none",
        description="Global string whitespace stripping mode: 'none', 'left', 'right', or 'both'.",
    )
    default_null_values: list[SentinelValue] = Field(
        default_factory=list[SentinelValue],
        strict=True,
        description="Global list of values to coerce to NULL, applied per matching dtype.",
    )

    rules: list[DiffRule] = Field(default_factory=list[DiffRule], description="Column overrides.")

    threshold: float = Field(
        default=0.0, ge=0.0, le=1.0, description="Allowed mismatch ratio (0.0 to 1.0)."
    )

    report_top_columns_limit: int = Field(
        default=5,
        ge=0,
        description="Max number of top drifted columns to show in the report summary.",
    )

    pushdown_sample_rows: int = Field(
        default=0,
        ge=0,
        strict=True,
        description=(
            "Pushdown only: fetch up to this many changed rows with both "
            "sides' values. 0 fetches none, so no value leaves the warehouse."
        ),
    )

    count_forgiven_values: bool = Field(
        default=False,
        strict=True,
        description=(
            "Local runs only: count, per column with a rule, the values its rules made "
            "match although the original values differ. Costs memory and some run time."
        ),
    )

    output_path: str | None = Field(
        default=None, description="Directory to write discrepancy artifacts to."
    )
    output_format: ArtifactFormat = Field(
        default="parquet",
        description="File format for exported discrepancy artifacts, such as 'parquet'.",
    )

    @field_validator("default_null_values")
    @classmethod
    def validate_default_null_values(cls, v: list[SentinelValue]) -> list[SentinelValue]:
        """Reject a default sentinel that can never match, such as NaN.

        Args:
            v (list[SentinelValue]): Configured default sentinels.

        Returns:
            list[SentinelValue]: The sentinels, unchanged.

        Raises:
            ValueError: If any entry is a non-finite float.
        """
        _reject_non_finite_sentinels(v)
        return v

    @model_validator(mode="after")
    def apply_schema_normalization(self) -> "DiffConfig":
        r"""Lowercase and strip configured column names when normalization is enabled.

        Keys, rule `column_names`, and `rename_to` are normalized the same way
        the engine normalizes headers, so every name still refers to a column.
        A `pattern` is left alone: lowercasing a regex changes what it means
        (`\D` is not `\d`), so patterns are written against the lowercase names.
        Rules are copied rather than edited, since the caller may still hold them.

        Returns:
            DiffConfig: The configuration with normalized names.
        """
        if self.normalize_column_names:
            self.primary_keys = [normalize_column_name(pk) for pk in self.primary_keys]
            self.rules = [
                rule.model_copy(
                    update={
                        "column_names": [normalize_column_name(col) for col in rule.column_names],
                        "rename_to": rule.rename_to and normalize_column_name(rule.rename_to),
                    }
                )
                for rule in self.rules
            ]

        return self


class HashedFile(BaseModel):
    """A file a run read: the path it was given, and the SHA-256 of its bytes.

    Attributes:
        path (str): The path as given on the command line, so a relative path
            stays relative and names no folder outside the project.
        sha256 (str): The SHA-256 of the file's bytes, as 64 lowercase hex
            digits, the form `sha256sum` prints.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    path: str = Field(..., description="The path as given on the command line.")
    sha256: str = Field(
        ...,
        pattern=r"^[0-9a-f]{64}$",
        description="The SHA-256 of the file's bytes, as `sha256sum` prints it.",
    )


class ComparedSide(BaseModel):
    """One side a run compared: its source type, and its name with anything secret left out.

    Attributes:
        type (str): The side's `type` in the configuration, such as `file`,
            `delta`, or `snowflake`.
        name (str | None): The file's path, or the table's URI or name. A URL
            holds no query and no login. A warehouse, database, or DuckDB
            table is named as configured, without its connection. None for a
            `query`, whose text is never recorded, and for a location that
            cannot be shown without a secret.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    type: str = Field(
        ...,
        pattern=r"^[a-z][a-z0-9_]*$",
        description="The side's `type` in the configuration.",
    )
    name: str | None = Field(
        default=None,
        description="The path, URI, or table, without a query or a login, or null for a query.",
    )


class RunProvenance(BaseModel):
    """What a run read and where it ran, so a verdict can be traced to its inputs.

    Git and GitHub keep who changed a rule and who approved a run. The hashes
    and the commit here tie a verdict to them: a reviewer recomputes a hash, or
    opens the commit, to check that the report judged what was approved. The
    sides, the keys, the engine, and the versions say what was compared and
    what computed the verdict. They name the data and do not fingerprint it: a
    file or a table that changes under one name reads the same here. A field
    stays empty when its source is missing, such as git outside a repository.

    Attributes:
        veridelta_version (str): The Veridelta release that ran.
        started_at (datetime): When the run started, with its time zone.
        finished_at (datetime | None): When the comparison finished, with its
            time zone, or None on a record that was not stamped.
        source (ComparedSide | None): The source side's type and name.
        target (ComparedSide | None): The target side's type and name.
        primary_keys (tuple[str, ...] | None): The key columns, as the
            configuration names them.
        engine (Literal["local", "pushdown"] | None): `local` for a comparison
            in Polars, `pushdown` for one inside the database or warehouse.
        dialect (str | None): The SQL dialect a pushdown run compiled to, such
            as `snowflake` or `postgres`, or None for a local run.
        python_version (str | None): The Python release that ran, such as
            `3.12.3`.
        polars_version (str | None): The Polars release that ran.
        platform (str | None): The operating system and machine type, as
            Python's `platform.platform()` names them. It holds no host name.
        config_file (HashedFile | None): The configuration file, or None for a
            run of two files and `--key`.
        baseline_file (HashedFile | None): The `--baseline` file, or None.
        commit_sha (str | None): The commit checked out where the run started,
            or GitHub Actions' `GITHUB_SHA` without git.
        working_tree_clean (bool | None): Whether no tracked file differed from
            that commit, or None when git could not tell.
        ci_run_url (str | None): The GitHub Actions run, over https, or None
            outside one. It holds no space, quote, bracket, or parenthesis, so it
            links safely in Markdown and HTML.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    veridelta_version: str = Field(..., description="The Veridelta release that ran.")
    started_at: AwareDatetime = Field(..., description="When the run started, with its time zone.")
    finished_at: AwareDatetime | None = Field(
        default=None, description="When the comparison finished, with its time zone, or null."
    )
    source: ComparedSide | None = Field(
        default=None, description="The source side's type and name, or null."
    )
    target: ComparedSide | None = Field(
        default=None, description="The target side's type and name, or null."
    )
    primary_keys: tuple[str, ...] | None = Field(
        default=None, description="The key columns, as the configuration names them, or null."
    )
    engine: Literal["local", "pushdown"] | None = Field(
        default=None,
        description="`local` for a comparison in Polars, `pushdown` for one inside the database.",
    )
    dialect: str | None = Field(
        default=None,
        pattern=r"^[a-z][a-z0-9_]*$",
        description="The SQL dialect a pushdown run compiled to, or null for a local run.",
    )
    python_version: str | None = Field(
        default=None, description="The Python release that ran, or null."
    )
    polars_version: str | None = Field(
        default=None, description="The Polars release that ran, or null."
    )
    platform: str | None = Field(
        default=None,
        description="The operating system and machine type, with no host name, or null.",
    )
    config_file: HashedFile | None = Field(
        default=None, description="The configuration file, or null for a run of two files."
    )
    baseline_file: HashedFile | None = Field(
        default=None, description="The `--baseline` file, or null."
    )
    commit_sha: str | None = Field(
        default=None,
        pattern=r"^([0-9a-f]{40}|[0-9a-f]{64})$",
        description="The commit checked out where the run started, or null.",
    )
    working_tree_clean: bool | None = Field(
        default=None,
        description="Whether no tracked file differed from the commit, or null when unknown.",
    )
    ci_run_url: str | None = Field(
        default=None,
        pattern=r"^https://[^\s\"'<>()\[\]`]+$",
        description="The GitHub Actions run, or null outside one.",
    )


class DiffSummary(BaseModel):
    """Counts and verdict for one comparison.

    Attributes:
        total_rows_source (int): Rows in the source dataset.
        total_rows_target (int): Rows in the target dataset.
        added_count (int): Rows only in the target.
        removed_count (int): Rows only in the source.
        changed_count (int): Rows in both datasets with at least one differing
            column.
        column_mismatches (dict[str, int]): Mismatched rows per compared column.
        is_match (bool): Whether the mismatch ratio is within `threshold`.
        threshold (float): The largest mismatch ratio that counts as a match, as
            the configuration set it. Zero, the default, passes only a perfect
            match.
        accepted_count (int): Rows of drift a baseline accepted, which the counts
            above leave out. Zero without `--baseline`.
        compared_columns (list[str]): The columns the run compared, in source
            order, under their target names. The primary keys pair the rows
            and are not among them.
        ignored_columns (list[str]): The columns an `ignore` rule left out, on
            either side, under their target names.
        source_only_columns (list[str]): The columns only the source has, which
            `schema_mode` let the run leave out.
        target_only_columns (list[str]): The columns only the target has, which
            `schema_mode` let the run leave out.
        provenance (RunProvenance | None): What the run read and where it ran.
            `veridelta run` fills it, and a run from Python leaves it None.
        total_mismatches (int): Added, removed, and changed rows together.
        mismatch_ratio (float): `total_mismatches` divided by the source row count.
        match_rate_percentage (float): Match rate as a percentage, such as `99.98`.
        is_perfect_match (bool): Whether nothing mismatched in what the run
            compared, once accepted drift is left out.
        is_complete_match (bool): Whether nothing mismatched, no column was left
            out or ignored, and no baseline accepted drift.
        columns_not_compared (int): How many columns the run left out: the
            ignored ones and those on one side only. Left out of JSON.
        volume_shift (int): Target rows minus source rows.
        report_summary (str): Plain-text report for CI logs.
        report_limit (int): Most columns `report_summary` lists. Left out of JSON.
        artifacts_written (bool): Whether artifacts were written to `output_path`.
            Pushdown writes primary keys only, under `_pks_only` file names. Left
            out of JSON.
    """

    model_config = ConfigDict(extra="forbid")

    total_rows_source: int
    total_rows_target: int
    added_count: int
    removed_count: int
    changed_count: int
    column_mismatches: dict[str, int] = Field(default_factory=dict)
    is_match: bool
    threshold: float = Field(default=0.0, ge=0.0, le=1.0)
    accepted_count: int = Field(default=0, ge=0)
    compared_columns: list[str] = Field(
        default_factory=list[str],
        description="The columns compared, in source order, under their target names.",
    )
    ignored_columns: list[str] = Field(
        default_factory=list[str],
        description="The columns an `ignore` rule left out, on either side.",
    )
    source_only_columns: list[str] = Field(
        default_factory=list[str],
        description="The columns only the source has, which were not compared.",
    )
    target_only_columns: list[str] = Field(
        default_factory=list[str],
        description="The columns only the target has, which were not compared.",
    )
    provenance: RunProvenance | None = None

    report_limit: int = Field(default=5, exclude=True)
    artifacts_written: bool = Field(default=False, exclude=True)

    @computed_field
    @property
    def total_mismatches(self) -> int:
        """Count added, removed, and changed rows together.

        Returns:
            int: The total.
        """
        return self.added_count + self.removed_count + self.changed_count

    @computed_field
    @property
    def mismatch_ratio(self) -> float:
        """Divide the mismatches by the source row count.

        Returns:
            float: The ratio, which can exceed 1.
        """
        return mismatch_ratio_of(self.total_mismatches, self.total_rows_source)

    @computed_field
    @property
    def match_rate_percentage(self) -> float:
        """Express the match rate as a percentage, never below zero.

        The mismatch ratio counts added and removed rows over the source rows,
        so it can pass 1 when most keys miss. The rate then stays at 0 and
        the counts say how far apart the two sides are. A run with any
        mismatch reads at most `99.99`, so rounding never shows `100.0`
        beside a row that differs.

        Returns:
            float: The percentage, rounded to two decimal places, such as `99.98`.
        """
        rate = round(max(0.0, 1.0 - self.mismatch_ratio) * 100.0, 2)
        return min(rate, 99.99) if self.total_mismatches else rate

    @computed_field
    @property
    def is_perfect_match(self) -> bool:
        """Return whether nothing mismatched under the configured rules.

        It speaks for what the run compared: columns left out and drift a
        baseline accepted do not count against it. `is_complete_match` does
        count them.

        Returns:
            bool: Whether `total_mismatches` is zero.
        """
        return self.total_mismatches == 0

    @property
    def columns_not_compared(self) -> int:
        """Count the columns the run left out: ignored, or on one side only.

        Returns:
            int: The ignored, source-only, and target-only columns together.
        """
        return (
            len(self.ignored_columns)
            + len(self.source_only_columns)
            + len(self.target_only_columns)
        )

    @computed_field
    @property
    def is_complete_match(self) -> bool:
        """Return whether the two datasets match with nothing set aside.

        Returns:
            bool: Whether nothing mismatched, every column on either side was
                compared, and no baseline accepted drift.
        """
        return self.is_perfect_match and self.columns_not_compared == 0 and self.accepted_count == 0

    @computed_field
    @property
    def volume_shift(self) -> int:
        """Subtract the source row count from the target's.

        Returns:
            int: Target rows minus source rows.
        """
        return self.total_rows_target - self.total_rows_source

    @computed_field
    @property
    def report_summary(self) -> str:
        """Format the counts and the most drifted columns as plain text for a CI log.

        Returns:
            str: The report.
        """
        issues = f"{self.total_mismatches:,} {_noun(self.total_mismatches, 'issue', 'issues')}"
        base_report = (
            f"Veridelta Execution Summary\n"
            f"===========================\n"
            f"Status:        {verdict_words(self)}\n"
            f"Match Rate:    {self.match_rate_percentage}% "
            f"({issues} over {self.total_rows_source:,} source "
            f"{_noun(self.total_rows_source, 'row', 'rows')})\n"
            f"Source Rows:   {self.total_rows_source:,}\n"
            f"Target Rows:   {self.total_rows_target:,}\n"
            f"Volume Shift:  {self.volume_shift:+,} {_noun(self.volume_shift, 'row', 'rows')}\n"
            f"\nRow-Level Discrepancies:\n"
            f"---------------------------\n"
            f"Added:         {self.added_count:,}\n"
            f"Removed:       {self.removed_count:,}\n"
            f"Changed:       {self.changed_count:,}\n"
            f"Total Issues:  {self.total_mismatches:,}\n"
        )
        if self.accepted_count:
            base_report += f"Accepted:      {self.accepted_count:,}\n"

        named = self.report_limit > 0
        base_report += (
            f"\nColumns:\n"
            f"---------------------------\n"
            f"Compared:      {_counted_names(self.compared_columns, named=named)}\n"
            f"Ignored:       {_counted_names(self.ignored_columns, named=named)}\n"
            f"Source Only:   {_counted_names(self.source_only_columns, named=named)}\n"
            f"Target Only:   {_counted_names(self.target_only_columns, named=named)}\n"
        )

        if not self.column_mismatches or self.report_limit == 0:
            return base_report

        top_cols = sorted(self.column_mismatches.items(), key=lambda x: x[1], reverse=True)[
            : self.report_limit
        ]

        col_report = "".join(
            f"- {printable(col)}: {count:,} {_noun(count, 'mismatch', 'mismatches')}\n"
            for col, count in top_cols
        )
        return f"{base_report}\nTop Column-Level Drifts:\n---------------------------\n{col_report}"


def _noun(count: int, one: str, many: str) -> str:
    """Pick the singular for a count of one or minus one, and the plural for any other."""
    return one if abs(count) == 1 else many


_NAMES_SHOWN: Final = 10
"""Column names `report_summary` writes after a count, before it says how many more there are."""


def _counted_names(names: Sequence[str], *, named: bool) -> str:
    """Write how many columns a list holds, then its first names, as a terminal can print them."""
    if not names or not named:
        return f"{len(names):,}"
    shown = ", ".join(printable(name) for name in names[:_NAMES_SHOWN])
    if len(names) > _NAMES_SHOWN:
        shown += f", and {len(names) - _NAMES_SHOWN:,} more"
    return f"{len(names):,} ({shown})"


def verdict_words(summary: DiffSummary) -> str:
    """Write the verdict as the text and Markdown summaries head it, with what qualifies it.

    `(Perfect Match)` follows only a complete match. A run where nothing
    mismatched but drift was accepted, or a column was left out, says so in
    its place, so the verdict never claims more than the run checked.

    Args:
        summary (DiffSummary): The run's counts and scope.

    Returns:
        str: `PASSED` or `FAILED`, then a note in parentheses when nothing mismatched.
    """
    verdict = "PASSED" if summary.is_match else "FAILED"
    if not summary.is_perfect_match:
        return verdict
    if summary.is_complete_match:
        return f"{verdict} (Perfect Match)"
    notes: list[str] = []
    if summary.accepted_count:
        rows = _noun(summary.accepted_count, "row", "rows")
        notes.append(f"{summary.accepted_count:,} {rows} of drift accepted")
    left_out = summary.columns_not_compared
    if left_out:
        notes.append(f"{left_out:,} {_noun(left_out, 'column', 'columns')} not compared")
    return f"{verdict} ({', '.join(notes)})"


class ColumnRules(BaseModel):
    """The rules one compared column ran under, as settings and counts, never their values.

    A value map, a regex replacement, and a null sentinel can hold data or
    describe its shape, so they appear only as counts. A neutral setting, such
    as a tolerance of 0, reads as no rule.

    Attributes:
        column (str): The compared column, under its target name.
        absolute_tolerance (float): The largest difference two numbers may have.
        relative_tolerance (float): The largest difference as a share of the larger value.
        null_matches_null (bool): Whether two NULLs match.
        whitespace_mode (WhitespaceMode): Which ends of text are trimmed before comparing.
        case_insensitive (bool): Whether text compares without case.
        null_value_count (int): How many values read as NULL.
        regex_replacement_count (int): How many regex replacements apply.
        value_map_size (int): How many entries the value map holds.
        pad_zeros (int | None): The width text is padded to with leading zeros.
        datetime_format (str | None): The format text is parsed as a datetime with.
        timezone (str | None): The time zone a datetime is read in.
        cast_to (CastTarget | None): The type both values are cast to.
        max_levenshtein_distance (int | None): The most edits two texts may differ by.
        min_jaro_winkler_similarity (float | None): The least similarity two texts must have.
        forgiven_count (int | None): How many values the rules made match although
            the original values differ, or None when the run did not count:
            `count_forgiven_values` was off, the column has no rule, or the run
            was pushdown.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    column: str
    absolute_tolerance: float = 0.0
    relative_tolerance: float = 0.0
    null_matches_null: bool = True
    whitespace_mode: WhitespaceMode = "none"
    case_insensitive: bool = False
    null_value_count: int = 0
    regex_replacement_count: int = 0
    value_map_size: int = 0
    pad_zeros: int | None = None
    datetime_format: str | None = None
    timezone: str | None = None
    cast_to: CastTarget | None = None
    max_levenshtein_distance: int | None = None
    min_jaro_winkler_similarity: float | None = None
    forgiven_count: int | None = None


@dataclass(frozen=True)
class DiffResult:
    """A completed comparison: the counts plus the rows behind them.

    `DiffSummary` serializes to JSON, so it cannot carry frames. This class pairs it
    with the discrepancy rows the engine already materialized.

    Attributes:
        summary (DiffSummary): Counts, ratios, and the formatted report.
        added (pl.DataFrame): Rows present only in the target.
        removed (pl.DataFrame): Rows present only in the source.
        changed (pl.DataFrame): Rows present in both with at least one differing
            column. A local run carries `{column}_source`, `{column}_target`, and
            `{column}_is_match` for every compared column, and a pushdown run
            carries primary keys alone.
        primary_keys (tuple[str, ...]): Join keys, in configured order.
        compared_columns (tuple[str, ...]): Columns compared, after renames and
            exclusions. Recorded so `get_mismatches` refuses a mistyped name on both
            engines, including pushdown, whose frames cannot show which columns
            were compared.
        keys_only (bool): Whether the run was pushdown, which returns primary keys
            instead of rows.
        changed_sample (pl.DataFrame | None): Pushdown only, when
            `pushdown_sample_rows` is set: up to that many changed rows, in key
            order, with `{column}_source`, `{column}_target`, and
            `{column}_is_match` for every compared column, as a local run's
            `changed` carries them. None when no sample was asked for, nothing
            changed, or the run was local, where `changed` holds every row.
        accepted (Baseline | None): What a baseline accepted in this run: the
            rows it matched, and on each changed row the columns it accepted.
            None when the run had no baseline.
        rules_applied (tuple[ColumnRules, ...]): The rules each compared column
            ran under, in `compared_columns` order, as settings and counts.
    """

    summary: DiffSummary
    added: pl.DataFrame
    removed: pl.DataFrame
    changed: pl.DataFrame
    primary_keys: tuple[str, ...] = ()
    compared_columns: tuple[str, ...] = ()
    keys_only: bool = False
    changed_sample: pl.DataFrame | None = None
    accepted: "Baseline | None" = None
    rules_applied: tuple[ColumnRules, ...] = ()

    def get_mismatches(self, column: str) -> pl.DataFrame:
        """Isolate the rows where one column disagreed.

        Args:
            column (str): Compared column to isolate, named as it appears after
                any `rename_to`.

        Returns:
            pl.DataFrame: Primary keys alongside the source and target values,
            restricted to rows where this column differed. Pushdown runs return
            every changed primary key instead, since the warehouse never
            projected the values and cannot attribute a row to one column.

        Raises:
            ConfigError: If the column was not part of the comparison.

        Examples:
            >>> import polars as pl
            >>> from veridelta.engine import DiffEngine
            >>> source = pl.LazyFrame({"id": [1, 2], "amount": [10.0, 20.0]})
            >>> target = pl.LazyFrame({"id": [1, 2], "amount": [10.0, 21.5]})
            >>> result = DiffEngine(DiffConfig(primary_keys=["id"]), source, target).run()
            >>> result.get_mismatches("amount")["id"].to_list()
            [2]
        """
        if column not in self.compared_columns:
            compared = ", ".join(self.compared_columns) or "none"
            raise ConfigError(
                f"Column '{column}' was not compared, so it has no mismatches to "
                f"report. Compared columns: {compared}."
            )
        if self.keys_only:
            return self.changed
        return self.changed.filter(~pl.col(f"{column}_is_match")).select(
            [*self.primary_keys, f"{column}_source", f"{column}_target"]
        )

    def to_pandas(self) -> "pd.DataFrame":
        """Convert the changed rows to pandas for notebook use.

        Returns:
            pd.DataFrame: `changed` as a pandas DataFrame. The other frames
            convert the same way through Polars' own `to_pandas`.

        Raises:
            ConfigError: If pandas or pyarrow is not installed.
        """
        try:
            return self.changed.to_pandas()
        except ImportError as exc:
            raise ConfigError(
                "Converting to pandas requires pandas and pyarrow, which Veridelta "
                f"does not depend on. Install them to use this method. ({exc})"
            ) from exc


class ValueMapEntry(BaseModel):
    """One proposed `value_map` entry and the rows that support it.

    Attributes:
        source_value (str): Source text as the `value_map` stage sees it, after
            null sentinels, regex replacement, whitespace, and case folding.
        target_value (str): The target value those rows compare against, as text.
        rows (int): Joined rows whose source holds `source_value`, whatever
            their target, NULL included.
        agreeing_rows (int): Those rows whose target is `target_value`.
        confidence (float): `agreeing_rows / rows`, the share of the source
            value's rows the entry would make match.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    source_value: str = Field(..., description="Source text as the value_map stage sees it.")
    target_value: str = Field(..., description="Target value the rows compare against.")
    rows: int = Field(..., ge=1, description="Joined rows holding the source value.")
    agreeing_rows: int = Field(
        ..., ge=1, description="Rows among them whose target is the target value."
    )

    @computed_field
    @property
    def confidence(self) -> float:
        """Return the share of the source value's rows that agree.

        Returns:
            float: `agreeing_rows / rows`.
        """
        return self.agreeing_rows / self.rows

    @model_validator(mode="after")
    def validate_counts(self) -> "ValueMapEntry":
        """Reject more agreeing rows than rows.

        Returns:
            ValueMapEntry: The validated entry.

        Raises:
            ValueError: If `agreeing_rows` exceeds `rows`.
        """
        if self.agreeing_rows > self.rows:
            raise ValueError(
                f"agreeing_rows ({self.agreeing_rows}) cannot exceed rows ({self.rows})."
            )
        return self


class ValueMapProposal(BaseModel):
    """A proposed `value_map` for one column, with the evidence for each new entry.

    Attributes:
        column (str): Compared column, named as it appears after any `rename_to`.
        value_map (dict[str, str]): The governing rule's existing entries plus
            the proposed ones.
        entries (tuple[ValueMapEntry, ...]): The proposed entries alone, most
            agreeing rows first.
        governing_rule_index (int | None): Position in `DiffConfig.rules` of the
            rule that governs the column today, or None when no rule does. Only
            one rule governs a column, so new entries belong in that rule.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    column: str = Field(..., description="Compared column, after any rename_to.")
    value_map: dict[str, str] = Field(..., description="Existing plus proposed entries.")
    entries: tuple[ValueMapEntry, ...] = Field(..., description="Proposed entries alone.")
    governing_rule_index: int | None = Field(
        default=None, description="Index of the rule that governs the column today."
    )

    def to_rule(self) -> DiffRule:
        """Build a rule for the column carrying the proposed map.

        When `governing_rule_index` is set, merge `value_map` into that rule
        instead, since a second rule for the column would not apply.

        Returns:
            DiffRule: Rule naming the column, with the full proposed map.
        """
        return DiffRule(column_names=[self.column], value_map=self.value_map)


SuggestedSetting = float | bool | str | list[SentinelValue]
"""The value of one rule setting a suggestion adds, as `DiffRule` takes it."""


class RuleSuggestion(BaseModel):
    """A rule `suggest` proposes for one column, with the evidence for it.

    Attributes:
        column (str): Compared column, named as it appears after any `rename_to`.
        settings (dict[str, SuggestedSetting]): The `DiffRule` settings the rule
            adds, such as `{"absolute_tolerance": 0.005}`.
        differing (int): Joined rows whose values in the column differ under the
            declared rules.
        explained (int): Of those, the rows that match once the rule is added,
            counted by running the comparison again with it.
        largest_gap (float | None): For a tolerance, the largest absolute
            difference among the rows it explains, and None for other settings.
        examples (tuple[dict[str, Any], ...]): The primary keys of up to three
            rows the rule explains, lowest first.
        rule (DiffRule): The rule to add: the settings of the rule that governs
            the column today, if any, with `settings` added, naming the column
            alone.
        governing_rule_index (int | None): Position in `DiffConfig.rules` of the
            rule that governs the column today, or None when no rule does.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    column: str = Field(..., description="Compared column, after any rename_to.")
    settings: dict[str, SuggestedSetting] = Field(
        ..., min_length=1, description="The rule settings the suggestion adds."
    )
    differing: int = Field(..., ge=1, description="Rows that differ in the column today.")
    explained: int = Field(..., ge=1, description="Of those, rows the rule makes match.")
    largest_gap: float | None = Field(
        default=None, ge=0, description="For a tolerance, the largest gap it explains."
    )
    examples: tuple[dict[str, Any], ...] = Field(
        ..., description="Primary keys of up to three explained rows, lowest first."
    )
    rule: DiffRule = Field(..., description="The rule to add, first in rules.")
    governing_rule_index: int | None = Field(
        default=None, description="Index of the rule that governs the column today."
    )


class AcceptedChange(BaseModel):
    """One changed row a baseline accepts, and the columns whose drift it accepts.

    Attributes:
        key (dict[str, Any]): The row's primary key, by key column.
        columns (list[str]): Compared columns whose drift on this row is accepted.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    key: dict[str, Any] = Field(..., description="The row's primary key, by key column.")
    columns: list[str] = Field(
        ..., min_length=1, description="Compared columns whose drift on this row is accepted."
    )


class Baseline(BaseModel):
    """Drift a run accepts: rows by kind and primary key, and changed columns by row.

    `veridelta run --baseline FILE` reads one and leaves what it lists out of the
    counts and the verdict, so a run fails only on drift the file does not list.
    A changed row is accepted only in the columns its entry names: drift in any
    other column still counts.

    Attributes:
        primary_keys (list[str]): The key columns every entry names, as the
            configuration's `primary_keys` does.
        added (list[dict[str, Any]]): Keys of accepted rows only in the target.
        removed (list[dict[str, Any]]): Keys of accepted rows only in the source.
        changed (list[AcceptedChange]): Accepted changed rows, with their columns.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    primary_keys: list[str] = Field(..., min_length=1, description="The key columns.")
    added: list[dict[str, Any]] = Field(
        default_factory=list[dict[str, Any]],
        description="Keys of accepted rows only in the target.",
    )
    removed: list[dict[str, Any]] = Field(
        default_factory=list[dict[str, Any]],
        description="Keys of accepted rows only in the source.",
    )
    changed: list[AcceptedChange] = Field(
        default_factory=list[AcceptedChange],
        description="Accepted changed rows, with their columns.",
    )

    @model_validator(mode="after")
    def _entries_name_the_keys(self) -> "Baseline":
        """Hold every entry to exactly the key columns the baseline names."""
        expected = set(self.primary_keys)
        for key in [*self.added, *self.removed, *(entry.key for entry in self.changed)]:
            if set(key) != expected:
                raise ValueError(
                    f"every entry names the primary keys {sorted(expected)}, "
                    f"but one names {sorted(key)}"
                )
        return self

    @classmethod
    def of_rows(
        cls,
        primary_keys: Sequence[str],
        frames: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame],
        compared_columns: Sequence[str],
    ) -> "Baseline":
        """Accept the drift in a local run's frames, in key order.

        Args:
            primary_keys (Sequence[str]): The run's key columns.
            frames (tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]): The added,
                removed, and changed rows, as `DiffResult` holds them.
            compared_columns (Sequence[str]): The columns the run compared.

        Returns:
            Baseline: Added and removed rows by key, and changed rows with the
                columns that differ on each.
        """
        names = list(primary_keys)
        added, removed, changed = frames
        entries: list[AcceptedChange] = []
        if not changed.is_empty():
            differing = pl.concat_list(
                pl.when(pl.col(f"{column}_is_match").not_()).then(pl.lit(column))
                for column in compared_columns
            ).list.drop_nulls()
            rows = changed.sort(names).select(*names, differing.alias(_DIFFERING))
            # A changed row differs in at least one column, so no entry is empty.
            entries = [
                AcceptedChange(key={name: row[name] for name in names}, columns=row[_DIFFERING])
                for row in rows.iter_rows(named=True)
            ]
        return cls(
            primary_keys=names,
            added=added.select(names).sort(names).to_dicts(),
            removed=removed.select(names).sort(names).to_dicts(),
            changed=entries,
        )

    @classmethod
    def of(cls, result: "DiffResult") -> "Baseline":
        """Accept every row of drift a run found, with what its baseline accepted.

        Saved and read back with `run --baseline`, it makes the same run match.
        An entry of the run's own baseline that matched nothing, such as a row
        fixed since, is left out.

        Args:
            result (DiffResult): A local run's result.

        Returns:
            Baseline: The run's drift, by kind and key.

        Raises:
            ConfigError: If the run compared its data where it is stored, which
                returns no differing columns to accept.
        """
        if result.keys_only:
            raise ConfigError(
                "A baseline is saved from a run that compares both sides locally, and this "
                "pair was compared where it is stored. Save one from files exported from it."
            )
        found = cls.of_rows(
            result.primary_keys,
            (result.added, result.removed, result.changed),
            result.compared_columns,
        )
        return found if result.accepted is None else found.merged(result.accepted)

    def _key(self, key: dict[str, Any]) -> tuple[Any, ...]:
        """Turn an entry's key into a tuple in key order, to compare and sort entries."""
        return tuple(key[name] for name in self.primary_keys)

    def _order(self, key: dict[str, Any]) -> tuple[tuple[bool, Any], ...]:
        """Sort keys in key order, with NULL last, as Polars sorts them."""
        return tuple((value is None, "" if value is None else value) for value in self._key(key))

    def without(self, other: "Baseline") -> "Baseline":
        """Return the entries here that `other` does not hold.

        Args:
            other (Baseline): Entries to take away, by key, and by column on a
                changed row.

        Returns:
            Baseline: What is left.
        """
        theirs = {self._key(entry.key): set(entry.columns) for entry in other.changed}
        changed: list[AcceptedChange] = []
        for entry in self.changed:
            left = [c for c in entry.columns if c not in theirs.get(self._key(entry.key), set())]
            if left:
                changed.append(AcceptedChange(key=entry.key, columns=left))
        return Baseline(
            primary_keys=self.primary_keys,
            added=_keys_without(self.added, other.added, self._key),
            removed=_keys_without(self.removed, other.removed, self._key),
            changed=changed,
        )

    def merged(self, other: "Baseline") -> "Baseline":
        """Return the entries of both, with each changed row's columns joined, in key order.

        Args:
            other (Baseline): Entries to add.

        Returns:
            Baseline: Both, without repeats.
        """
        columns: dict[tuple[Any, ...], tuple[dict[str, Any], list[str]]] = {}
        for entry in [*self.changed, *other.changed]:
            _, held = columns.setdefault(self._key(entry.key), (entry.key, []))
            held.extend(column for column in entry.columns if column not in held)
        return Baseline(
            primary_keys=self.primary_keys,
            added=sorted(
                [*self.added, *_keys_without(other.added, self.added, self._key)], key=self._order
            ),
            removed=sorted(
                [*self.removed, *_keys_without(other.removed, self.removed, self._key)],
                key=self._order,
            ),
            changed=[
                AcceptedChange(key=key, columns=held)
                for key, held in sorted(columns.values(), key=lambda pair: self._order(pair[0]))
            ],
        )

    def write(self, path: str) -> Path:
        """Write the baseline as JSON, for `run --baseline` to read.

        Args:
            path (str): The file, such as `accepted.json`.

        Returns:
            Path: The file written.

        Raises:
            ConfigError: If the file cannot be written.
        """
        target = Path(path)
        try:
            target.write_text(self.model_dump_json(indent=2) + "\n", encoding="utf-8")
        except OSError as exc:
            raise ConfigError(f"Cannot write the baseline {path}: {exc.strerror}.") from exc
        return target

    @classmethod
    def read(cls, path: str) -> "Baseline":
        """Read a baseline from a JSON file.

        Args:
            path (str): The file, such as `accepted.json`.

        Returns:
            Baseline: The drift it accepts.

        Raises:
            ConfigError: If the file cannot be read or is not a valid baseline.
        """
        try:
            text = Path(path).read_text(encoding="utf-8")
        except OSError as exc:
            raise ConfigError(f"Cannot read the baseline {path}: {exc.strerror}.") from exc
        try:
            return cls.model_validate_json(text)
        except ValueError as exc:
            raise ConfigError(f"The baseline {path} is not valid: {exc}") from exc


_DIFFERING: Final = "__veridelta_differing_columns"
"""A working column for the columns that differ on each changed row."""


def _keys_without(
    keys: list[dict[str, Any]],
    other: list[dict[str, Any]],
    key: Callable[[dict[str, Any]], tuple[Any, ...]],
) -> list[dict[str, Any]]:
    """Return the keys that `other` does not hold."""
    held = {key(entry) for entry in other}
    return [entry for entry in keys if key(entry) not in held]


FindingSeverity = Literal["error", "warning"]
"""How sure a configuration check is: an `error` stops the run, and a `warning`
stops it only if the tables hold what the setting cannot handle."""


class FindingLocation(BaseModel):
    """Where in the configuration file a finding points.

    A finding that bundles several problems, such as a validation failure with
    two typos, carries one location each, with that place's own message.

    Attributes:
        path (list[str | int] | None): The keys and indexes from the file's
            root to the setting, such as `["rules", 0, "regex_replace"]`.
        line (int | None): The line, counted from 1, when the file does not parse.
        column (int | None): The column on that line, counted from 1.
        message (str | None): What is wrong at this place, when the finding's
            message bundles several.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    path: list[str | int] | None = Field(
        default=None, description="The keys and indexes from the file's root to the setting."
    )
    line: int | None = Field(default=None, ge=1, description="The line, counted from 1.")
    column: int | None = Field(
        default=None, ge=1, description="The column on that line, counted from 1."
    )
    message: str | None = Field(default=None, description="What is wrong at this place.")


class ConfigFinding(BaseModel):
    """One problem found by checking a configuration without running it.

    Attributes:
        severity (FindingSeverity): `error` when the run would fail, `warning`
            when it depends on stored column names or types.
        message (str): What is wrong and what to do about it.
        locations (list[FindingLocation]): Where in the file the finding points,
            when the check knows. Empty for a problem the file's text does not
            place, such as a missing block or an extra that is not installed.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    severity: FindingSeverity = Field(..., description="error or warning.")
    message: str = Field(..., description="What is wrong and what to do about it.")
    locations: list[FindingLocation] = Field(
        default_factory=list[FindingLocation],
        description="Where in the file the finding points, when known.",
    )


class SnowflakeConfig(BaseModel):
    """Immutable connection settings for Snowflake warehouse pushdown.

    Attributes:
        type (Literal["snowflake"]): Source kind, which selects this model.
        table (str): Fully qualified table or view to compare.
        account (str): Snowflake account identifier.
        user (str): Login name used to authenticate the session.
        warehouse (str): Virtual warehouse that executes pushdown SQL.
        database (str): Default database for unqualified object names.
        schema_name (str): Default schema for unqualified object names.
        password (str | None): Optional password or programmatic access
            token, unset for a key pair or SSO. Left out when the config is
            printed, but kept by `model_dump()`, which the connector needs.
        private_key_path (str | None): Optional path to a PEM private key, for
            key-pair sign-in instead of a password. Left out when printed.
        private_key_passphrase (str | None): Passphrase of an encrypted
            `private_key_path`. Left out when printed.
        role (str | None): Optional role assumed after authentication.
    """

    # Credentials pass through here, and Pydantic quotes raw input in its errors.
    model_config = ConfigDict(extra="forbid", frozen=True, hide_input_in_errors=True)

    type: Literal["snowflake"] = Field("snowflake", description="Discriminator for Snowflake.")
    table: str = Field(
        ...,
        pattern=SQL_RELATION_PATTERN,
        description="Fully qualified table or view to compare.",
    )
    account: str = Field(..., description="Snowflake account identifier.")
    user: str = Field(..., description="Login name used to authenticate the session.")
    warehouse: str = Field(..., description="Virtual warehouse that executes pushdown SQL.")
    database: str = Field(..., description="Default database for unqualified object names.")
    schema_name: str = Field(..., description="Default schema for unqualified object names.")
    password: str | None = Field(
        default=None,
        repr=False,
        description="Password or programmatic access token; omitted for a key pair or SSO.",
    )
    private_key_path: str | None = Field(
        default=None,
        repr=False,
        description="Path to a PEM private key, for key-pair sign-in instead of a password.",
    )
    private_key_passphrase: str | None = Field(
        default=None, repr=False, description="Passphrase of an encrypted private_key_path."
    )
    role: str | None = Field(
        default=None, description="Optional role assumed after authentication."
    )

    @model_validator(mode="after")
    def validate_sign_in(self) -> "SnowflakeConfig":
        """Reject credentials that leave unclear how the session signs in.

        Returns:
            SnowflakeConfig: The validated instance.

        Raises:
            ValueError: If both `password` and `private_key_path` are set, or
                `private_key_passphrase` is set without `private_key_path`.
        """
        if self.password is not None and self.private_key_path is not None:
            raise ValueError(
                "Snowflake signs in with a 'password' or a 'private_key_path', not both."
            )
        if self.private_key_passphrase is not None and self.private_key_path is None:
            raise ValueError(
                "'private_key_passphrase' decrypts 'private_key_path', which is not set."
            )
        return self


class DatabricksConfig(BaseModel):
    """Immutable connection settings for Databricks SQL warehouse pushdown.

    Attributes:
        type (Literal["databricks"]): Source kind, which selects this model.
        table (str): Fully qualified table or view to compare.
        server_hostname (str): Workspace hostname for the SQL warehouse.
        http_path (str): HTTP path of the SQL warehouse or cluster.
        access_token (str | None): Optional personal access token. Left out
            when the config is printed, but kept by `model_dump()`, which the
            connector needs.
        catalog (str | None): Optional Unity Catalog name.
        schema_name (str | None): Optional default schema name.
    """

    model_config = ConfigDict(extra="forbid", frozen=True, hide_input_in_errors=True)

    type: Literal["databricks"] = Field("databricks", description="Discriminator for Databricks.")
    table: str = Field(
        ...,
        pattern=SQL_RELATION_PATTERN,
        description="Fully qualified table or view to compare.",
    )
    server_hostname: str = Field(..., description="Workspace hostname for the SQL warehouse.")
    http_path: str = Field(..., description="HTTP path of the SQL warehouse or cluster.")
    access_token: str | None = Field(
        default=None, repr=False, description="Optional personal access token."
    )
    catalog: str | None = Field(default=None, description="Optional Unity Catalog name.")
    schema_name: str | None = Field(default=None, description="Optional default schema name.")


class BigQueryConfig(BaseModel):
    """Immutable connection settings for BigQuery warehouse pushdown.

    Attributes:
        type (Literal["bigquery"]): Source kind, which selects this model.
        table (str): Table to compare, as `dataset.table`, or `table` when
            `dataset` names the default dataset.
        project (str): Google Cloud project that runs the queries and holds
            the data. It never appears in SQL.
        dataset (str | None): Default dataset for a table named without one.
        location (str | None): Location the queries run in, such as `US` or
            `europe-west2`. BigQuery infers it when unset.
        credentials_path (str | None): Service account key file. Application
            Default Credentials are used when unset. Left out when the config
            is printed, but kept by `model_dump()`, which the connector needs.
        maximum_bytes_billed (int | None): Fail any statement that would bill
            more bytes than this, instead of running it.
    """

    model_config = ConfigDict(extra="forbid", frozen=True, hide_input_in_errors=True)

    type: Literal["bigquery"] = Field("bigquery", description="Discriminator for BigQuery.")
    table: str = Field(
        ...,
        pattern=BIGQUERY_TABLE_PATTERN,
        description="Table to compare, as dataset.table, or table with a default dataset.",
    )
    project: str = Field(
        ...,
        pattern=BIGQUERY_PROJECT_PATTERN,
        description="Google Cloud project that runs the queries and holds the data.",
    )
    dataset: str | None = Field(
        default=None,
        pattern=SQL_IDENTIFIER_SEGMENT_PATTERN,
        description="Default dataset for a table named without one.",
    )
    location: str | None = Field(
        default=None, description="Location the queries run in, such as US or europe-west2."
    )
    credentials_path: str | None = Field(
        default=None,
        repr=False,
        description="Service account key file; Application Default Credentials when unset.",
    )
    maximum_bytes_billed: int | None = Field(
        default=None,
        ge=1,
        strict=True,
        description="Fail any statement that would bill more bytes than this.",
    )

    @model_validator(mode="after")
    def validate_dataset(self) -> "BigQueryConfig":
        """Require a default dataset when the table is named without one.

        Returns:
            BigQueryConfig: The validated configuration.

        Raises:
            ValueError: If `table` has one segment and `dataset` is unset.
        """
        if "." not in self.table and self.dataset is None:
            raise ValueError(
                "A 'table' without a dataset needs 'dataset'; write it as dataset.table, "
                "or name the default dataset."
            )
        return self


class DeltaLakeConfig(BaseModel):
    """Immutable settings for a Delta Lake table scan.

    Attributes:
        type (Literal["delta"]): Source kind, which selects this model.
        table_uri (str): Filesystem path or object-store URI of the table.
        version (int | None): Optional table version to time-travel.
        storage_options (dict[str, str]): Object-store credentials and options.
            Left out when the config is printed, but kept by `model_dump()`,
            which the scanner needs.
    """

    model_config = ConfigDict(extra="forbid", frozen=True, hide_input_in_errors=True)

    type: Literal["delta"] = Field("delta", description="Discriminator for Delta Lake.")
    table_uri: str = Field(..., description="Filesystem path or object-store URI of the table.")
    version: int | None = Field(
        default=None,
        ge=0,
        strict=True,
        description="Optional table version to time-travel.",
    )
    storage_options: dict[str, str] = Field(
        default_factory=dict,
        repr=False,
        description="Object-store credentials and options passed to Polars.",
    )


PYICEBERG_CLASS_PREFIX: Final = "py-"
"""The prefix of a PyIceberg property that names a Python class to import, such as `py-io-impl`."""

PYICEBERG_CLASS_SUFFIX: Final = "impl"
"""The suffix of a PyIceberg property that names a Python class to import, such as `s3.retry-strategy-impl`."""


def names_a_pyiceberg_class(key: str) -> bool:
    """Tell whether PyIceberg may import the Python class a property names.

    PyIceberg 0.12 imports a class from `py-io-impl`, `py-catalog-impl`,
    `s3.retry-strategy-impl`, and `write.py-location-provider.impl`. A key
    that starts with `py-` or ends with `impl` covers them, and any later one
    named the same way.

    Args:
        key (str): A storage option or table property name.

    Returns:
        bool: True when the key starts with `py-` or ends with `impl`.
    """
    return key.startswith(PYICEBERG_CLASS_PREFIX) or key.endswith(PYICEBERG_CLASS_SUFFIX)


class IcebergConfig(BaseModel):
    """Immutable settings for an Apache Iceberg table scan.

    Attributes:
        type (Literal["iceberg"]): Source kind, which selects this model.
        table_uri (str): Path or object-store URI of the table's metadata
            file, or of the table's folder. A catalog identifier is refused.
        snapshot_id (int | None): Optional snapshot to time-travel.
        storage_options (dict[str, str]): Object-store credentials and options.
            A key that starts with `py-` or ends with `impl` is refused, since
            PyIceberg imports the class it names. Left out when the config is
            printed, but kept by `model_dump()`, which the scanner needs.
    """

    model_config = ConfigDict(extra="forbid", frozen=True, hide_input_in_errors=True)

    type: Literal["iceberg"] = Field("iceberg", description="Discriminator for Apache Iceberg.")
    table_uri: str = Field(
        ..., description="Path or object-store URI of the table's metadata file or folder."
    )
    snapshot_id: int | None = Field(
        default=None,
        ge=0,
        strict=True,
        description="Optional snapshot identifier to time-travel.",
    )
    storage_options: dict[str, str] = Field(
        default_factory=dict,
        repr=False,
        description="Object-store credentials and options passed to Polars.",
    )

    @field_validator("table_uri")
    @classmethod
    def _refuse_catalog_identifier(cls, value: str) -> str:
        """Refuse a `table_uri` that Polars would look up in a catalog.

        A catalog builds the table's FileIO from the table's own metadata
        properties, which can name a class for PyIceberg to import. So only a
        path, which the connector loads itself, is read.

        Args:
            value (str): Configured table URI.

        Returns:
            str: The table URI, unchanged.

        Raises:
            ValueError: If the value holds no slash or backslash.
        """
        if "/" not in value and "\\" not in value:
            raise ValueError(
                "An Iceberg 'table_uri' is the path or URI of the table's metadata file or "
                "folder, such as s3://lake/events. A catalog identifier is not read."
            )
        return value

    @field_validator("storage_options")
    @classmethod
    def _refuse_class_names(cls, value: dict[str, str]) -> dict[str, str]:
        """Refuse a key that names a Python class for PyIceberg to import.

        Args:
            value (dict[str, str]): Configured storage options.

        Returns:
            dict[str, str]: The storage options, unchanged.

        Raises:
            ValueError: If a key starts with `py-` or ends with `impl`. The
                message names the key, never its value.
        """
        for key in value:
            if names_a_pyiceberg_class(key):
                raise ValueError(
                    f"Iceberg 'storage_options' may not set '{key}': a key that starts with "
                    f"'{PYICEBERG_CLASS_PREFIX}' or ends with '{PYICEBERG_CLASS_SUFFIX}' names "
                    "a Python class for PyIceberg to import."
                )
        return value


POSTGRES_SCHEMES: Final = frozenset({"postgres", "postgresql"})
"""The URI schemes that name a Postgres database."""

DATABASE_PUSHDOWN_SCHEMES: Final = POSTGRES_SCHEMES | {"mssql", "redshift"}
"""URI schemes whose tables a database source can compare inside the database."""


class DatabaseConfig(BaseModel):
    """Immutable settings for reading a database table or query into a local comparison.

    The rows are read through ConnectorX into Polars and compared by the local
    engine, so a database pairs with files, lakehouse tables, or another
    database. Requires the `database` extra (`uv add 'veridelta[database]'`).
    Two Postgres, SQL Server, or Redshift tables on one connection can instead
    be compared inside the database, without reading their rows, when both
    sides set `pushdown`.

    Attributes:
        type (Literal["database"]): Source kind, which selects this model.
        uri (str): ConnectorX connection URI, such as
            `postgresql://analyst@db.internal:5432/sales` or
            `sqlite:///srv/data/legacy.db`. A password written inside it is
            masked when the config is printed, but kept by `model_dump()`,
            which the connector needs.
        password (str | None): Optional password, percent-encoded into the
            URI's user information when the connector reads, or written as it
            is for ClickHouse, whose reader sends it undecoded. Left out when
            the config is printed, but kept by `model_dump()`.
        table (str | None): Table or view to read whole, as one to three
            unquoted identifier segments.
        query (str | None): SQL statement to run instead, sent to the database
            exactly as written. Set exactly one of `table` and `query`.
        pushdown (bool): Whether to compare inside the database instead of
            reading the rows. Postgres, SQL Server, and Redshift `table` sources
            only, and both sides must set it. Defaults to False.
        partition_on (str | None): Integer column to split a `table` read on,
            so ConnectorX reads its ranges over several connections at once.
            Set it with `partitions`. The column may hold no NULL, since a
            range read leaves those rows out, so the read checks it first.
        partitions (int | None): How many ranges to split the read into: 2
            or more. Set it with `partition_on`.
    """

    model_config = ConfigDict(extra="forbid", frozen=True, hide_input_in_errors=True)

    type: Literal["database"] = Field("database", description="Discriminator for databases.")
    uri: str = Field(
        ..., description="ConnectorX connection URI, such as postgresql://user@host/db."
    )
    password: str | None = Field(
        default=None,
        repr=False,
        description=(
            "Optional password, put into the URI when the source is read: percent-encoded, "
            "or as written for ClickHouse."
        ),
    )
    table: str | None = Field(
        default=None,
        pattern=SQL_RELATION_PATTERN,
        description="Table or view to read whole.",
    )
    query: str | None = Field(
        default=None,
        min_length=1,
        description="SQL statement to run instead of reading a table, sent as written.",
    )
    pushdown: bool = Field(
        default=False,
        strict=True,
        description=(
            "Compare inside the database instead of reading the rows. Postgres, SQL "
            "Server, and Redshift tables only; set it on both sides."
        ),
    )
    partition_on: str | None = Field(
        default=None,
        pattern=SQL_IDENTIFIER_SEGMENT_PATTERN,
        description=(
            "Integer column to split a table read on, so ConnectorX reads its ranges in "
            "parallel. Set it with partitions."
        ),
    )
    partitions: int | None = Field(
        default=None,
        ge=2,
        strict=True,
        description="How many ranges to split the read into, 2 or more. Set it with partition_on.",
    )

    @model_validator(mode="after")
    def validate_connection(self) -> "DatabaseConfig":
        """Reject a source that is ambiguous about its rows or its password.

        Returns:
            DatabaseConfig: The validated instance.

        Raises:
            ValueError: If both or neither of `table` and `query` are set, the
                URI does not parse, has no scheme, or holds an `@` after its host, `password`
                conflicts with the URI, or
                `pushdown` is set on anything but a Postgres, SQL Server, or Redshift
                table.
        """
        if (self.table is None) == (self.query is None):
            raise ValueError(
                "A database source reads a 'table' or runs a 'query'; set exactly one."
            )
        try:
            parts = urlsplit(self.uri)
        except ValueError:
            # The parser's message repeats the host part, which can hold the password.
            raise ValueError(
                "'uri' does not parse as a URL, as when its user name, password, or host holds "
                "a character not allowed there. Set the password in 'password', or "
                "percent-encode it in 'uri'."
            ) from None
        if not parts.scheme:
            raise ValueError("'uri' needs a scheme such as postgresql:// or sqlite://.")
        if _has_hidden_user_part(self.uri, parts.netloc):
            # The URI is never echoed: the text before that `@` can be a password.
            raise ValueError(
                "'uri' holds an '@' after its host, where a password with an unencoded '/', "
                "'?', or '#' puts it. Set the password in 'password', or percent-encode it in "
                "'uri'. Write any other '@' as %40."
            )
        if self.pushdown and parts.scheme.lower() not in DATABASE_PUSHDOWN_SCHEMES:
            raise ValueError(
                "'pushdown' compares inside the database and works on postgresql://, "
                "mssql://, and redshift:// connections only."
            )
        if self.pushdown and self.table is None:
            raise ValueError("'pushdown' compares two tables, so set 'table' rather than 'query'.")
        if self.password is not None:
            if parts.password is not None:
                raise ValueError("Set the password in 'password' or inside 'uri', not both.")
            if not parts.username:
                raise ValueError(
                    "'password' needs a user name in 'uri', as in "
                    "postgresql://analyst@db.internal/sales."
                )
        return self

    @model_validator(mode="after")
    def validate_partitions(self) -> "DatabaseConfig":
        """Reject a split read that names half its settings or has nothing to split.

        Returns:
            DatabaseConfig: The validated instance.

        Raises:
            ValueError: If only one of `partition_on` and `partitions` is set,
                or they are set on a `query` or with `pushdown`.
        """
        if (self.partition_on is None) != (self.partitions is None):
            raise ValueError("Set 'partition_on' and 'partitions' together.")
        if self.partition_on is not None and self.table is None:
            raise ValueError(
                "A partitioned read can only split a 'table'; a 'query' runs as written."
            )
        if self.partition_on is not None and self.pushdown:
            raise ValueError("'pushdown' reads no rows, so there is no read to partition.")
        return self

    @property
    def redacted_uri(self) -> str:
        """Return the URI with any password in it replaced by `***`, and no query.

        The query goes whole, since a parameter such as `?password=` can carry
        a credential too.

        Returns:
            str: The URI, safe to print or log.
        """
        parts = urlsplit(self.uri)
        if parts.password is None and not parts.query:
            return self.uri
        netloc = parts.netloc
        if parts.password is not None:
            userinfo, _, hostinfo = netloc.rpartition("@")
            netloc = f"{userinfo.partition(':')[0]}:***@{hostinfo}"
        # Written out, since `urlunsplit` drops the `//` of a URI with no host, such as SQLite's.
        return f"{parts.scheme}://{netloc}{parts.path}"

    def __repr_args__(self) -> Iterable[tuple[str | None, Any]]:
        """Print the URI with its password masked.

        `repr()`, `str()`, and rich displays all read from here, while
        `model_dump()` and the connector get the URI as written.

        Yields:
            tuple[str | None, Any]: Each field name with the value to print.
        """
        for name, value in super().__repr_args__():
            yield (name, self.redacted_uri) if name == "uri" else (name, value)


_MOTHERDUCK_PREFIX: Final = re.compile(r"(?:md|motherduck):", re.IGNORECASE | re.ASCII)
"""The prefix that makes a DuckDB `database` a MotherDuck database rather than a file.

Case is ignored in ASCII only, as DuckDB ignores it, so a name with the Kelvin
sign, U+212A, in place of the `k` of `motherduck:` is no MotherDuck database."""

_DUCKDB_EXTENSION_PREFIX: Final = re.compile(r"[A-Za-z0-9_]{2,}:(?!//)", re.ASCII)
"""The start of a DuckDB `database` that DuckDB opens through an extension, such
as `sqlite:x.db` or `postgres:host=db`.

DuckDB reads two or more ASCII letters, digits, or underscores before the first
colon, with no `//` after it, as the name of the extension that opens the
database, and loads that extension before any setting of the connection
applies. One letter is a drive letter, such as `C:`.

The connector puts `duckdb:` before every file's path, so DuckDB never reads a
type from the text itself. This refusal names the mistake before that. Keep
the prefix in `_open` if this pattern changes."""

_FILE_URI: Final = re.compile(r"file:", re.IGNORECASE | re.ASCII)
"""The start of a `file:` URI, which DuckDB reads otherwise than a check of its path.

DuckDB opens `file://host/x.duckdb` as `/host/x.duckdb`, and keeps a `%`
escape, a `?`, or a `#` as part of the file's name, where a URI parser takes
the host away and decodes the rest. So a `database` is a plain path, which
DuckDB and the MCP server read alike."""


class DuckDBConfig(BaseModel):
    """Immutable settings for reading a DuckDB or MotherDuck table or query into a local comparison.

    The rows are read through DuckDB into Polars and compared by the local
    engine, so a DuckDB source pairs with files, lakehouse tables, databases,
    or another DuckDB source. Requires the `duckdb` extra
    (`uv add 'veridelta[duckdb]'`). Two tables in one database can instead be
    compared inside DuckDB, without reading their rows, when both sides set
    `pushdown`.

    Attributes:
        type (Literal["duckdb"]): Source kind, which selects this model.
        database (str): Path to a DuckDB file, which opens read-only, or a
            MotherDuck database written as `md:name` or `motherduck:name`.
        table (str | None): Table or view to read whole, as one to three
            unquoted identifier segments, such as `main.orders`.
        query (str | None): SQL statement to run instead, sent to DuckDB
            exactly as written. Set exactly one of `table` and `query`.
        motherduck_token (str | None): Token for a MotherDuck database.
            When unset, the `MOTHERDUCK_TOKEN` environment variable supplies
            it, then `motherduck_token`. Left out when the config is printed,
            but kept by `model_dump()`.
        pushdown (bool): Whether to compare inside DuckDB instead of reading
            the rows. `table` sources only, and both sides must set it.
            Defaults to False.
    """

    model_config = ConfigDict(extra="forbid", frozen=True, hide_input_in_errors=True)

    type: Literal["duckdb"] = Field(
        "duckdb", description="Discriminator for DuckDB and MotherDuck."
    )
    database: str = Field(
        ...,
        min_length=1,
        description="DuckDB file path, or md:name or motherduck:name for a MotherDuck database.",
    )
    table: str | None = Field(
        default=None,
        pattern=SQL_RELATION_PATTERN,
        description="Table or view to read whole.",
    )
    query: str | None = Field(
        default=None,
        min_length=1,
        description="SQL statement to run instead of reading a table, sent as written.",
    )
    motherduck_token: str | None = Field(
        default=None,
        repr=False,
        description="Token for a MotherDuck database. Defaults to MOTHERDUCK_TOKEN.",
    )
    pushdown: bool = Field(
        default=False,
        strict=True,
        description=(
            "Compare inside DuckDB instead of reading the rows. Tables only; set it on both sides."
        ),
    )

    @property
    def is_motherduck(self) -> bool:
        """Return whether `database` names a MotherDuck database rather than a file.

        Returns:
            bool: Whether `database` starts with `md:` or `motherduck:`, in any
                ASCII case.
        """
        return _MOTHERDUCK_PREFIX.match(self.database) is not None

    @model_validator(mode="after")
    def validate_connection(self) -> "DuckDBConfig":
        """Reject a source that is ambiguous about its rows or would expose its token.

        Returns:
            DuckDBConfig: The validated instance.

        Raises:
            ValueError: If both or neither of `table` and `query` are set,
                `database` is in memory, is a `file:` URI, starts with `~`
                and a user's name, opens through a DuckDB extension, or holds
                a token, a token is set for a file, or `pushdown` is set on a
                `query`.
        """
        if (self.table is None) == (self.query is None):
            raise ValueError("A DuckDB source reads a 'table' or runs a 'query'; set exactly one.")
        if self.pushdown and self.table is None:
            raise ValueError("'pushdown' compares two tables, so set 'table' rather than 'query'.")
        # Messages never repeat `database`, which may hold the token they refuse.
        if self.database.lower().startswith(":memory:"):
            raise ValueError(
                "':memory:' opens a new, empty database. Point 'database' at a DuckDB "
                "file or an md: database."
            )
        if _FILE_URI.match(self.database) is not None:
            raise ValueError(
                "'database' is a file: URI, whose host and escapes DuckDB reads as part of "
                "a path. Write the DuckDB file's path itself, such as /data/warehouse.duckdb."
            )
        if self.database[:1] == "~" and self.database[1:2] not in ("", "/", os.sep):
            # DuckDB adds the text after `~` to the home folder, where Python reads a user's name.
            raise ValueError(
                "'database' starts with ~ and a name, as in ~name/, which DuckDB does not read "
                "as that user's home folder. Write the path itself, or start it with ~/ for "
                "your own home folder."
            )
        if not self.is_motherduck and _DUCKDB_EXTENSION_PREFIX.match(self.database) is not None:
            raise ValueError(
                "'database' starts with a name and a colon, as in sqlite:, so DuckDB would "
                "open it through an extension, which Veridelta does not load. Point it at a "
                "DuckDB file, written as ./name when the name holds a colon, or at an md: "
                "database. Read a SQLite file through a database source, with a sqlite:// URI."
            )
        if self.is_motherduck and "token" in self.database.partition("?")[2].lower():
            raise ValueError(
                "Set the MotherDuck token in 'motherduck_token' or MOTHERDUCK_TOKEN rather "
                "than in 'database', which is printed and logged."
            )
        if self.motherduck_token is not None and not self.is_motherduck:
            raise ValueError("'motherduck_token' is for an md: database; a DuckDB file has none.")
        return self


SourceRef = Annotated[
    SourceConfig
    | SnowflakeConfig
    | DatabricksConfig
    | BigQueryConfig
    | DeltaLakeConfig
    | IcebergConfig
    | DatabaseConfig
    | DuckDBConfig,
    Field(discriminator="type"),
]
"""YAML/Python source or target: file, warehouse, lakehouse, database, or DuckDB."""
