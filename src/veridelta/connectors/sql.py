# Copyright 2026 The Veridelta Contributors
# SPDX-License-Identifier: Apache-2.0

"""Zero-dependency SQL pushdown compiler for warehouse dialects.

Translates `DiffRule` models into Snowflake, Databricks, BigQuery, Postgres,
DuckDB, and T-SQL predicates and assembles inner-join mismatch queries, per-column
mismatch tallies, anti-join queries for added and removed rows, row counts, and
column probes without extracting source tables. It also compiles the statements
database and DuckDB sources read their `table` with, so every SQL string
Veridelta builds is assembled here.

Every dialect-specific spelling lives in a table at module scope rather than in
the method that needs it. Adding a dialect is then a matter of filling in the
tables, and a missing entry fails loudly instead of inheriting some other
dialect's syntax.
"""

import math
import re
from collections.abc import Callable, Collection, Mapping, Sequence
from datetime import date, datetime
from enum import StrEnum
from typing import Final, Literal, NamedTuple, cast

import polars as pl

from veridelta.exceptions import ConfigError, ConnectorError
from veridelta.models import SQL_IDENTIFIER_SEGMENT, CastTarget, DiffRule, SentinelValue
from veridelta.sentinels import usable_sentinels

ROUNDING_SLACK: Final = 2.0**-49
"""How far past its tolerance a difference of floats may land and still match, as a
share of the allowance plus the source value's size.

A float holds `0.01`, `1.01`, and `1.00` only to the nearest binary fraction, so
`1.01 - 1.00` comes out as `0.010000000000000009`, past a tolerance of `0.01`. The
slack is a few units of a double's rounding, so a difference written at the
tolerance matches, and any difference a person could write past it still does not.
The local engine adds the same slack in `veridelta._matching`. Integers and
decimals subtract exactly, so neither engine adds it to them.
"""

ColumnTypes = Mapping[str, pl.DataType]
"""Column name to dtype, as probed from a warehouse relation."""

COUNT_ALIAS = "_veridelta_total"
"""Column alias projected by `compile_count_query` so results stay dialect-neutral."""

DUPLICATE_ROWS_ALIAS = "_veridelta_rows"
"""Per-key row count that `compile_duplicate_key_query` sums over duplicated keys."""

KEYS_ALIAS = "_veridelta_keys"
"""Derived-table alias for the normalized keys `compile_duplicate_key_query` groups."""

DUPLICATES_ALIAS = "_veridelta_duplicates"
"""Derived-table alias for the key groups that occur more than once."""

VALUE_MAP_COLUMN_ALIAS = "_veridelta_column"
"""Integer label of the candidate column a `compile_value_map_query` row counts."""

VALUE_MAP_SOURCE_ALIAS = "_veridelta_source_value"
"""Source value, as the `value_map` stage sees it, in a value map evidence row."""

VALUE_MAP_TARGET_ALIAS = "_veridelta_target_value"
"""Target value that source value lines up with."""

VALUE_MAP_ROWS_ALIAS = "_veridelta_value_rows"
"""Joined rows holding the source value, whatever their target."""

VALUE_MAP_AGREEING_ALIAS = "_veridelta_agreeing_rows"
"""Those rows whose target is the target value."""

SAMPLE_KEY_PREFIX = "_veridelta_key_"
"""Positional alias prefix for each primary key in a changed-row sample."""

SAMPLE_SOURCE_PREFIX = "_veridelta_source_"
"""Positional alias prefix for each compared column's source value, in a changed-row
sample and in the value map query."""

SAMPLE_TARGET_PREFIX = "_veridelta_target_"
"""Positional alias prefix for each compared column's target value, in a changed-row
sample and in the value map query."""

SAMPLE_MATCH_PREFIX = "_veridelta_match_"
"""Positional alias prefix for each compared column's match flag in a sample."""

UNPARSED_PREFIX = "_veridelta_unparsed_"
"""Positional alias prefix for each count in a `compile_unparsed_query` statement."""

FLAG_PREFIX = "_veridelta_flag_"
"""Alias prefix of each match flag a baseline run fetches for a changed row it names."""

_SOURCE_ALIAS = "src"
"""The source relation's alias in every statement that reads both sides."""

_TARGET_ALIAS = "tgt"
"""The target relation's alias in every statement that reads both sides."""

_SOURCE_CTE = "_src_normalized"
"""The CTE holding the source's normalized columns."""

_TARGET_CTE = "_tgt_normalized"
"""The CTE holding the target's normalized columns."""

_JOINED_CTE = "_veridelta_joined"
"""The value map query's CTE, pairing each candidate's values on the keys."""


class SampleQuery(NamedTuple):
    """A changed-row sample statement and the names its positional aliases stand for.

    Attributes:
        statement (str): The SQL to run.
        renames (dict[str, str]): Positional alias to the name the local engine
            gives that column: each key's own name, then `{column}_source`,
            `{column}_target`, and `{column}_is_match` per compared column.
    """

    statement: str
    renames: dict[str, str]


class UnparsedQuery(NamedTuple):
    """A count of the values a `datetime_format` or a `cast_to` cannot read, per column.

    Attributes:
        statement (str): The SQL to run, which returns one row.
        columns (tuple[tuple[str, str], ...]): For each of the first counts, in
            the order the statement selects them, the column as the target
            names it and its `datetime_format`.
        casts (tuple[tuple[str, str], ...]): For each count after those, the
            column as the target names it and its `cast_to`.
    """

    statement: str
    columns: tuple[tuple[str, str], ...]
    casts: tuple[tuple[str, str], ...] = ()


SAMPLE_BUCKETS: Final = 1_000_000
"""Resolution of a value map sample: rows whose key hash falls in the first
`sample_fraction * SAMPLE_BUCKETS` buckets are kept, locally and in SQL."""

_Projection = tuple[str, str, DiffRule | None]
"""Stored source name, projected name, and the rule normalizing it, if any."""


class SQLDialect(StrEnum):
    """Warehouse SQL dialects supported by the pushdown compiler.

    `POSTGRES` runs where two database sources on one Postgres connection opt
    into pushdown, and `DUCKDB` where two DuckDB tables in one database do.
    `TSQL` is the SQL Server family's dialect, written only in what Synapse
    dedicated SQL pools run, so one dialect serves SQL Server, Azure SQL, and
    Synapse. `REDSHIFT` runs where two database sources on one Redshift
    connection opt into pushdown. The differential test harness also runs `DUCKDB` output, so the
    compiled SQL itself, not a rewrite of it, is checked against the local engine.
    """

    SNOWFLAKE = "snowflake"
    DATABRICKS = "databricks"
    DUCKDB = "duckdb"
    BIGQUERY = "bigquery"
    POSTGRES = "postgres"
    TSQL = "tsql"
    REDSHIFT = "redshift"


# `cast_to` reaches SQL only through this table, since SQL cannot quote or bind a type name.
_CAST_KEYWORDS: Final[dict[SQLDialect, dict[CastTarget, str]]] = {
    SQLDialect.SNOWFLAKE: {
        "Int64": "BIGINT",
        "Float64": "FLOAT",
        "String": "VARCHAR",
        "Boolean": "BOOLEAN",
        "Date": "DATE",
        "Datetime": "TIMESTAMP_NTZ",
    },
    SQLDialect.DATABRICKS: {
        "Int64": "BIGINT",
        "Float64": "DOUBLE",
        "String": "STRING",
        "Boolean": "BOOLEAN",
        "Date": "DATE",
        "Datetime": "TIMESTAMP",
    },
    SQLDialect.DUCKDB: {
        "Int64": "BIGINT",
        "Float64": "DOUBLE",
        "String": "VARCHAR",
        "Boolean": "BOOLEAN",
        "Date": "DATE",
        "Datetime": "TIMESTAMP",
    },
    # DATETIME has no zone, like Polars' `Datetime`; TIMESTAMP is an instant.
    SQLDialect.BIGQUERY: {
        "Int64": "INT64",
        "Float64": "FLOAT64",
        "String": "STRING",
        "Boolean": "BOOL",
        "Date": "DATE",
        "Datetime": "DATETIME",
    },
    SQLDialect.POSTGRES: {
        "Int64": "BIGINT",
        "Float64": "DOUBLE PRECISION",
        "String": "TEXT",
        "Boolean": "BOOLEAN",
        "Date": "DATE",
        "Datetime": "TIMESTAMP",
    },
    # BIT turns every nonzero number into 1, as Polars turns it into true.
    SQLDialect.TSQL: {
        "Int64": "BIGINT",
        "Float64": "FLOAT",
        "String": "NVARCHAR(MAX)",
        "Boolean": "BIT",
        "Date": "DATE",
        "Datetime": "DATETIME2",
    },
    # Redshift turns TEXT into VARCHAR(256), which would cut longer values.
    SQLDialect.REDSHIFT: {
        "Int64": "BIGINT",
        "Float64": "DOUBLE PRECISION",
        "String": "VARCHAR(MAX)",
        "Boolean": "BOOLEAN",
        "Date": "DATE",
        "Datetime": "TIMESTAMP",
    },
}
"""`cast_to` value to the type keyword each dialect spells it with."""

# Postgres casts only `integer` to `boolean`, and BigQuery only `INT64` and `STRING` to `BOOL`.
_ZERO_TEST_BOOLEANS: Final[frozenset[SQLDialect]] = frozenset(
    {SQLDialect.POSTGRES, SQLDialect.BIGQUERY, SQLDialect.REDSHIFT}
)
"""Dialects that turn a number into a boolean by comparing it with zero."""

_IDENTIFIER_QUOTES: Final[dict[SQLDialect, tuple[str, str]]] = {
    SQLDialect.SNOWFLAKE: ('"', '"'),
    SQLDialect.DATABRICKS: ("`", "`"),
    SQLDialect.DUCKDB: ('"', '"'),
    SQLDialect.BIGQUERY: ("`", "`"),
    SQLDialect.POSTGRES: ('"', '"'),
    # Brackets need no session setting, where double quotes need QUOTED_IDENTIFIER on.
    SQLDialect.TSQL: ("[", "]"),
    SQLDialect.REDSHIFT: ('"', '"'),
}
"""The opening and closing character each dialect quotes identifiers with."""

_LITERAL_ESCAPES: Final[dict[SQLDialect, tuple[tuple[str, str], ...]]] = {
    # Snowflake and Databricks read backslash escapes, so a trailing backslash would escape the
    # closing quote. Backslashes double first, before any other escape adds one.
    SQLDialect.SNOWFLAKE: (("\\", "\\\\"), ("'", "''")),
    # Databricks reads `''` as two adjacent literals and joins them, dropping the apostrophe.
    # Spark replaces `${...}` in the raw statement before it parses it, with session conf,
    # environment, or JVM values. Spark's `unescapeSQLString` reads `\uXXXX` only after that,
    # so `$` written as `\u0024` reaches the literal, and a regex or a replacement, unchanged.
    SQLDialect.DATABRICKS: (("\\", "\\\\"), ("'", "\\'"), ("$", "\\u0024")),
    # DuckDB follows the SQL standard, where a backslash is ordinary text.
    SQLDialect.DUCKDB: (("'", "''"),),
    # BigQuery reads backslash escapes too, rejects unknown ones, and refuses a raw line break.
    SQLDialect.BIGQUERY: (("\\", "\\\\"), ("'", "\\'"), ("\n", "\\n"), ("\r", "\\r")),
    # Postgres follows the standard too; its session checks `standard_conforming_strings` is on.
    SQLDialect.POSTGRES: (("'", "''"),),
    # T-SQL reads a backslash as ordinary text, except before a line break: `_LITERAL_REFUSALS`.
    SQLDialect.TSQL: (("'", "''"),),
    # Redshift reads backslash escapes, as its QUOTE_LITERAL shows by doubling them.
    SQLDialect.REDSHIFT: (("\\", "\\\\"), ("'", "''")),
}
"""Replacements that keep text inside a single-quoted literal, applied in order."""

_LITERAL_PREFIXES: Final[dict[SQLDialect, str]] = {
    SQLDialect.SNOWFLAKE: "",
    SQLDialect.DATABRICKS: "",
    SQLDialect.DUCKDB: "",
    SQLDialect.BIGQUERY: "",
    SQLDialect.POSTGRES: "",
    # Without `N`, a literal is `varchar` in the database's code page, which loses other text.
    SQLDialect.TSQL: "N",
    SQLDialect.REDSHIFT: "",
}
"""What each dialect writes before a string literal's opening quote."""

_LITERAL_REFUSALS: Final[dict[SQLDialect, tuple[re.Pattern[str], str]]] = {
    SQLDialect.TSQL: (
        re.compile(r"\\[\r\n]"),
        "it reads a backslash before a line break as a line continuation and drops both",
    ),
}
"""Text a dialect cannot hold in a literal, and why, for the dialects that have any."""

_STRPTIME_DIRECTIVES: Final[dict[SQLDialect, dict[str, str]]] = {
    SQLDialect.SNOWFLAKE: {
        "Y": "YYYY",
        "m": "MM",
        "d": "DD",
        "H": "HH24",
        "M": "MI",
        "S": "SS",
        "f": "FF6",
        "z": "TZHTZM",
        "%": '"%"',
    },
    SQLDialect.DATABRICKS: {
        "Y": "yyyy",
        "m": "MM",
        "d": "dd",
        "H": "HH",
        "M": "mm",
        "S": "ss",
        "f": "SSSSSS",
        "z": "XX",
        "%": "'%'",
    },
    SQLDialect.DUCKDB: {
        "Y": "%Y",
        "m": "%m",
        "d": "%d",
        "H": "%H",
        "M": "%M",
        "S": "%S",
        "f": "%f",
        "z": "%z",
        "%": "%%",
    },
    # No `f`: BigQuery spells a fraction only as part of its seconds, `%E*S`.
    # `%Ez` also reads `+05:30`, as Polars' `%z` does; BigQuery's `%z` does not.
    SQLDialect.BIGQUERY: {
        "Y": "%Y",
        "m": "%m",
        "d": "%d",
        "H": "%H",
        "M": "%M",
        "S": "%S",
        "z": "%Ez",
        "%": "%%",
    },
}
"""Python `strptime` directive to its spelling in each dialect's format language."""

_FORMAT_LITERAL_QUOTES: Final[dict[SQLDialect, str]] = {
    SQLDialect.SNOWFLAKE: '"',
    SQLDialect.DATABRICKS: "'",
    # DuckDB and BigQuery mark directives with `%`, so their literals need no wrapper.
    SQLDialect.DUCKDB: "",
    SQLDialect.BIGQUERY: "",
}
"""Character each dialect wraps a literal run of a format string in."""

# The set excludes both quote characters, so a literal run cannot close its quotes early.
_FORMAT_LITERALS: Final[frozenset[str]] = frozenset(" -/:.,_T")
"""Characters allowed between directives in a `datetime_format`."""

_PARSE_FUNCTIONS: Final[dict[SQLDialect, str]] = {
    SQLDialect.SNOWFLAKE: "TRY_TO_TIMESTAMP",
    SQLDialect.DATABRICKS: "try_to_timestamp",
    SQLDialect.DUCKDB: "try_strptime",
    SQLDialect.BIGQUERY: "SAFE.PARSE_DATETIME",
}
"""Each dialect's non-throwing parse. It reads a value the format does not fit as NULL,
which `compile_unparsed_query` counts before any comparison runs."""

_WIDENED_FLOAT_SENTINELS: Final[dict[SQLDialect, str]] = {
    SQLDialect.DUCKDB: "CAST({} AS DOUBLE)",
}
"""How a dialect reads a 32-bit float before it meets a numeric sentinel.

Polars compares the column with the sentinel as two 64-bit floats, where the
stored `0.1` is `0.10000000149`, so the sentinel `0.1` never meets it. DuckDB
narrows the sentinel to 32 bits instead, unless the column is widened first.
Postgres widens the column by itself, and no run has shown what the others do.
"""

_PARSED_PAST_THE_FORMAT: Final[dict[SQLDialect, str]] = {
    SQLDialect.DUCKDB: r"regexp_matches({}, '[ \t\n\r\f\v]$')",
}
"""How a dialect tests for text its parse reads although the format does not fit it.

DuckDB's `try_strptime` reads a value with whitespace after the date, where
Polars stops on it, so `compile_unparsed_query` counts such a value too. No
run has shown what the other dialects' parsers read past a format.
"""

_DATETIME_FORMAT_REFUSALS: Final[dict[SQLDialect, str]] = {
    SQLDialect.POSTGRES: (
        "it has no parse that returns NULL for a value it cannot read, so one bad row would "
        "fail the whole statement, where a local run counts such values"
    ),
    SQLDialect.TSQL: (
        "its TRY_CONVERT reads a fixed list of numbered styles, not a format string, so most "
        "formats have no spelling"
    ),
    SQLDialect.REDSHIFT: (
        "its TO_TIMESTAMP fails on a value it cannot read, so one bad row would fail the "
        "whole statement, where a local run counts such values"
    ),
}
"""Why each dialect without a format-string parse refuses `datetime_format`."""

_BIGQUERY_OFFSET_PARSE: Final = "SAFE.PARSE_TIMESTAMP"
"""BigQuery's non-throwing parse for a format that reads a UTC offset."""

_INFINITY_LITERALS: Final[dict[SQLDialect, str | None]] = {
    SQLDialect.SNOWFLAKE: "'inf'::FLOAT",
    SQLDialect.DATABRICKS: "CAST('Infinity' AS DOUBLE)",
    SQLDialect.DUCKDB: "'inf'::DOUBLE",
    SQLDialect.BIGQUERY: "CAST('inf' AS FLOAT64)",
    SQLDialect.POSTGRES: "'Infinity'::double precision",
    # A T-SQL FLOAT holds no infinity and no NaN, so every stored value is finite.
    SQLDialect.TSQL: None,
    SQLDialect.REDSHIFT: "CAST('Infinity' AS DOUBLE PRECISION)",
}
"""Each dialect's positive infinity, which bounds the finite values a tolerance may apply to,
or None where every value the dialect stores is finite."""

_EDIT_DISTANCE_FUNCTIONS: Final[dict[SQLDialect, str]] = {
    # Snowflake's optional third argument caps the result, and Databricks' returns -1 above it
    # and needs Runtime 13.3, so neither is portable.
    SQLDialect.SNOWFLAKE: "EDITDISTANCE",
    SQLDialect.DATABRICKS: "levenshtein",
    SQLDialect.BIGQUERY: "EDIT_DISTANCE",
}
"""Each dialect's Levenshtein distance, always called with two arguments."""

_EDIT_DISTANCE_REFUSALS: Final[dict[SQLDialect, str]] = {
    SQLDialect.POSTGRES: (
        "its levenshtein needs the fuzzystrmatch extension and refuses text longer than "
        "255 characters"
    ),
    SQLDialect.DUCKDB: (
        "its levenshtein counts UTF-8 bytes, not characters, so an accented letter counts "
        "as two edits, and MotherDuck has counted such a letter as one edit and as two"
    ),
    SQLDialect.TSQL: ("Synapse and SQL Server before 2025 have no edit distance function"),
    SQLDialect.REDSHIFT: "it has no edit distance function",
}
"""Why each dialect without an edit distance function refuses `max_levenshtein_distance`."""


_REGEX_REPLACE_FLAGS: Final[dict[SQLDialect, str]] = {
    SQLDialect.SNOWFLAKE: "",
    SQLDialect.DATABRICKS: "",
    SQLDialect.DUCKDB: ", 'g'",
    SQLDialect.BIGQUERY: "",
    SQLDialect.POSTGRES: ", 'g'",
    # Redshift replaces every match already; `p` reads the pattern as PCRE, nearer Polars' regex.
    SQLDialect.REDSHIFT: ", 1, 'p'",
}
"""Trailing `REGEXP_REPLACE` arguments to replace every match, as Polars' `replace_all` does."""

_REGEX_REPLACE_REFUSALS: Final[dict[SQLDialect, str]] = {
    SQLDialect.TSQL: "Synapse and SQL Server before 2025 have no REGEXP_REPLACE",
}
"""Why each dialect without `REGEXP_REPLACE` refuses `regex_replace`."""

_PLAIN_REPLACEMENTS: Final[dict[SQLDialect, str]] = {
    SQLDialect.REDSHIFT: (
        "its REGEXP_REPLACE documents no way to refer to a group or to escape a character in "
        "the replacement"
    ),
}
"""Why each dialect takes only plain text as a replacement: no group, `$`, or backslash."""


_REFERENCE_NAME: Final = re.compile(r"[_0-9A-Za-z]+")
"""The name after a bare `$` in a Polars replacement: the longest run of these characters."""

_GROUP_NUMBER: Final = re.compile(r"[0-9]+")
"""A reference name that Polars reads as a group number rather than a group name."""

_HIGHEST_GROUP: Final = 9
"""The highest group a warehouse replacement can refer to: their references are one digit."""


def _reference_at(replacement: str, index: int) -> tuple[str, int] | None:
    """Read the group reference that starts at a `$` in a Polars replacement."""
    if replacement.startswith("{", index + 1):
        close = replacement.find("}", index + 2)
        if close == -1:
            return None
        return replacement[index + 2 : close], close + 1
    # Polars follows the `regex` crate: `$1a` names the group `1a`, not group 1.
    name = _REFERENCE_NAME.match(replacement, index + 1)
    if name is None:
        return None
    return name.group(), name.end()


def _replacement_tokens(pattern: str, replacement: str) -> list[str | int]:
    """Split a Polars replacement into runs of plain text and group numbers."""
    tokens: list[str | int] = []
    text: list[str] = []
    index = 0
    while index < len(replacement):
        if replacement.startswith("$$", index):
            text.append("$")
            index += 2
            continue
        reference = _reference_at(replacement, index) if replacement[index] == "$" else None
        if reference is None:
            text.append(replacement[index])
            index += 1
            continue
        name, index = reference
        if text:
            tokens.append("".join(text))
            text.clear()
        tokens.append(_group_number(pattern, replacement, name))
    if text:
        tokens.append("".join(text))
    return tokens


def _group_number(pattern: str, replacement: str, name: str) -> int:
    """Return the group a reference names, if a warehouse can refer to it."""
    where = f"regex_replace replacement '{replacement}' for pattern '{pattern}'"
    if _GROUP_NUMBER.fullmatch(name) is None:
        raise ConfigError(
            f"{where} refers to a group by name (${{{name}}}), which SQL pushdown cannot "
            "write: warehouses refer to groups by number only. Use the group's number, "
            "and braces to keep it apart from text that follows, as in ${1}a."
        )
    number = int(name)
    if number > _HIGHEST_GROUP:
        raise ConfigError(
            f"{where} refers to group {number}, but warehouses refer to groups 0 through 9 only."
        )
    return number


_SHORTHAND_CLASSES: Final[dict[str, str | None]] = {
    "d": "[0-9]",
    "D": "[^0-9]",
    "w": "[A-Za-z0-9_]",
    "W": "[^A-Za-z0-9_]",
    "s": r"[ \t\n\r\f\v]",
    "S": r"[^ \t\n\r\f\v]",
    "b": None,
    "B": None,
}
r"""Each shorthand class a pattern can hold after a backslash, and the characters to write instead.

Polars reads `\d`, `\w`, `\s`, and the word boundary `\b` over every script:
a full-width digit is a digit, `ü` is a letter, and a no-break space is a
space. DuckDB reads each as ASCII, Postgres reads some by the database's
locale, and no run has shown what the other engines read. The explicit class
names its characters, so every engine and a local run read it alike. No class
stands for a boundary.
"""


def _shorthand_class(pattern: str) -> str | None:
    r"""Return the letter of the first shorthand class a pattern holds, or None.

    A backslash escapes the character after it, so `\\d` is a backslash and
    the letter `d`, and holds no class.
    """
    index = 0
    while index < len(pattern) - 1:
        if pattern[index] != "\\":
            index += 1
            continue
        if pattern[index + 1] in _SHORTHAND_CLASSES:
            return pattern[index + 1]
        index += 2
    return None


_NAMED_CLASSES: Final[dict[str, str]] = {
    "alnum": "0-9A-Za-z",
    "alpha": "A-Za-z",
    "ascii": r"\x00-\x7F",
    "blank": r" \t",
    "cntrl": r"\x00-\x1F\x7F",
    "digit": "0-9",
    "graph": "!-~",
    "lower": "a-z",
    "print": " -~",
    "punct": r"!-/:-@\[-`{-~",
    "space": r" \t\n\r\f\v",
    "upper": "A-Z",
    "word": "0-9A-Za-z_",
    "xdigit": "0-9A-Fa-f",
}
"""Each class a pattern can name inside a bracket class, as in `[[:alpha:]]`, and the
characters to write there instead.

Polars reads each name over ASCII, so `ü` is no letter. Postgres reads most of them by
the database's locale, where `ü` is one, and refuses the negated `[:^alpha:]`. The
characters read alike in both.
"""

_NAMED_CLASS_READERS: Final = frozenset({SQLDialect.DUCKDB})
"""The dialects a run has shown to read every named class as Polars does, over ASCII."""

_NAMED_CLASS: Final = re.compile(r"\[:(\^?)([a-z]+):\]")
"""A class named inside a bracket class, with the `^` that negates it."""

_SET_OPERATORS: Final = ("&&", "--", "~~")
"""What Polars reads inside a bracket class as the intersection, the difference, and the
symmetric difference of two sets, and a database reads as characters."""


def _sets_in_classes(pattern: str) -> list[str]:
    r"""List what a pattern holds inside a bracket class that Polars reads as a set.

    That is each named class, such as `[:alpha:]`, then the first `[` that
    opens a class inside a class or the first set operator, where the walk
    ends. A backslash escapes the character after it, and a `]` that opens a
    class, or follows its `^`, is text.
    """
    found: list[str] = []
    index = 0
    in_class = False
    while index < len(pattern):
        char = pattern[index]
        if char == "\\":
            index += 2
        elif not in_class:
            index += 1
            if char == "[":
                in_class = True
                index += pattern.startswith("^", index)
                index += pattern.startswith("]", index)
        elif char == "[":
            named = _NAMED_CLASS.match(pattern, index)
            # Polars reads a name it does not know as a class of those characters.
            if named is None or named.group(2) not in _NAMED_CLASSES:
                return [*found, "["]
            found.append(named.group(0))
            index = named.end()
        elif pattern.startswith(_SET_OPERATORS, index):
            return [*found, pattern[index : index + 2]]
        else:
            in_class = char != "]"
            index += 1
    return found


_FLAG_GROUP: Final = re.compile(r"\(\?([A-Za-z]+)")
"""The flags a group such as `(?is)` sets, at the parenthesis that opens it."""


def _dot_within_a_line(pattern: str) -> str:
    r"""Write each `.` of a Polars pattern so that Postgres stops it at a line break.

    Polars reads `.` as any character but a line break, and Postgres as any
    character. `[^\n]` reads in Postgres what `.` reads in Polars. A `.`
    inside a class or after a backslash is text and stays, and so does every
    `.` of a pattern that sets the `s` flag, which lets it cross lines in both.
    """
    written: list[str] = []
    index = 0
    in_class = False
    while index < len(pattern):
        char = pattern[index]
        end = index + 1
        if char == "\\":
            end = index + 2
        elif in_class:
            named = pattern.find(":]", index + 2) if pattern.startswith("[:", index) else -1
            if named != -1:
                end = named + 2
            elif char == "]":
                in_class = False
        elif char == "[":
            in_class = True
            # A `]` that opens a class, or follows its `^`, is text and does not close it.
            end += pattern.startswith("^", end)
            end += pattern.startswith("]", end)
        elif char == ".":
            written.append("[^\\n]")
            index = end
            continue
        else:
            flags = _FLAG_GROUP.match(pattern, index)
            if flags is not None and "s" in flags.group(1):
                return pattern
        written.append(pattern[index:end])
        index = end
    return "".join(written)


# Zero-width spaces and byte-order marks are not whitespace to Polars, so they stay out.
_WHITESPACE_CHARACTERS: Final = (
    "\t\n\x0b\x0c\r \x85\xa0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006"
    "\u2007\u2008\u2009\u200a\u2028\u2029\u202f\u205f\u3000"
)
"""The characters Polars' `strip_chars` removes: Unicode's `White_Space` set."""

_TRIM_FUNCTIONS: Final[dict[str, str]] = {"left": "LTRIM", "right": "RTRIM", "both": "TRIM"}
"""The trim function for each `whitespace_mode` that strips something."""

_TRIM_SIDES: Final[dict[str, str]] = {"left": "LEADING", "right": "TRAILING", "both": "BOTH"}
"""The side keyword of the standard `TRIM(side characters FROM value)` form, by mode."""

_TrimForm = Literal["functions", "standard", "characters_first"]
"""How a dialect trims characters: `TRIM`, `LTRIM`, and `RTRIM` with the characters
second; the standard `TRIM(side characters FROM value)`; or `TRIM(characters FROM
value)` for both sides and `LTRIM` and `RTRIM` for one."""

_TRIM_FORMS: Final[dict[SQLDialect, _TrimForm]] = {
    SQLDialect.SNOWFLAKE: "functions",
    # Databricks' two-argument `ltrim` and `rtrim` take characters first and are deprecated.
    SQLDialect.DATABRICKS: "standard",
    SQLDialect.DUCKDB: "functions",
    SQLDialect.BIGQUERY: "functions",
    SQLDialect.POSTGRES: "functions",
    # Synapse has no LEADING or TRAILING keyword.
    SQLDialect.TSQL: "characters_first",
    SQLDialect.REDSHIFT: "standard",
}
"""The form each dialect trims characters with."""


# Thirty-eight digits hold every difference of two 64-bit values, signed or not, and `ABS` of
# the smallest `BIGINT`, which overflows in the column's own type.
_WIDE_INTEGER_TYPES: Final[dict[SQLDialect, str]] = {
    SQLDialect.SNOWFLAKE: "NUMBER(38, 0)",
    SQLDialect.DATABRICKS: "DECIMAL(38, 0)",
    SQLDialect.DUCKDB: "DECIMAL(38, 0)",
    # NUMERIC keeps 29 integer digits, more than any INT64 difference needs.
    SQLDialect.BIGQUERY: "NUMERIC",
    SQLDialect.POSTGRES: "NUMERIC(38, 0)",
    SQLDialect.TSQL: "DECIMAL(38, 0)",
    SQLDialect.REDSHIFT: "DECIMAL(38, 0)",
}
"""An exact integer type wide enough to subtract any two stored integers in."""


# No engine hashes as Polars does: a warehouse sample is repeatable but differs from a local one.
_SAMPLE_HASH_FUNCTIONS: Final[dict[SQLDialect, str]] = {
    SQLDialect.SNOWFLAKE: "HASH",
    SQLDialect.DATABRICKS: "xxhash64",
    SQLDialect.DUCKDB: "hash",
    SQLDialect.BIGQUERY: "FARM_FINGERPRINT",
    SQLDialect.POSTGRES: "hashtextextended",
    SQLDialect.TSQL: "HASHBYTES",
    SQLDialect.REDSHIFT: "FNV_HASH",
}
"""Each dialect's hash of several values, for sampling value map evidence by key."""

_RowLimit = Literal["LIMIT", "TOP"]
"""Where a dialect limits a statement's rows: `LIMIT n` at its end, or `TOP (n)` first."""

_ROW_LIMITS: Final[dict[SQLDialect, _RowLimit]] = {
    SQLDialect.SNOWFLAKE: "LIMIT",
    SQLDialect.DATABRICKS: "LIMIT",
    SQLDialect.DUCKDB: "LIMIT",
    SQLDialect.BIGQUERY: "LIMIT",
    SQLDialect.POSTGRES: "LIMIT",
    SQLDialect.TSQL: "TOP",
    SQLDialect.REDSHIFT: "LIMIT",
}
"""How each dialect limits the rows of a changed-row sample."""

_BOOLEAN_VALUES: Final[dict[SQLDialect, bool]] = {
    SQLDialect.SNOWFLAKE: True,
    SQLDialect.DATABRICKS: True,
    SQLDialect.DUCKDB: True,
    SQLDialect.BIGQUERY: True,
    SQLDialect.POSTGRES: True,
    # T-SQL has no boolean values: a predicate is projected through CASE as a BIT.
    SQLDialect.TSQL: False,
    SQLDialect.REDSHIFT: True,
}
"""Whether each dialect has boolean values, so a predicate can be projected or coalesced."""

_BOOLEAN_LITERALS: Final[dict[SQLDialect, tuple[str, str]]] = {
    SQLDialect.SNOWFLAKE: ("FALSE", "TRUE"),
    SQLDialect.DATABRICKS: ("FALSE", "TRUE"),
    SQLDialect.DUCKDB: ("FALSE", "TRUE"),
    SQLDialect.BIGQUERY: ("FALSE", "TRUE"),
    SQLDialect.POSTGRES: ("FALSE", "TRUE"),
    SQLDialect.TSQL: ("0", "1"),
    SQLDialect.REDSHIFT: ("FALSE", "TRUE"),
}
"""How each dialect writes false and true as values of a boolean column."""

_WIDE_COUNTS: Final[dict[SQLDialect, bool]] = {
    SQLDialect.SNOWFLAKE: False,
    SQLDialect.DATABRICKS: False,
    SQLDialect.DUCKDB: False,
    SQLDialect.BIGQUERY: False,
    SQLDialect.POSTGRES: False,
    # T-SQL's COUNT(*) and SUM of an INT are INT, which overflows past 2,147,483,647 rows.
    SQLDialect.TSQL: True,
    SQLDialect.REDSHIFT: False,
}
"""Whether each dialect must count rows as `COUNT_BIG` and sum flags as `BIGINT`."""

_CEIL_FUNCTIONS: Final[dict[SQLDialect, str]] = {
    SQLDialect.SNOWFLAKE: "CEIL",
    SQLDialect.DATABRICKS: "CEIL",
    SQLDialect.DUCKDB: "CEIL",
    SQLDialect.BIGQUERY: "CEIL",
    SQLDialect.POSTGRES: "CEIL",
    SQLDialect.TSQL: "CEILING",
    SQLDialect.REDSHIFT: "CEIL",
}
"""Each dialect's ceiling function."""

_NullSafeEquality = Literal["equal_null", "spaceship", "distinct", "spelled_out"]
"""How a dialect writes equality that holds for two NULLs."""

_NULL_SAFE_EQUALITY: Final[dict[SQLDialect, _NullSafeEquality]] = {
    SQLDialect.SNOWFLAKE: "equal_null",
    SQLDialect.DATABRICKS: "spaceship",
    # BigQuery's IS NOT DISTINCT FROM also treats two NaNs as equal.
    SQLDialect.DUCKDB: "distinct",
    SQLDialect.BIGQUERY: "distinct",
    SQLDialect.POSTGRES: "distinct",
    # Synapse and Redshift have no IS DISTINCT FROM.
    SQLDialect.TSQL: "spelled_out",
    SQLDialect.REDSHIFT: "spelled_out",
}
"""The form each dialect writes null-safe equality in."""

_EXACT_TEXT: Final[dict[SQLDialect, str | None]] = {
    SQLDialect.SNOWFLAKE: None,
    SQLDialect.DATABRICKS: None,
    # A column, or the session's `default_collation`, can be NOCASE or NOACCENT, and the
    # collation follows the value through every function. `C` compares bytes.
    SQLDialect.DUCKDB: "({} COLLATE C)",
    SQLDialect.BIGQUERY: None,
    # A column can carry a collation that calls different text equal, as an ICU collation
    # created with `deterministic = false` does. `"C"` compares bytes.
    SQLDialect.POSTGRES: '({} COLLATE "C")',
    # The default collation ignores case and accents, and `=` ignores trailing spaces under
    # every collation. A binary collation compares code points, and a sentinel after the
    # value makes trailing spaces count. A NULL stays NULL, as the session checks.
    SQLDialect.TSQL: "({} + N'|') COLLATE Latin1_General_100_BIN2",
    # Redshift ignores trailing spaces, and a database can be created to ignore case too.
    SQLDialect.REDSHIFT: "COLLATE({} || '|', 'case_sensitive')",
}
"""How each dialect wraps a text operand so `=`, `IN`, and `GROUP BY` compare it as Polars
does, character for character, or None where no run has shown the dialect needs it."""

_TEXT_ENTRIES: Final[dict[SQLDialect, str | None]] = {
    SQLDialect.SNOWFLAKE: None,
    SQLDialect.DATABRICKS: None,
    # A UUID or a JSON column is text to Polars, and DuckDB takes a collation, a trim, a
    # case fold, and a regular expression only on a VARCHAR. The cast leaves a VARCHAR as
    # it is, and writes the other two as the text a local run reads.
    SQLDialect.DUCKDB: "CAST({} AS VARCHAR)",
    SQLDialect.BIGQUERY: None,
    # `citext` and `character(n)` compare by their own rules, a `jsonb` by its parsed value,
    # and a regular expression refuses a nondeterministic collation. `concat` writes each
    # as the text a local run reads, a `character(n)` with its padding, which a cast to
    # `text` drops. It writes a NULL as empty text, so the NULL is kept first.
    SQLDialect.POSTGRES: '(CASE WHEN {0} IS NULL THEN NULL ELSE concat({0}) END COLLATE "default")',
    # So TRIM, LOWER, and IN match characters by code point, not by collation weight.
    SQLDialect.TSQL: "CAST({} AS NVARCHAR(MAX)) COLLATE Latin1_General_100_BIN2",
    SQLDialect.REDSHIFT: None,
}
"""How each dialect reads a stored text column before any stage, or None to read it as stored."""

_AWARE_TIMESTAMP_ENTRIES: Final[dict[SQLDialect, str | None]] = {
    SQLDialect.SNOWFLAKE: None,
    SQLDialect.DATABRICKS: None,
    SQLDialect.DUCKDB: None,
    SQLDialect.BIGQUERY: None,
    SQLDialect.POSTGRES: None,
    # ConnectorX applies a DATETIMEOFFSET's offset twice, so keys and samples come back at zero.
    SQLDialect.TSQL: "SWITCHOFFSET({}, '+00:00')",
    SQLDialect.REDSHIFT: None,
}
"""How each dialect reads a stored timestamp with a time zone, or None to read it as stored."""

_FLOAT_TEXT_REFUSALS: Final[dict[SQLDialect, str]] = {
    SQLDialect.TSQL: (
        "its FLOAT becomes text with six significant digits, so two different numbers "
        "could become the same text"
    ),
    SQLDialect.REDSHIFT: (
        "its DOUBLE PRECISION becomes text with 15 significant digits unless "
        "extra_float_digits says otherwise, so two different numbers could become the same text"
    ),
}
"""Why each dialect that writes floats as text another way than Polars refuses to."""


_YEAR_TEXT: Final = "([1-9][0-9]{3}|0[1-9][0-9]{2}|00[1-9][0-9]|000[1-9])"
_DATE_TEXT: Final = _YEAR_TEXT + "-(0[1-9]|1[0-2])-(0[1-9]|[12][0-9]|3[01])"

_CAST_TEXT_PATTERNS: Final[dict[CastTarget, str]] = {
    "Int64": "[+-]?[0-9]+",
    "Float64": "[+-]?([0-9]+([.][0-9]*)?|[.][0-9]+)([eE][+-]?[0-9]{1,3})?",
    "Date": _DATE_TEXT,
    "Datetime": _DATE_TEXT + "T([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9]([.][0-9]{1,6})?",
}
"""The text `cast_to` reads as each target in a pushdown run, as a regular expression.

Each is text Polars reads too, and reads as the same value: digits for an
integer, plain or exponent notation for a float, `2026-01-31` for a date, and
`2026-01-31T10:30:00` with up to six fraction digits for a timestamp. Polars
reads a little more, such as `inf`, a day written `2026-1-5`, or a seventh
fraction digit, which databases read in other ways or not at all. A pattern
holds no quote and no backslash, so every dialect writes it as it stands.
"""

_POSTGRES_DAY_IN_MONTH: Final = (
    "EXTRACT(MONTH FROM make_date(CAST(SUBSTR({0}, 1, 4) AS INTEGER), "
    "CAST(SUBSTR({0}, 6, 2) AS INTEGER), 1) + (CAST(SUBSTR({0}, 9, 2) AS INTEGER) - 1)) "
    "= CAST(SUBSTR({0}, 6, 2) AS INTEGER)"
)
"""Whether text shaped as a date names a day its month has, where Postgres has no `TRY_CAST`."""

_CAST_TEXT_CHECKS: Final[dict[SQLDialect, dict[CastTarget, str]]] = {
    # The pattern keeps out what DuckDB reads and Polars does not, such as `' 7 '` or `1.5`
    # for an integer. `TRY_CAST` keeps out what the pattern cannot: a number past the type's
    # range, or the day `2026-02-30`.
    SQLDialect.DUCKDB: {
        "Int64": "(regexp_full_match({0}, {1}) AND TRY_CAST({0} AS BIGINT) IS NOT NULL)",
        "Float64": "(regexp_full_match({0}, {1}) AND TRY_CAST({0} AS DOUBLE) IS NOT NULL)",
        "Date": "(regexp_full_match({0}, {1}) AND TRY_CAST({0} AS DATE) IS NOT NULL)",
        "Datetime": "(regexp_full_match({0}, {1}) AND TRY_CAST({0} AS TIMESTAMP) IS NOT NULL)",
    },
    # Postgres has no cast that returns NULL, so each test past the pattern is arithmetic. A
    # `CASE` runs its `THEN` only for text the pattern fits. Postgres refuses text beyond a
    # float's range, where Polars reads infinity or zero, so such text is held not to convert.
    SQLDialect.POSTGRES: {
        "Int64": (
            "(CASE WHEN {0} ~ {1} THEN CAST({0} AS NUMERIC) BETWEEN -9223372036854775808 "
            "AND 9223372036854775807 ELSE FALSE END)"
        ),
        "Float64": (
            "(CASE WHEN {0} ~ {1} THEN ABS(CAST({0} AS NUMERIC)) < 1e308 AND "
            "(CAST({0} AS NUMERIC) = 0 OR ABS(CAST({0} AS NUMERIC)) >= 1e-307) ELSE FALSE END)"
        ),
        "Date": "(CASE WHEN {0} ~ {1} THEN " + _POSTGRES_DAY_IN_MONTH + " ELSE FALSE END)",
        "Datetime": "(CASE WHEN {0} ~ {1} THEN " + _POSTGRES_DAY_IN_MONTH + " ELSE FALSE END)",
    },
}
"""How each dialect tests that text converts to a `cast_to` target, given the text and its pattern.

A local run stops on text its cast cannot read. A database's own cast reads
more: DuckDB rounds `'1.5'` to the integer `2`, and both it and Postgres read
`' 7 '` as `7`. So a run counts the text that fails the test and stops on a
count above zero, before any comparison. A dialect with no entry refuses to
cast text, since no run has shown which text its cast reads.
"""

_CAST_TEXT_ANCHORS: Final[dict[SQLDialect, str]] = {
    SQLDialect.DUCKDB: "{}",
    SQLDialect.POSTGRES: "^({})$",
}
"""How each dialect in `_CAST_TEXT_CHECKS` holds a pattern to the whole of the text."""

_INT64_DIGITS: Final = 18
"""The most digits every one of whose values a 64-bit signed integer holds."""

_INT64_RANGE_CHECKS: Final[dict[str, str]] = {
    "float": "({0} >= -9223372036854775808 AND {0} < 9223372036854775808)",
    "exact": "({0} > -9223372036854775809 AND {0} < 9223372036854775808)",
}
"""Whether a number fits a 64-bit integer once its fraction is dropped, false for NaN.

A float holds no number between the bound and the bound less one, and
comparing it with the wider literal would round the literal to a float.
"""


_HELD_BY_FLOATS: Final[dict[type[pl.DataType], frozenset[type[pl.DataType]]]] = {
    pl.Float32: frozenset({pl.Int8, pl.Int16, pl.UInt8, pl.UInt16}),
    pl.Float64: frozenset({pl.Int8, pl.Int16, pl.Int32, pl.UInt8, pl.UInt16, pl.UInt32}),
}
"""The integer types whose every value a float type holds, so `=` compares the pair
exactly whichever side a database converts."""

_HELD_BY_BIGINT: Final[frozenset[type[pl.DataType]]] = frozenset(
    {pl.Int8, pl.Int16, pl.Int32, pl.Int64, pl.UInt8, pl.UInt16, pl.UInt32}
)
"""The integer types whose every value a 64-bit signed integer holds. A float is
compared with one of these as that integer, in `_integer_float_equality`."""

_BIGINT_BOUND: Final = float(2**63)
"""The first float past the 64-bit signed integers, and the negative of the least of them."""

RoundedSide = Literal["source", "target"]
"""The side of a numeric pair that a database rounds to compare it with the other side's float."""


class _Integers(NamedTuple):
    """Where a compared column holds integers a database would not read as a local run does.

    Attributes:
        rounded (RoundedSide | None): The side whose integer meets a float too
            narrow for it, which `=` would round to that float.
        source (bool): Whether the source holds integers as stored, whose `ABS`
            overflows at the type's least value.
    """

    rounded: RoundedSide | None = None
    source: bool = False


_NO_INTEGERS: Final = _Integers()
"""A compared column whose integers, if it holds any, need no care."""


def rounded_side(source: pl.DataType, target: pl.DataType) -> RoundedSide | None:
    """Name the side whose integer or decimal a database rounds to the other side's float.

    Every database converts an integer or a decimal to a float before it
    compares the two, and a float holds every integer only up to 2**53, so
    `9007199254740993` would equal `9007199254740992.0`. A local run compares
    the pair exactly.

    Args:
        source (pl.DataType): The source column's type after normalization.
        target (pl.DataType): The target column's type after normalization.

    Returns:
        RoundedSide | None: The side that holds the integer or the decimal, or
            None when neither side holds one against a float, or the float
            holds every value of the integer type.
    """
    sides: tuple[tuple[RoundedSide, pl.DataType, pl.DataType], ...] = (
        ("source", source, target),
        ("target", target, source),
    )
    for side, exact, floats in sides:
        if floats.is_float() and (exact.is_integer() or exact.is_decimal()):
            held = _HELD_BY_FLOATS.get(floats.base_type(), frozenset())
            return None if exact.base_type() in held else side
    return None


def compares_as_bigint(dtype: pl.DataType) -> bool:
    """Whether pushdown can compare a float with this type exactly: an integer BIGINT holds."""
    return dtype.base_type() in _HELD_BY_BIGINT


def _reads_offset(fmt: str) -> bool:
    """Return whether a `strptime` format reads a UTC offset with `%z`."""
    return "%z" in re.findall(r"%.", fmt)


_DATABASE_IDENTIFIER_QUOTES: Final[dict[str, tuple[str, str]]] = {
    "clickhouse": ("`", "`"),
    "mssql": ("[", "]"),
    "mysql": ("`", "`"),
    "oracle": ('"', '"'),
    "postgres": ('"', '"'),
    "postgresql": ('"', '"'),
    "redshift": ('"', '"'),
    "sqlite": ('"', '"'),
}
"""Opening and closing identifier quote for each database URI scheme a `table` may name."""


def _allowlisted(name: str) -> str:
    """Return one identifier segment the allowlist admits, the gate every name passes to SQL.

    Raises:
        ConnectorError: If the segment is not a plain unquoted identifier.
    """
    if SQL_IDENTIFIER_SEGMENT.fullmatch(name) is None:
        raise ConnectorError("SQL identifier is not a valid unquoted identifier.")
    return name


def _relation_segments(name: str) -> list[str]:
    """Split a possibly dotted relation name into allowlisted segments."""
    trimmed = name.strip()
    if not trimmed:
        raise ConnectorError("Table name must be a non-empty string.")
    parts = trimmed.split(".")
    if len(parts) > 3:
        raise ConnectorError("Table name must have at most three dotted segments.")
    for part in parts:
        _allowlisted(part)
    return parts


def compile_database_select(scheme: str, table: str) -> str:
    """Compile the statement that reads a database source's `table` whole.

    Args:
        scheme (str): Lowercase URI scheme, such as `postgresql`.
        table (str): One to three dotted identifier segments.

    Returns:
        str: `SELECT * FROM` the table, each segment quoted for the database.

    Raises:
        ConfigError: If Veridelta has no quoting for the scheme.
        ConnectorError: If the table name falls outside the identifier allowlist.
    """
    return f"SELECT * FROM {_quoted_database_relation(scheme, table)}"


def _quoted_database_relation(scheme: str, table: str) -> str:
    """Quote each segment of a database source's `table` for the scheme's database."""
    quotes = _DATABASE_IDENTIFIER_QUOTES.get(scheme)
    if quotes is None:
        known = ", ".join(sorted(_DATABASE_IDENTIFIER_QUOTES))
        raise ConfigError(
            f"'table' needs a URI scheme Veridelta knows how to quote; '{scheme}' is not "
            f"one ({known}). Write the statement in 'query' instead."
        )
    opening, closing = quotes
    return ".".join(f"{opening}{part}{closing}" for part in _relation_segments(table))


def compile_database_partition_counts(scheme: str, table: str, column: str) -> str:
    """Compile a count of a table's rows whose partition column is NULL, and of the others.

    ConnectorX writes the partition column into each range's statement without
    quotes, so this names it the same way, after the same allowlist. The
    database then resolves it as ConnectorX's ranges will, folding its case.

    Args:
        scheme (str): Lowercase URI scheme, such as `postgresql`.
        table (str): One to three dotted identifier segments.
        column (str): One identifier segment.

    Returns:
        str: The table's `null_rows` and `valued_rows` for `column`.

    Raises:
        ConfigError: If Veridelta has no quoting for the scheme.
        ConnectorError: If the table or column name falls outside the allowlist.
    """
    relation, name = _partition_operands(scheme, table, column)
    return (
        f"SELECT COUNT(*) - COUNT({name}) AS null_rows, COUNT({name}) AS valued_rows "
        f"FROM {relation}"
    )


def compile_database_partition_range(scheme: str, table: str, column: str) -> str:
    """Compile the lowest and highest value of a table's partition column.

    Args:
        scheme (str): Lowercase URI scheme, such as `postgresql`.
        table (str): One to three dotted identifier segments.
        column (str): One identifier segment, written unquoted as ConnectorX writes it.

    Returns:
        str: The column's `low` and `high` values.

    Raises:
        ConfigError: If Veridelta has no quoting for the scheme.
        ConnectorError: If the table or column name falls outside the allowlist.
    """
    relation, name = _partition_operands(scheme, table, column)
    return f"SELECT MIN({name}) AS low, MAX({name}) AS high FROM {relation}"


def _partition_operands(scheme: str, table: str, column: str) -> tuple[str, str]:
    """Quote a table for its database, and allowlist a partition column left unquoted."""
    relation = _quoted_database_relation(scheme, table)
    return relation, _allowlisted(column)


def compile_duckdb_select(table: str, *, probe: bool = False) -> str:
    """Compile the statement that reads a DuckDB source's `table`, or only its columns.

    Args:
        table (str): One to three dotted identifier segments.
        probe (bool): Whether to return no rows, for a schema check.

    Returns:
        str: `SELECT * FROM` the table, each segment quoted as the DuckDB dialect quotes it.

    Raises:
        ConnectorError: If the table name falls outside the identifier allowlist.
    """
    opening, closing = _IDENTIFIER_QUOTES[SQLDialect.DUCKDB]
    relation = ".".join(f"{opening}{part}{closing}" for part in _relation_segments(table))
    read = f"SELECT * FROM {relation}"
    return f"{read} WHERE 1 = 0" if probe else read


def compile_duckdb_sandbox(
    directories: Sequence[str], *, other_files: bool = True
) -> tuple[str, ...]:
    """Compile the statements that hold a DuckDB connection to some directories.

    Run right after the connection opens, they stop DuckDB from installing or
    loading an extension on its own, allow files only under `directories`,
    and lock the configuration, so no later statement, a `query` included,
    can undo them. The database the connection already opened stays readable.
    They also turn off DuckDB's persistent secrets, which DuckDB 1.5.0 to
    1.5.2 read and write in the home folder, outside `directories`, whatever
    the other statements say. A secret held in memory still works.

    Without `other_files`, they also disable DuckDB's file system on this
    machine, so the connection opens no other file, even under `directories`.
    DuckDB refuses the file system by its name before it resolves a path, and
    a statement that would spill to disk fails too. As access is cut, DuckDB
    resolves the open database's path through that file system, so the file
    system is disabled after it.

    Args:
        directories (Sequence[str]): The folders files may be read from. DuckDB
            matches each as a prefix, so each should end in a path separator.
        other_files (bool): Whether the connection may open files under
            `directories`. Defaults to True.

    Returns:
        tuple[str, ...]: The statements, in the order they must run.
    """
    allowed = ", ".join(_string_literal(SQLDialect.DUCKDB, folder) for folder in directories)
    no_files = () if other_files else ("SET disabled_filesystems = 'LocalFileSystem'",)
    return (
        "SET autoinstall_known_extensions = false",
        "SET autoload_known_extensions = false",
        f"SET allowed_directories = [{allowed}]",
        "SET enable_external_access = false",
        "SET allow_persistent_secrets = false",
        *no_files,
        "SET lock_configuration = true",
    )


def compile_motherduck_hold(*, saas_mode: bool = True) -> tuple[str, ...]:
    """Compile the statements that keep an open MotherDuck connection off this machine's files.

    MotherDuck's SaaS mode turns off DuckDB's external access, and with it
    reads and writes of files here, attaching a file, and installing or
    loading an extension. It then locks the configuration, so no later
    statement undoes it. It allows one folder, the one `secret_directory`
    names as it runs, so the caller points that at an empty folder before
    the connection opens. It runs once MotherDuck's extension has loaded and
    signed in, which both need what it turns off.

    Without `saas_mode`, DuckDB's own settings hold the connection in its
    place, as `compile_duckdb_sandbox` writes them for no folder and no
    other file. They disable DuckDB's file system on this machine, which
    SaaS mode leaves on. The two do not combine: SaaS mode fails once that
    file system is disabled, and its lock refuses the setting afterwards.

    The time zone is set first, since the lock refuses every later setting.
    It is set for the database and not for the connection: a second
    connection to a database that is still open finds the lock on, and must
    read in UTC too.

    MotherDuck's extension keeps a database open for 15 minutes after its
    last connection closes. A database kept open learns of a table another
    connection creates only a moment later, and reads it until then as a
    table that does not exist. So the extension is asked, before the lock
    and for the database, to release it as its last connection closes. The
    next connection then opens the database again, with the tables it has.

    Args:
        saas_mode (bool): Whether MotherDuck's SaaS mode holds the connection.
            Defaults to True.

    Returns:
        tuple[str, ...]: The statements, in the order they must run.
    """
    hold = (
        ("SET motherduck_saas_mode = true",)
        if saas_mode
        else compile_duckdb_sandbox((), other_files=False)
    )
    return (
        "SET GLOBAL TimeZone = 'UTC'",
        "SET GLOBAL motherduck_dbinstance_inactivity_ttl = '0s'",
        *hold,
    )


def compile_duckdb_files_check() -> str:
    """Compile a query that DuckDB refuses by name once its file system on this machine is disabled.

    DuckDB reports no value for `disabled_filesystems`, so the setting
    cannot be read back. The query lists the files that match an empty
    pattern, which names no file. With the file system disabled, DuckDB
    refuses it as it looks the file system up, before it resolves any path.

    Returns:
        str: The query.
    """
    return "SELECT count(*) FROM glob('')"


def compile_duckdb_access_check() -> str:
    """Compile the query that reads back what files a DuckDB connection may reach, and its time zone.

    Returns:
        str: A query of one row: whether external access is on, whether the
            configuration is locked, the folders files may be read from, and
            the time zone the connection reads in.
    """
    return (
        "SELECT current_setting('enable_external_access'), "
        "current_setting('lock_configuration'), current_setting('allowed_directories'), "
        "current_setting('TimeZone')"
    )


def _string_literal(dialect: SQLDialect, value: str) -> str:
    """Render a single-quoted SQL string literal for a dialect.

    Raises:
        ConfigError: If the dialect cannot hold the text in a literal.
    """
    refusal = _LITERAL_REFUSALS.get(dialect)
    if refusal is not None and refusal[0].search(value) is not None:
        raise ConfigError(
            f"A value cannot be written into {dialect.value} SQL: {refusal[1]}. Compare "
            "locally instead (pushdown: false)."
        )
    escaped = value
    for raw, replacement in _LITERAL_ESCAPES[dialect]:
        escaped = escaped.replace(raw, replacement)
    return f"{_LITERAL_PREFIXES[dialect]}'{escaped}'"


def compile_postgres_columns_query(table: str) -> str:
    """Compile a catalog query for a Postgres table's columns and numeric declarations.

    The quoted relation reaches `regclass` as a string literal, so Postgres
    resolves it as the table read does, search path included. The identifier
    allowlist admits no quote character, so the literal cannot be closed early.

    Args:
        table (str): One to three dotted identifier segments.

    Returns:
        str: A query returning `attname`, `atttypmod`, and `is_numeric` for
            each column, in table order.

    Raises:
        ConnectorError: If the table name falls outside the identifier allowlist.
    """
    relation = _quoted_database_relation("postgresql", table)
    return (
        "SELECT attname, atttypmod, atttypid = 'numeric'::regtype AS is_numeric "
        f"FROM pg_attribute WHERE attrelid = '{relation}'::regclass "
        "AND attnum > 0 AND NOT attisdropped ORDER BY attnum"
    )


def compile_postgres_text_select(
    table: str, columns: Sequence[str], as_text: Collection[str], *, probe: bool = False
) -> str:
    """Compile a Postgres table read that returns some columns as text.

    Column names come from Postgres' own catalog, not from configuration, so
    they are quoted by doubling any `"` rather than checked against the
    allowlist. Doubling is the whole escape grammar of a quoted Postgres name.

    Args:
        table (str): One to three dotted identifier segments.
        columns (Sequence[str]): Every column of the table, in table order.
        as_text (Collection[str]): Columns to cast to text.
        probe (bool): Whether to return no rows, for a schema check.

    Returns:
        str: The table read, with the chosen columns cast to text.

    Raises:
        ConnectorError: If the table name falls outside the identifier allowlist.
    """
    projections: list[str] = []
    for name in columns:
        quoted = '"' + name.replace('"', '""') + '"'
        projections.append(f"CAST({quoted} AS TEXT) AS {quoted}" if name in as_text else quoted)
    relation = _quoted_database_relation("postgresql", table)
    read = f"SELECT {', '.join(projections)} FROM {relation}"
    return f"{read} WHERE 1 = 0" if probe else read


def compile_mssql_utc_select(table: str, columns: Sequence[str], in_utc: Collection[str]) -> str:
    """Compile a SQL Server table read that returns some columns at offset zero.

    ConnectorX applies a `DATETIMEOFFSET` offset twice, so only a value at
    offset zero arrives at the instant it holds. `SWITCHOFFSET` moves a value
    to offset zero and keeps its instant. Column names come from the server's
    own result, not from configuration, so they are quoted by doubling any `]`
    rather than checked against the allowlist. Doubling is the whole escape
    grammar of a bracketed SQL Server name.

    Args:
        table (str): One to three dotted identifier segments.
        columns (Sequence[str]): Every column of the table, in table order.
        in_utc (Collection[str]): `DATETIMEOFFSET` columns to read at offset zero.

    Returns:
        str: The table read, with the chosen columns moved to offset zero.

    Raises:
        ConnectorError: If the table name falls outside the identifier allowlist.
    """
    projections: list[str] = []
    for name in columns:
        quoted = "[" + name.replace("]", "]]") + "]"
        projections.append(
            f"SWITCHOFFSET({quoted}, '+00:00') AS {quoted}" if name in in_utc else quoted
        )
    return f"SELECT {', '.join(projections)} FROM {_quoted_database_relation('mssql', table)}"


SERVER_CHECK_TEXT: Final = "O'Br\u00efen \\ \u4e2d \U0001f680"
"""Text a SQL Server or Redshift pushdown session writes as a literal and expects back
unchanged: a quote, a backslash, an accent, a letter outside Latin-1, and one outside the BMP."""

_TRIM_PROBE: Final = "\u3000\t a b \u00a0\n"
"""A value padded with whitespace Polars strips, for the server checks that trim it."""


def compile_tsql_server_checks() -> tuple[str, str]:
    """Compile the statements a SQL Server pushdown session checks the server with.

    The first returns four columns: `SERVER_CHECK_TEXT` as the server reads its
    literal; 1 if a NULL stays NULL once the exact text sentinel is appended,
    as it does while `CONCAT_NULL_YIELDS_NULL` is on; 1 if exact text tells
    case, accents, and a trailing space apart; and the engine edition. The
    second returns 1 if each trim form the dialect writes strips whitespace as
    Polars does. SQL Server before 2022 refuses it, since its `LTRIM` and
    `RTRIM` take one argument.

    Returns:
        tuple[str, str]: The settings statement and the trim statement.
    """
    dialect = SQLDialect.TSQL
    exact = cast("str", _EXACT_TEXT[dialect])
    entry = cast("str", _TEXT_ENTRIES[dialect])

    def text(value: str) -> str:
        return exact.format(entry.format(_string_literal(dialect, value)))

    distinct = " AND ".join(
        f"{text(left)} <> {text(right)}"
        for left, right in (("a", "A"), ("e", "\u00e9"), ("a ", "a"))
    )
    settings = (
        f"SELECT {_string_literal(dialect, SERVER_CHECK_TEXT)} AS [text], "
        f"CASE WHEN {exact.format('NULL')} IS NULL THEN 1 ELSE 0 END AS [nulls_stay_null], "
        f"CASE WHEN {distinct} THEN 1 ELSE 0 END AS [exact_text], "
        "CAST(SERVERPROPERTY('EngineEdition') AS INT) AS [edition]"
    )
    padded = entry.format(_string_literal(dialect, _TRIM_PROBE))
    characters = _string_literal(dialect, _WHITESPACE_CHARACTERS)
    trimmed = (
        (f"LTRIM({padded}, {characters})", _TRIM_PROBE.lstrip(_WHITESPACE_CHARACTERS)),
        (f"RTRIM({padded}, {characters})", _TRIM_PROBE.rstrip(_WHITESPACE_CHARACTERS)),
        (f"TRIM({characters} FROM {padded})", _TRIM_PROBE.strip(_WHITESPACE_CHARACTERS)),
    )
    agree = " AND ".join(f"{exact.format(trim)} = {text(value)}" for trim, value in trimmed)
    trims = f"SELECT CASE WHEN {agree} THEN 1 ELSE 0 END AS [trims]"
    return settings, trims


def compile_postgres_session_check() -> str:
    """Compile the statement a Postgres pushdown session reads its settings with.

    It returns three columns, each a session setting that changes what the
    compiled SQL means: `standard_conforming_strings` as `literals`, which
    says whether a backslash in a string literal is an escape,
    `extra_float_digits` as `float_digits`, which says how many digits a float
    is written with, and `DateStyle` as `date_style`, which says how a date
    is written and read. Nothing from a configuration enters it.

    Returns:
        str: The check statement.
    """
    return (
        "SELECT current_setting('standard_conforming_strings') AS literals, "
        "current_setting('extra_float_digits') AS float_digits, "
        "current_setting('DateStyle') AS date_style"
    )


def compile_redshift_server_check() -> str:
    """Compile the statement a Redshift pushdown session checks the server with.

    It returns five columns: `SERVER_CHECK_TEXT` as the server reads its
    literal, which fails if Redshift stops reading backslash escapes; 1 if a
    NULL stays NULL once the exact text sentinel is appended; 1 if exact text
    tells case and a trailing space apart, even in a database created to
    ignore case; 1 if NaN equals NaN, as in a local run; and 1 if each trim
    form the dialect writes strips whitespace as Polars does.

    Returns:
        str: The check statement.
    """
    dialect = SQLDialect.REDSHIFT
    exact = cast("str", _EXACT_TEXT[dialect])

    def text(value: str) -> str:
        return exact.format(_string_literal(dialect, value))

    distinct = " AND ".join(
        f"{text(left)} <> {text(right)}" for left, right in (("a", "A"), ("a ", "a"))
    )
    nan = "CAST('NaN' AS DOUBLE PRECISION)"
    padded = _string_literal(dialect, _TRIM_PROBE)
    characters = _string_literal(dialect, _WHITESPACE_CHARACTERS)
    trimmed = " AND ".join(
        f"{exact.format(f'TRIM({side} {characters} FROM {padded})')} = {text(value)}"
        for side, value in (
            ("LEADING", _TRIM_PROBE.lstrip(_WHITESPACE_CHARACTERS)),
            ("TRAILING", _TRIM_PROBE.rstrip(_WHITESPACE_CHARACTERS)),
            ("BOTH", _TRIM_PROBE.strip(_WHITESPACE_CHARACTERS)),
        )
    )
    return (
        f'SELECT {_string_literal(dialect, SERVER_CHECK_TEXT)} AS "text", '
        f'CASE WHEN {exact.format("NULL")} IS NULL THEN 1 ELSE 0 END AS "nulls_stay_null", '
        f'CASE WHEN {distinct} THEN 1 ELSE 0 END AS "exact_text", '
        f'CASE WHEN {nan} = {nan} THEN 1 ELSE 0 END AS "nan_equal", '
        f'CASE WHEN {trimmed} THEN 1 ELSE 0 END AS "trims"'
    )


def compile_database_probe(scheme: str, table: str) -> str:
    """Compile a statement that returns a database table's columns and no rows.

    Args:
        scheme (str): Lowercase URI scheme, such as `postgresql`.
        table (str): One to three dotted identifier segments.

    Returns:
        str: The table read, filtered by a condition no row satisfies.

    Raises:
        ConfigError: If Veridelta has no quoting for the scheme.
        ConnectorError: If the table name falls outside the identifier allowlist.
    """
    return f"{compile_database_select(scheme, table)} WHERE 1 = 0"


class SQLPushdownCompiler:
    """Compile `DiffRule` semantics into dialect-specific SQL strings.

    One instance targets one `SQLDialect`. The engine drives a warehouse run
    with these statements, in this order:

    1. `compile_schema_probe_query` per side, to learn column names and types.
    2. `compile_unparsed_query` per side that parses a column, to stop on a
       value its `datetime_format` does not fit.
    3. `compile_duplicate_key_query` per side, to assert normalized keys are
       unique before anything joins on them.
    4. `compile_count_query` per side, for the `threshold` denominator.
    5. `compile_query` for inner-join rows where a compared column differs.
    6. `compile_added_query` and `compile_missing_query` for the anti-joins.
    7. `compile_column_mismatch_query` for the per-column tally.

    A value map proposal runs steps 1 to 3, then `compile_value_map_query`.

    Every join reads keys through the same stages 1-7 as compared columns,
    driven by `key_rules`, so rows match on the keys the local engine sees.

    Rules reach the compiler already folded over the configuration's
    `default_*` settings, so every compared column arrives as one fully
    specified `DiffRule`.

    The compiler is also the security boundary for warehouse SQL. Identifiers
    are allowlisted segment by segment and then dialect-quoted, data literals
    are escaped through `_literal`, and every dialect keyword comes from a
    module-level table keyed by `SQLDialect`, so an unsupported combination
    raises rather than borrowing another dialect's spelling.

    Attributes:
        dialect (SQLDialect): Target dialect for quoting, casts, and functions.
    """

    def __init__(self, dialect: SQLDialect) -> None:
        """Initialize a compiler for a single warehouse dialect.

        Args:
            dialect (SQLDialect): Target SQL dialect.
        """
        self.dialect = dialect

    def compile_column_predicate(
        self,
        rule: DiffRule,
        source_column: str,
        target_column: str | None = None,
        *,
        source_dtype: pl.DataType | None = None,
        target_dtype: pl.DataType | None = None,
    ) -> str:
        """Compile a boolean match predicate for one source/target column pair.

        Follows the canonical transform order documented on `DiffRule`, which is
        the single source of truth shared with the local engine. So a pushdown
        run and a local run evaluate the same pipeline. A setting a dialect
        cannot reproduce raises `ConfigError` instead of compiling to something
        that differs:

        - `min_jaro_winkler_similarity`, on every dialect;
        - `max_levenshtein_distance`, on Postgres, DuckDB, and T-SQL;
        - `datetime_format` on Postgres and T-SQL, or with a directive the dialect lacks;
        - `regex_replace` on T-SQL, or a replacement that refers to a group by name;
        - `pad_zeros` or `cast_to: String` on a column of floats, on T-SQL;
        - text T-SQL cannot hold in a literal, a backslash before a line break.

        Args:
            rule (DiffRule): Semantic comparison overrides for the column.
            source_column (str): Column name on the source relation.
            target_column (str | None): Column name on the target relation. Defaults
                to `source_column` when omitted.
            source_dtype (pl.DataType | None): Probed source dtype, used to drop
                sentinels the column cannot hold. Each side is filtered
                separately because the two relations can disagree on a type.
                When None, sentinels are emitted unfiltered.
            target_dtype (pl.DataType | None): Probed target dtype.

        Returns:
            str: Boolean SQL expression that is true when the column values match.

        Raises:
            ConfigError: If the rule sets one of the settings listed above that
                this dialect refuses.
            ConnectorError: If identifiers are empty or not allowlisted.
        """
        tgt_name = target_column if target_column is not None else source_column
        src_expr = self._normalize_expr(
            self._qualify(_SOURCE_ALIAS, source_column),
            rule,
            source_dtype,
            is_source=True,
        )
        tgt_expr = self._normalize_expr(
            self._qualify(_TARGET_ALIAS, tgt_name),
            rule,
            target_dtype,
            is_source=False,
        )
        floats = self._output_is_float(rule, source_dtype) or self._output_is_float(
            rule, target_dtype
        )
        return self._compare(
            src_expr,
            tgt_expr,
            rule,
            floats=floats,
            integers=self._integers(rule, source_dtype, target_dtype),
        )

    def compile_query(
        self,
        source_table: str,
        target_table: str,
        primary_keys: list[str],
        rules: list[DiffRule],
        *,
        source_types: ColumnTypes | None = None,
        target_types: ColumnTypes | None = None,
        key_rules: Sequence[DiffRule] | None = None,
        wide_integers: frozenset[str] = frozenset(),
        type_drift: frozenset[str] = frozenset(),
    ) -> str:
        """Assemble a changed-row inner-join query from tables, keys, and rules.

        Stages 1 through 7 run once per column in a pair of CTEs, keys
        included. The join and the match predicates then read those projected
        values, so each stage appears once in the statement however many
        predicates read it.

        Args:
            source_table (str): Source relation (optionally dotted catalog path).
            target_table (str): Target relation (optionally dotted catalog path).
            primary_keys (list[str]): Join keys, spelled as the target stores them.
            rules (list[DiffRule]): Per-column semantic overrides.
            source_types (ColumnTypes | None): Probed source dtypes, used to drop
                null sentinels the column cannot hold. When None, sentinels are
                emitted unfiltered.
            target_types (ColumnTypes | None): Probed target dtypes.
            key_rules (Sequence[DiffRule] | None): One rule per key that needs
                normalizing, naming the stored source column and, for a renamed
                key, its `rename_to`. Keys without one are joined as stored.
            wide_integers (frozenset[str]): Compared columns, by target name,
                that hold integers on both sides after normalization. Their
                tolerance is measured in `_WIDE_INTEGER_TYPES`, so a difference
                wider than the stored type neither wraps nor overflows.
            type_drift (frozenset[str]): Compared columns, by target name, that
                `strict_types` fails because the two sides hold different
                types after normalization. No value of theirs ever matches, and
                two NULLs meet only under `treat_null_as_equal`.

        Returns:
            str: `SELECT ... FROM src INNER JOIN tgt ON ... WHERE NOT (...)` statement
            keeping the joined rows where at least one compared column differs.
            Each predicate is wrapped in `COALESCE(pred, FALSE)` so a one-sided
            NULL reads as a mismatch rather than as an unknown that `WHERE`
            drops, matching the local engine's `fill_null(False)`. When no
            column is compared the statement selects no rows, since without
            match expressions the local engine reports nothing as changed.

        Raises:
            ConfigError: If a rule sets `min_jaro_winkler_similarity`, or a
                `datetime_format` uses a directive this dialect cannot express.
            ConnectorError: If tables or keys are empty, a rule is pattern-only,
                `rename_to` is used with multiple `column_names`, or a key rule
                does not name exactly one primary key.
        """
        keys = self._key_columns(primary_keys, key_rules)
        compared = self._compared_columns(rules)
        text = self._text_columns([*keys, *compared], source_types, target_types)
        with_clause = self._normalized_with_clause(
            source_table,
            target_table,
            [*keys, *compared],
            source_types=source_types,
            target_types=target_types,
        )
        select_list = ", ".join(self._qualify(_SOURCE_ALIAS, pk) for pk in primary_keys)
        join = self._normalized_join("INNER", primary_keys, text)
        statement = f"{with_clause} SELECT {select_list} {join}"
        predicates = self._column_predicates(
            compared,
            wide_integers=wide_integers,
            type_drift=type_drift,
            text=text,
            floats=self._float_columns(compared, source_types, target_types),
            integers=self._integer_columns(compared, source_types, target_types),
        )
        if not predicates:
            # Nothing to compare means nothing can have changed. Without this
            # guard the bare join would report every shared key as drift.
            return f"{statement} WHERE 1 = 0"
        return f"{statement} WHERE {self._changed_condition(predicates)}"

    def compile_changed_sample_query(
        self,
        source_table: str,
        target_table: str,
        primary_keys: list[str],
        rules: list[DiffRule],
        *,
        limit: int,
        source_types: ColumnTypes | None = None,
        target_types: ColumnTypes | None = None,
        key_rules: Sequence[DiffRule] | None = None,
        wide_integers: frozenset[str] = frozenset(),
        type_drift: frozenset[str] = frozenset(),
    ) -> SampleQuery | None:
        """Assemble a query for the first changed rows, with both sides' values.

        This is `compile_query` with values: the same normalized CTEs, join,
        and WHERE clause, so every sampled row is one `compile_query` reports
        as changed, and each match flag is the predicate that decided it. Each
        output column takes a positional alias, so a long column name cannot
        pass an identifier limit and a key cannot clash with a suffixed column;
        `SampleQuery.renames` gives the local engine's names back. Rows come in
        key order, so the same tables give the same sample.

        Args:
            source_table (str): Source relation (optionally dotted catalog path).
            target_table (str): Target relation (optionally dotted catalog path).
            primary_keys (list[str]): Join keys, spelled as the target stores them.
            rules (list[DiffRule]): Per-column semantic overrides.
            limit (int): Most rows to return, at least 1.
            source_types (ColumnTypes | None): Probed source dtypes, as for
                `compile_query`.
            target_types (ColumnTypes | None): Probed target dtypes.
            key_rules (Sequence[DiffRule] | None): Key normalization, as for
                `compile_query`.
            wide_integers (frozenset[str]): Integer columns to measure in a wide
                type, as for `compile_query`.
            type_drift (frozenset[str]): Columns `strict_types` fails, as for
                `compile_query`.

        Returns:
            SampleQuery | None: The statement and its alias names, or None when
            no column is compared, since then no row can have changed.

        Raises:
            ConfigError: If a rule sets `min_jaro_winkler_similarity`, or a
                `datetime_format` uses a directive this dialect cannot express.
            ConnectorError: If `limit` is not a positive `int`, tables or keys
                are empty, a rule is pattern-only, `rename_to` is used with
                multiple `column_names`, or a key rule does not name exactly one
                primary key.
        """
        rendered_limit = self._integer(limit)
        if limit < 1:
            raise ConnectorError(f"A row sample needs a LIMIT of at least 1, got {limit}.")
        keys = self._key_columns(primary_keys, key_rules)
        compared = self._compared_columns(rules)
        if not compared:
            return None

        text = self._text_columns([*keys, *compared], source_types, target_types)
        with_clause = self._normalized_with_clause(
            source_table,
            target_table,
            [*keys, *compared],
            source_types=source_types,
            target_types=target_types,
        )
        predicates = self._column_predicates(
            compared,
            wide_integers=wide_integers,
            type_drift=type_drift,
            text=text,
            floats=self._float_columns(compared, source_types, target_types),
            integers=self._integer_columns(compared, source_types, target_types),
        )
        renames: dict[str, str] = {}
        projections: list[str] = []
        for index, key in enumerate(primary_keys):
            alias = f"{SAMPLE_KEY_PREFIX}{index}"
            projections.append(f"{self._qualify(_SOURCE_ALIAS, key)} AS {self._quote_ident(alias)}")
            renames[alias] = key
        for index, ((_source_column, target_column, _rule), predicate) in enumerate(
            zip(compared, predicates, strict=True)
        ):
            outputs = (
                (SAMPLE_SOURCE_PREFIX, self._qualify(_SOURCE_ALIAS, target_column), "source"),
                (SAMPLE_TARGET_PREFIX, self._qualify(_TARGET_ALIAS, target_column), "target"),
                (SAMPLE_MATCH_PREFIX, self._flag(predicate), "is_match"),
            )
            for prefix, expression, suffix in outputs:
                alias = f"{prefix}{index}"
                projections.append(f"{expression} AS {self._quote_ident(alias)}")
                renames[alias] = f"{target_column}_{suffix}"
        join = self._normalized_join("INNER", primary_keys, text)
        order = ", ".join(
            self._quote_ident(f"{SAMPLE_KEY_PREFIX}{index}") for index in range(len(primary_keys))
        )
        top, tail = (
            (f"TOP ({rendered_limit}) ", "")
            if _ROW_LIMITS[self.dialect] == "TOP"
            else ("", f" LIMIT {rendered_limit}")
        )
        statement = (
            f"{with_clause} SELECT {top}{', '.join(projections)} {join} "
            f"WHERE {self._changed_condition(predicates)} ORDER BY {order}{tail}"
        )
        return SampleQuery(statement, renames)

    def compile_changed_flags_query(
        self,
        source_table: str,
        target_table: str,
        primary_keys: list[str],
        rules: list[DiffRule],
        keys: Sequence[Mapping[str, object]],
        *,
        source_types: ColumnTypes | None = None,
        target_types: ColumnTypes | None = None,
        key_rules: Sequence[DiffRule] | None = None,
        wide_integers: frozenset[str] = frozenset(),
        type_drift: frozenset[str] = frozenset(),
    ) -> SampleQuery | None:
        """Assemble a query for the match flags of named changed rows, with no value.

        This is `compile_query` with one flag per compared column and a row
        filter: the same normalized CTEs, join, and changed-row condition, so a
        row comes back only when the changed-row count includes it, and each
        flag is the predicate that decided it. `run --baseline` reads the flags
        to tell a column the baseline accepts from one that still differs, and
        no value leaves the warehouse. Each key value renders as an operand of
        the key's stored type, through the literal and cast tables every other
        statement uses.

        Args:
            source_table (str): Source relation (optionally dotted catalog path).
            target_table (str): Target relation (optionally dotted catalog path).
            primary_keys (list[str]): Join keys, spelled as the target stores them.
            rules (list[DiffRule]): Per-column semantic overrides.
            keys (Sequence[Mapping[str, object]]): The rows to flag, each its
                key by key column, as a baseline lists them.
            source_types (ColumnTypes | None): Probed source dtypes, as for
                `compile_query`.
            target_types (ColumnTypes | None): Probed target dtypes, which also
                type a key written as text, such as a date in a baseline file.
            key_rules (Sequence[DiffRule] | None): Key normalization, as for
                `compile_query`.
            wide_integers (frozenset[str]): Integer columns to measure in a wide
                type, as for `compile_query`.
            type_drift (frozenset[str]): Columns `strict_types` fails, as for
                `compile_query`.

        Returns:
            SampleQuery | None: The statement and its alias names, or None when
            no column is compared or no key is given, since then no flag is
            needed.

        Raises:
            ConfigError: If a rule sets `min_jaro_winkler_similarity`, or a
                `datetime_format` uses a directive this dialect cannot express.
            ConnectorError: If a key value has a type SQL cannot be handed
                safely, such as a decimal or a nested value, a key written as
                text names a `Time` or `Duration` column, or, as for
                `compile_query`, tables or keys are empty.
        """
        key_columns = self._key_columns(primary_keys, key_rules)
        compared = self._compared_columns(rules)
        if not compared or not keys:
            return None

        text = self._text_columns([*key_columns, *compared], source_types, target_types)
        with_clause = self._normalized_with_clause(
            source_table,
            target_table,
            [*key_columns, *compared],
            source_types=source_types,
            target_types=target_types,
        )
        predicates = self._column_predicates(
            compared,
            wide_integers=wide_integers,
            type_drift=type_drift,
            text=text,
            floats=self._float_columns(compared, source_types, target_types),
            integers=self._integer_columns(compared, source_types, target_types),
        )
        renames: dict[str, str] = {}
        projections: list[str] = []
        for index, key in enumerate(primary_keys):
            alias = f"{SAMPLE_KEY_PREFIX}{index}"
            projections.append(f"{self._qualify(_SOURCE_ALIAS, key)} AS {self._quote_ident(alias)}")
            renames[alias] = key
        for index, ((_source_column, target_column, _rule), predicate) in enumerate(
            zip(compared, predicates, strict=True)
        ):
            alias = f"{FLAG_PREFIX}{index}"
            projections.append(f"{self._flag(predicate)} AS {self._quote_ident(alias)}")
            renames[alias] = f"{target_column}_is_match"
        rows = " OR ".join(self._key_row(primary_keys, key, target_types, text) for key in keys)
        join = self._normalized_join("INNER", primary_keys, text)
        statement = (
            f"{with_clause} SELECT {', '.join(projections)} {join} "
            f"WHERE {self._changed_condition(predicates)} AND ({rows})"
        )
        return SampleQuery(statement, renames)

    def _key_row(
        self,
        primary_keys: list[str],
        key: Mapping[str, object],
        types: ColumnTypes | None,
        text: frozenset[str],
    ) -> str:
        """Render one row's key as a parenthesized conjunction over the normalized source keys."""
        parts: list[str] = []
        for name in primary_keys:
            operand = self._qualify(_SOURCE_ALIAS, name)
            value = key.get(name)
            if value is None:
                parts.append(f"{operand} IS NULL")
                continue
            dtype = None if types is None else types.get(name)
            written = self._key_operand(name, value, dtype)
            if name in text:
                operand, written = self._exact(operand), self._exact(written)
            parts.append(f"{operand} = {written}")
        return f"({' AND '.join(parts)})"

    def _key_operand(self, name: str, value: object, dtype: pl.DataType | None) -> str:
        """Render a key value as a SQL operand of the key's stored type.

        A boolean, an `int`, and a finite `float` render as themselves, text
        through `_literal`, and a date or a timestamp as a `CAST` of its ISO
        text through `_CAST_KEYWORDS`, whether it arrives as a Python value or
        as the text a baseline file holds for a temporal column. Anything else
        is refused, since no table here renders it.
        """
        if isinstance(value, bool):
            return _BOOLEAN_LITERALS[self.dialect][value]
        if isinstance(value, int):
            return self._integer(value)
        if isinstance(value, float) and math.isfinite(value):
            return repr(value)
        if isinstance(value, datetime):
            return self._cast_literal(value.isoformat(sep=" "), "Datetime")
        if isinstance(value, date):
            return self._cast_literal(value.isoformat(), "Date")
        if isinstance(value, str):
            return self._text_key_operand(name, value, dtype)
        raise ConnectorError(
            f"The baseline key '{name}' holds a {type(value).__name__}, which pushdown cannot "
            "write into SQL. Key on a column of text, integers, dates, or timestamps, or "
            "compare files exported from the tables."
        )

    def _text_key_operand(self, name: str, text: str, dtype: pl.DataType | None) -> str:
        """Render a key written as text: cast for a date or timestamp column, quoted otherwise."""
        if dtype == pl.Date:
            return self._cast_literal(text, "Date")
        if isinstance(dtype, pl.Datetime):
            return self._cast_literal(text, "Datetime")
        if dtype is not None and dtype.is_temporal():
            raise ConnectorError(
                f"The baseline key '{name}' is stored as {dtype}, which pushdown cannot write "
                "into SQL. Key on a column of text, integers, dates, or timestamps, or compare "
                "files exported from the tables."
            )
        return self._literal(text)

    def _cast_literal(self, text: str, cast: CastTarget) -> str:
        """Render a string literal cast to one of the dialect's type keywords."""
        return f"CAST({self._literal(text)} AS {_CAST_KEYWORDS[self.dialect][cast]})"

    def compile_missing_query(
        self,
        source_table: str,
        target_table: str,
        primary_keys: list[str],
        *,
        source_types: ColumnTypes | None = None,
        target_types: ColumnTypes | None = None,
        key_rules: Sequence[DiffRule] | None = None,
    ) -> str:
        """Assemble a LEFT JOIN anti-join for rows present only in the source.

        Args:
            source_table (str): Source relation (optionally dotted catalog path).
            target_table (str): Target relation (optionally dotted catalog path).
            primary_keys (list[str]): Join keys, spelled as the target stores them.
            source_types (ColumnTypes | None): Probed source dtypes.
            target_types (ColumnTypes | None): Probed target dtypes.
            key_rules (Sequence[DiffRule] | None): Key normalization, as for
                `compile_query`.

        Returns:
            str: Source keys whose normalized value has no target counterpart.

        Raises:
            ConnectorError: If tables or keys are empty, or a key rule does not
                name exactly one primary key.
        """
        return self._compile_anti_join(
            source_table,
            target_table,
            primary_keys,
            join_kind="LEFT",
            source_types=source_types,
            target_types=target_types,
            key_rules=key_rules,
        )

    def compile_added_query(
        self,
        source_table: str,
        target_table: str,
        primary_keys: list[str],
        *,
        source_types: ColumnTypes | None = None,
        target_types: ColumnTypes | None = None,
        key_rules: Sequence[DiffRule] | None = None,
    ) -> str:
        """Assemble a RIGHT JOIN anti-join for rows present only in the target.

        Args:
            source_table (str): Source relation (optionally dotted catalog path).
            target_table (str): Target relation (optionally dotted catalog path).
            primary_keys (list[str]): Join keys, spelled as the target stores them.
            source_types (ColumnTypes | None): Probed source dtypes.
            target_types (ColumnTypes | None): Probed target dtypes.
            key_rules (Sequence[DiffRule] | None): Key normalization, as for
                `compile_query`.

        Returns:
            str: Target keys whose normalized value has no source counterpart.

        Raises:
            ConnectorError: If tables or keys are empty, or a key rule does not
                name exactly one primary key.
        """
        return self._compile_anti_join(
            source_table,
            target_table,
            primary_keys,
            join_kind="RIGHT",
            source_types=source_types,
            target_types=target_types,
            key_rules=key_rules,
        )

    def compile_column_mismatch_query(
        self,
        source_table: str,
        target_table: str,
        primary_keys: list[str],
        rules: list[DiffRule],
        *,
        source_types: ColumnTypes | None = None,
        target_types: ColumnTypes | None = None,
        key_rules: Sequence[DiffRule] | None = None,
        wide_integers: frozenset[str] = frozenset(),
        type_drift: frozenset[str] = frozenset(),
    ) -> str | None:
        """Assemble a per-column mismatch tally over the joined rows.

        Each column contributes one `SUM(CASE ...)` term, so a single round trip
        fills `DiffSummary.column_mismatches` the way the local engine does.
        `COALESCE(pred, FALSE)` is load-bearing: under three-valued logic a NULL
        predicate is neither true nor false, and without the coalesce those rows
        would silently count as matches instead of mismatches. The local engine
        resolves the same case with `val_match.fill_null(False)`.

        Args:
            source_table (str): Source relation (optionally dotted catalog path).
            target_table (str): Target relation (optionally dotted catalog path).
            primary_keys (list[str]): Join keys present on both relations.
            rules (list[DiffRule]): Per-column semantic overrides.
            source_types (ColumnTypes | None): Probed source dtypes, used to drop
                null sentinels the column cannot hold. When None, sentinels are
                emitted unfiltered.
            target_types (ColumnTypes | None): Probed target dtypes.
            key_rules (Sequence[DiffRule] | None): Key normalization, as for
                `compile_query`.
            wide_integers (frozenset[str]): Integer columns to measure in a wide
                type, as for `compile_query`.
            type_drift (frozenset[str]): Columns `strict_types` fails, as for
                `compile_query`.

        Returns:
            str | None: Single-row aggregate statement, or None when no rule
            yields a comparable column, mirroring the local engine's decision to
            skip the tally when there are no match expressions.

        Raises:
            ConfigError: If a rule sets `min_jaro_winkler_similarity`, or a
                `datetime_format` uses a directive this dialect cannot express.
            ConnectorError: If tables or keys are empty, a rule is pattern-only,
                `rename_to` is used with multiple `column_names`, or a key rule
                does not name exactly one primary key.
        """
        keys = self._key_columns(primary_keys, key_rules)
        compared = self._compared_columns(rules)
        if not compared:
            return None

        text = self._text_columns([*keys, *compared], source_types, target_types)
        with_clause = self._normalized_with_clause(
            source_table,
            target_table,
            [*keys, *compared],
            source_types=source_types,
            target_types=target_types,
        )
        predicates = self._column_predicates(
            compared,
            wide_integers=wide_integers,
            type_drift=type_drift,
            text=text,
            floats=self._float_columns(compared, source_types, target_types),
            integers=self._integer_columns(compared, source_types, target_types),
        )
        terms = [
            f"{self._mismatch_sum(predicate)} AS {self._quote_ident(target_column)}"
            for (_source_column, target_column, _rule), predicate in zip(
                compared, predicates, strict=True
            )
        ]
        join = self._normalized_join("INNER", primary_keys, text)
        return f"{with_clause} SELECT {', '.join(terms)} {join}"

    def compile_value_map_query(
        self,
        source_table: str,
        target_table: str,
        primary_keys: list[str],
        rules: list[DiffRule],
        *,
        min_support: int,
        sample_fraction: float = 1.0,
        source_types: ColumnTypes | None = None,
        target_types: ColumnTypes | None = None,
        key_rules: Sequence[DiffRule] | None = None,
    ) -> str | None:
        """Assemble one statement that counts how source and target values line up.

        Keys and candidate columns are normalized in the usual CTE pair and
        joined once. Each column then contributes one `UNION ALL` branch,
        labeled by its position in `rules` rather than by name, so no column
        name becomes a string literal. A branch leaves out NULL sources and
        values the column's existing map produced, as the local engine does.

        Only exact predicates run here: the target differs from the source, at
        least `min_support` rows agree, and the agreeing rows are more than
        half of the source value's rows. Every confidence floor is above one
        half, so this keeps a superset of what qualifies, and the engine
        applies the floor itself, in floating point exactly as locally.

        Args:
            source_table (str): Source relation (optionally dotted catalog path).
            target_table (str): Target relation (optionally dotted catalog path).
            primary_keys (list[str]): Join keys, spelled as the target stores them.
            rules (list[DiffRule]): One rule per candidate column, naming its
                stored source column and, when renamed, the target's name.
            min_support (int): Agreeing rows a pair needs.
            sample_fraction (float): Share of source keys to read, chosen by a
                hash of the normalized keys. 1 reads every row.
            source_types (ColumnTypes | None): Probed source dtypes.
            target_types (ColumnTypes | None): Probed target dtypes.
            key_rules (Sequence[DiffRule] | None): Key normalization, as for
                `compile_query`.

        Returns:
            str | None: A statement returning `VALUE_MAP_COLUMN_ALIAS`,
            `VALUE_MAP_SOURCE_ALIAS`, `VALUE_MAP_TARGET_ALIAS`,
            `VALUE_MAP_ROWS_ALIAS`, and `VALUE_MAP_AGREEING_ALIAS` per pair, or
            None when there is no candidate column.

        Raises:
            ConnectorError: If tables or keys are empty, a rule is pattern-only,
                a key rule does not name exactly one primary key, or
                `min_support` is not an integer.
        """
        keys = self._key_columns(primary_keys, key_rules)
        compared = self._compared_columns(rules)
        if not compared:
            return None
        with_clause = self._normalized_with_clause(
            source_table,
            target_table,
            [*keys, *compared],
            source_types=source_types,
            target_types=target_types,
        )
        joined = self._value_map_joined(
            [target for _source, target, _rule in compared],
            primary_keys,
            sample_fraction,
            self._text_columns(keys, source_types, target_types),
        )
        branches = " UNION ALL ".join(
            self._value_map_branch(label, rule)
            for label, (_source, _target, rule) in enumerate(compared)
        )
        return f"{with_clause}, {joined} {self._value_map_tally(branches, min_support)}"

    def _value_map_joined(
        self,
        columns: list[str],
        primary_keys: list[str],
        sample_fraction: float,
        text_keys: frozenset[str],
    ) -> str:
        """Build the CTE pairing each candidate's normalized values on the keys."""
        projections = ", ".join(
            f"{self._qualify(_SOURCE_ALIAS, column)} AS {self._quote_ident(f'{SAMPLE_SOURCE_PREFIX}{label}')}, "
            f"{self._qualify(_TARGET_ALIAS, column)} AS {self._quote_ident(f'{SAMPLE_TARGET_PREFIX}{label}')}"
            for label, column in enumerate(columns)
        )
        join = self._normalized_join("INNER", primary_keys, text_keys)
        sample = ""
        if sample_fraction < 1:
            keys = [self._qualify(_SOURCE_ALIAS, key) for key in primary_keys]
            cutoff = self._integer(round(sample_fraction * SAMPLE_BUCKETS))
            sample = f" WHERE {self._sample_bucket(keys)} < {cutoff}"
        return f"{self._quote_ident(_JOINED_CTE)} AS (SELECT {projections} {join}{sample})"

    def _sample_bucket(self, keys: list[str]) -> str:
        """Hash qualified keys into one of `SAMPLE_BUCKETS` buckets."""
        joined = ", ".join(keys)
        function = _SAMPLE_HASH_FUNCTIONS[self.dialect]
        buckets = self._integer(SAMPLE_BUCKETS)
        if self.dialect is SQLDialect.DATABRICKS:
            # pmod is always non-negative.
            return f"pmod({function}({joined}), {buckets})"
        if self.dialect is SQLDialect.DUCKDB:
            # DuckDB's hash is unsigned.
            return f"{function}({joined}) % {buckets}"
        if self.dialect is SQLDialect.TSQL:
            # BINARY_CHECKSUM keeps a small integer nearly as it is, so it would sample the
            # lowest keys. The first four bytes of a SHA-256 make a signed INT instead, and
            # `%` keeps the dividend's sign. CONCAT needs two arguments, so each key has a `|`.
            text = ", ".join(f"{key}, N'|'" for key in keys)
            hashed = f"CAST(SUBSTRING({function}('SHA2_256', CONCAT({text})), 1, 4) AS INT)"
            return f"(({hashed} % {buckets}) + {buckets}) % {buckets}"
        # These hashes are signed, and MOD keeps the dividend's sign. FARM_FINGERPRINT
        # takes one string, and hashtextextended one text and a seed.
        # FNV_HASH takes one value and a seed, so each key seeds the next.
        chained = f"{function}({keys[0]})"
        for key in keys[1:]:
            chained = f"{function}({key}, {chained})"
        hashed = {
            SQLDialect.SNOWFLAKE: f"{function}({joined})",
            SQLDialect.BIGQUERY: f"{function}(TO_JSON_STRING(STRUCT({joined})))",
            SQLDialect.POSTGRES: f"{function}(ROW({joined})::text, 0)",
            SQLDialect.REDSHIFT: chained,
        }[self.dialect]
        return f"MOD(MOD({hashed}, {buckets}) + {buckets}, {buckets})"

    def _value_map_branch(self, label: int, rule: DiffRule) -> str:
        """Select one candidate's pairs, labeled, without NULL or already mapped sources."""
        source = self._quote_ident(f"{SAMPLE_SOURCE_PREFIX}{label}")
        target = self._quote_ident(f"{SAMPLE_TARGET_PREFIX}{label}")
        conditions = [f"{source} IS NOT NULL"]
        if rule.value_map:
            # Only text columns are candidates, so the values compare as text.
            outputs = ", ".join(
                self._exact(self._literal(value))
                for value in dict.fromkeys(rule.value_map.values())
            )
            conditions.append(f"{self._exact(source)} NOT IN ({outputs})")
        return (
            f"SELECT {self._integer(label)} AS {self._quote_ident(VALUE_MAP_COLUMN_ALIAS)}, "
            f"{source} AS {self._quote_ident(VALUE_MAP_SOURCE_ALIAS)}, "
            f"{target} AS {self._quote_ident(VALUE_MAP_TARGET_ALIAS)} "
            f"FROM {self._quote_ident(_JOINED_CTE)} WHERE {' AND '.join(conditions)}"
        )

    def _value_map_tally(self, branches: str, min_support: int) -> str:
        """Count the labeled pairs and keep the ones that can qualify."""
        column = self._quote_ident(VALUE_MAP_COLUMN_ALIAS)
        source = self._quote_ident(VALUE_MAP_SOURCE_ALIAS)
        target = self._quote_ident(VALUE_MAP_TARGET_ALIAS)
        rows = self._quote_ident(VALUE_MAP_ROWS_ALIAS)
        agreeing = self._quote_ident(VALUE_MAP_AGREEING_ALIAS)
        count_type = self._cast_keyword("Int64")
        # Grouping on the exact text as well splits values the dialect's `=` would merge,
        # and keeps each value as stored for the result.
        exact = (
            f", {self._exact(source)}, {self._exact(target)}"
            if _EXACT_TEXT[self.dialect] is not None
            else ""
        )
        partition = self._exact(source) if _EXACT_TEXT[self.dialect] is not None else source
        grouped = (
            f"SELECT {column}, {source}, {target}, {self._count_rows()} AS {agreeing} "
            f"FROM ({branches}) AS {self._quote_ident('_veridelta_pairs')} "
            f"GROUP BY {column}, {source}, {target}{exact}"
        )
        # The per-value total wraps the pair count, a form every supported dialect accepts.
        counted = (
            f"SELECT {column}, {source}, {target}, {agreeing}, "
            f"SUM({agreeing}) OVER (PARTITION BY {column}, {partition}) AS {rows} "
            f"FROM ({grouped}) AS {self._quote_ident('_veridelta_groups')}"
        )
        # A NULL target forms its own group: it counts toward the total, then `<>` drops it.
        return (
            f"SELECT {column}, {source}, {target}, "
            f"CAST({rows} AS {count_type}) AS {rows}, "
            f"CAST({agreeing} AS {count_type}) AS {agreeing} "
            f"FROM ({counted}) AS {self._quote_ident('_veridelta_counts')} "
            f"WHERE {self._exact(target)} <> {self._exact(source)} "
            f"AND {agreeing} >= {self._integer(min_support)} "
            f"AND 2 * {agreeing} > {rows}"
        )

    def compile_count_query(self, table: str) -> str:
        """Assemble a total row count query for one relation.

        The count supplies the denominator for `DiffSummary.mismatch_ratio`, so
        warehouse runs honor `threshold` the same way local comparisons do.

        Args:
            table (str): Relation to count (optionally dotted catalog path).

        Returns:
            str: `SELECT COUNT(*) AS alias FROM relation` with the alias quoted
            for the active dialect.

        Raises:
            ConnectorError: If the relation name is empty or not allowlisted.
        """
        return (
            f"SELECT {self._count_rows()} AS {self._quote_ident(COUNT_ALIAS)} "
            f"FROM {self._quote_relation(table)}"
        )

    def compile_duplicate_key_query(
        self,
        table: str,
        primary_keys: list[str],
        *,
        is_source: bool,
        key_rules: Sequence[DiffRule] | None = None,
        types: ColumnTypes | None = None,
    ) -> str:
        """Assemble a count of the rows whose normalized key is not unique.

        The local engine asserts uniqueness after normalization and reports
        every row that shares its key with another. Summing the size of each
        key group larger than one is that same number, and `GROUP BY` puts NULL
        keys in one group, as Polars counts them as duplicates of each other.

        Args:
            table (str): Relation to check (optionally dotted catalog path).
            primary_keys (list[str]): Keys, spelled as the target stores them.
            is_source (bool): Whether the relation is the source, which reads a
                renamed key under its stored name and applies `value_map`.
            key_rules (Sequence[DiffRule] | None): Key normalization, as for
                `compile_query`.
            types (ColumnTypes | None): Probed dtypes for this relation.

        Returns:
            str: A single-row statement whose `COUNT_ALIAS` column is zero when
            every normalized key is unique.

        Raises:
            ConnectorError: If the table or keys are empty, or a key rule does
                not name exactly one primary key.
        """
        keys = self._key_columns(primary_keys, key_rules)
        alias = "src" if is_source else "tgt"
        normalized = self._normalized_select(table, alias, keys, types=types, is_source=is_source)
        key_list = ", ".join(
            self._exact(self._quote_ident(target))
            if self._output_is_text(rule, self._stored_type(types, source, target, is_source))
            else self._quote_ident(target)
            for source, target, rule in keys
        )
        rows = self._quote_ident(DUPLICATE_ROWS_ALIAS)
        count = self._count_rows()
        return (
            f"SELECT COALESCE(SUM({rows}), 0) AS {self._quote_ident(COUNT_ALIAS)} "
            f"FROM (SELECT {count} AS {rows} "
            f"FROM ({normalized}) AS {self._quote_ident(KEYS_ALIAS)} "
            f"GROUP BY {key_list} HAVING {count} > 1) AS {self._quote_ident(DUPLICATES_ALIAS)}"
        )

    def compile_unparsed_query(
        self,
        table: str,
        primary_keys: list[str],
        rules: list[DiffRule],
        *,
        is_source: bool,
        key_rules: Sequence[DiffRule] | None = None,
        types: ColumnTypes | None = None,
    ) -> UnparsedQuery | None:
        """Assemble a count, per column, of the values a `datetime_format` or a `cast_to` cannot read.

        Each dialect's parser returns NULL for text it cannot read, and two
        NULLs match, so a format with a typo would pass a whole column. A
        database's cast reads text that Polars refuses, such as `'1.5'` as
        the integer `2`. The local engine stops on such a value, and a run
        stops on a count above zero here, before any comparison. A value
        that is NULL once `null_values` and the text stages apply is not
        counted.

        Args:
            table (str): Relation to check (optionally dotted catalog path).
            primary_keys (list[str]): Keys, spelled as the target stores them.
            rules (list[DiffRule]): Per-column semantic overrides.
            is_source (bool): Whether the relation is the source, which reads a
                renamed column under its stored name and applies `value_map`.
            key_rules (Sequence[DiffRule] | None): Key normalization, as for
                `compile_query`.
            types (ColumnTypes | None): Probed dtypes for this relation.

        Returns:
            UnparsedQuery | None: A single-row statement with one count per
            column this side parses, then one per column whose cast it tests,
            or None when it does neither.

        Raises:
            ConfigError: If this dialect cannot parse a `datetime_format`.
            ConnectorError: If the table or a column is not allowlisted, or a
                key rule does not name exactly one primary key.
        """
        alias = _SOURCE_ALIAS if is_source else _TARGET_ALIAS
        unparsed: list[str] = []
        columns: list[tuple[str, str]] = []
        unconverted: list[str] = []
        casts: list[tuple[str, str]] = []
        for source_column, target_column, rule in (
            *self._key_columns(primary_keys, key_rules),
            *self._compared_columns(rules),
        ):
            raw_name = source_column if is_source else target_column
            dtype = None if types is None else types.get(raw_name)
            if rule is None:
                continue
            parses = bool(rule.datetime_format) and self._parses(rule, dtype)
            converts = None if parses else self._conversion_test(rule, dtype)
            if not parses and converts is None:
                continue
            text = self._before_parse(
                self._entry(self._qualify(alias, raw_name), dtype), rule, dtype, is_source=is_source
            )
            if converts is None:
                parsed = self._apply_datetime_format(text, rule, dtype)
                misfit = f"{parsed} IS NULL"
                past = _PARSED_PAST_THE_FORMAT.get(self.dialect)
                # Under a format that ends in a space, both parsers read whitespace there.
                if past is not None and not str(rule.datetime_format).endswith(" "):
                    misfit = f"({misfit} OR {past.format(text)})"
                unparsed.append(f"{text} IS NOT NULL AND {misfit}")
                columns.append((target_column, str(rule.datetime_format)))
            else:
                unconverted.append(f"{text} IS NOT NULL AND NOT {converts(text)}")
                casts.append((target_column, str(rule.cast_to)))
        if not unparsed and not unconverted:
            return None
        counts = [
            f"COALESCE(SUM(CASE WHEN {found} THEN 1 ELSE 0 END), 0) AS "
            f"{self._quote_ident(f'{UNPARSED_PREFIX}{index}')}"
            for index, found in enumerate((*unparsed, *unconverted))
        ]
        statement = (
            f"SELECT {', '.join(counts)} "
            f"FROM {self._quote_relation(table)} AS {self._quote_ident(alias)}"
        )
        return UnparsedQuery(statement, tuple(columns), tuple(casts))

    def _conversion_test(
        self, rule: DiffRule, dtype: pl.DataType | None
    ) -> Callable[[str], str] | None:
        """Return what writes the test that a value converts to `cast_to`, or None for no test.

        Text is tested against what Polars reads as the target. A float, a
        decimal wider than 18 digits, or an unsigned 64-bit integer cast to
        `Int64` is tested against the range, which Polars refuses a value
        beyond, NaN included. Every other value converts. Only a dialect in `_CAST_TEXT_CHECKS`
        writes either test.
        """
        checks = _CAST_TEXT_CHECKS.get(self.dialect)
        source = self._cast_source(rule, dtype)
        if checks is None or source is None or rule.cast_to is None:
            return None
        if isinstance(source, pl.String):
            check = checks.get(rule.cast_to)
            if check is None:
                return None
            pattern = self._literal(
                _CAST_TEXT_ANCHORS[self.dialect].format(_CAST_TEXT_PATTERNS[rule.cast_to])
            )
            return lambda expr: check.format(expr, pattern)
        if rule.cast_to != "Int64":
            return None
        if source.is_float():
            return _INT64_RANGE_CHECKS["float"].format
        # A decimal with at most 18 digits before its point fits whatever it holds.
        wide = isinstance(source, pl.Decimal) and source.precision - source.scale > _INT64_DIGITS
        if wide or isinstance(source, pl.UInt64):
            return _INT64_RANGE_CHECKS["exact"].format
        return None

    def _cast_source(self, rule: DiffRule, dtype: pl.DataType | None) -> pl.DataType | None:
        """Return the type `cast_to` reads on one side, or None when the probe did not say.

        `pad_zeros` leaves text behind, and `datetime_format` a timestamp.
        """
        if rule.datetime_format and self._parses(rule, dtype):
            return pl.Datetime()
        if rule.pad_zeros is not None:
            return pl.String()
        return dtype

    def compile_schema_probe_query(self, table: str) -> str:
        """Assemble a zero-row projection used to read a relation's columns.

        Args:
            table (str): Relation to probe (optionally dotted catalog path).

        Returns:
            str: `SELECT * FROM relation WHERE 1 = 0`, which returns column
            metadata without scanning rows.

        Raises:
            ConnectorError: If the relation name is empty or not allowlisted.
        """
        return f"SELECT * FROM {self._quote_relation(table)} WHERE 1 = 0"

    def _compile_anti_join(
        self,
        source_table: str,
        target_table: str,
        primary_keys: list[str],
        *,
        join_kind: str,
        source_types: ColumnTypes | None,
        target_types: ColumnTypes | None,
        key_rules: Sequence[DiffRule] | None,
    ) -> str:
        """Assemble a LEFT or RIGHT JOIN anti-join selecting keys from one side."""
        keys = self._key_columns(primary_keys, key_rules)
        text = self._text_columns(keys, source_types, target_types)
        with_clause = self._normalized_with_clause(
            source_table,
            target_table,
            keys,
            source_types=source_types,
            target_types=target_types,
        )
        select_alias, null_alias = (
            (_SOURCE_ALIAS, _TARGET_ALIAS)
            if join_kind == "LEFT"
            else (_TARGET_ALIAS, _SOURCE_ALIAS)
        )
        select_list = ", ".join(self._qualify(select_alias, pk) for pk in primary_keys)
        join = self._normalized_join(join_kind, primary_keys, text)
        where_clause = " AND ".join(
            f"{self._qualify(null_alias, pk)} IS NULL" for pk in primary_keys
        )
        return f"{with_clause} SELECT {select_list} {join} WHERE {where_clause}"

    def _normalized_join(
        self, join_kind: str, primary_keys: list[str], text: frozenset[str]
    ) -> str:
        """Join the two normalized CTEs on their keys, comparing text keys exactly."""
        on_clause = " AND ".join(
            self._equality(
                self._qualify(_SOURCE_ALIAS, pk), self._qualify(_TARGET_ALIAS, pk), pk in text
            )
            for pk in primary_keys
        )
        return (
            f"FROM {self._quote_ident(_SOURCE_CTE)} AS {self._quote_ident(_SOURCE_ALIAS)} "
            f"{join_kind} JOIN {self._quote_ident(_TARGET_CTE)} "
            f"AS {self._quote_ident(_TARGET_ALIAS)} ON {on_clause}"
        )

    def _normalize_expr(
        self,
        expr: str,
        rule: DiffRule,
        dtype: pl.DataType | None,
        *,
        is_source: bool,
    ) -> str:
        """Apply stages 1 through 7 to one side of a comparison."""
        expr = self._before_parse(expr, rule, dtype, is_source=is_source)
        expr = self._apply_datetime_format(expr, rule, dtype)
        # Stage 6b, `timezone`, emits no SQL; see `reject_unzoned_timezone` in `_resolution.py`.
        return self._apply_cast(expr, rule, dtype)

    def _before_parse(
        self,
        expr: str,
        rule: DiffRule,
        dtype: pl.DataType | None,
        *,
        is_source: bool,
    ) -> str:
        """Apply stages 1 through 5 to one side: the value `datetime_format` reads."""
        # With no probed dtype, every sentinel is emitted as configured.
        sentinels = (
            list(rule.null_values or [])
            if dtype is None
            else usable_sentinels(rule.null_values, dtype)
        )
        expr = self._apply_null_values(expr, sentinels, dtype)
        if self._is_text_side(dtype):
            expr = self._apply_regex_replace(expr, rule)
            expr = self._apply_whitespace(expr, rule)
            expr = self._apply_case(expr, rule)
            if is_source:
                expr = self._apply_value_map(expr, rule)
        return self._apply_pad_zeros(expr, rule, dtype)

    def _key_columns(
        self, primary_keys: list[str], key_rules: Sequence[DiffRule] | None
    ) -> list[_Projection]:
        """Pair each primary key with its stored source name and normalizing rule."""
        if not primary_keys:
            raise ConnectorError("At least one primary key is required for pushdown joins.")
        by_key: dict[str, DiffRule] = {}
        for rule in key_rules or ():
            if len(rule.column_names) != 1:
                raise ConnectorError("A key rule must name exactly one stored column.")
            key = rule.rename_to or rule.column_names[0]
            if key not in primary_keys:
                raise ConnectorError(f"Key rule target '{key}' is not a primary key.")
            by_key[key] = rule
        return [
            (by_key[key].column_names[0] if key in by_key else key, key, by_key.get(key))
            for key in primary_keys
        ]

    def _column_predicates(
        self,
        compared: list[tuple[str, str, DiffRule]],
        *,
        wide_integers: frozenset[str],
        type_drift: frozenset[str],
        text: frozenset[str],
        floats: frozenset[str] = frozenset(),
        integers: Mapping[str, _Integers] | None = None,
    ) -> list[str]:
        """Build each compared column's match predicate over the normalized CTEs."""
        held = integers or {}
        return [
            self._compare(
                self._qualify(_SOURCE_ALIAS, target_column),
                self._qualify(_TARGET_ALIAS, target_column),
                rule,
                wide=target_column in wide_integers,
                drift=target_column in type_drift,
                exact=target_column in text,
                floats=target_column in floats,
                integers=held.get(target_column, _NO_INTEGERS),
            )
            for _source_column, target_column, rule in compared
        ]

    def _changed_condition(self, predicates: list[str]) -> str:
        """Join match predicates into the condition a changed row meets."""
        joined = " AND ".join(self._truth(predicate) for predicate in predicates)
        return f"NOT ({joined})"

    def _truth(self, predicate: str) -> str:
        """Write a predicate whose unknown reads as false, as the local engine's `fill_null(False)`."""
        if _BOOLEAN_VALUES[self.dialect]:
            return f"COALESCE({predicate}, FALSE)"
        return f"(CASE WHEN {predicate} THEN 1 ELSE 0 END = 1)"

    def _flag(self, predicate: str) -> str:
        """Project a predicate as a boolean column, an unknown as false."""
        if _BOOLEAN_VALUES[self.dialect]:
            return f"COALESCE({predicate}, FALSE)"
        boolean = self._cast_keyword("Boolean")
        return f"CASE WHEN {predicate} THEN CAST(1 AS {boolean}) ELSE CAST(0 AS {boolean}) END"

    def _never(self) -> str:
        """Write a predicate that no row meets."""
        return "FALSE" if _BOOLEAN_VALUES[self.dialect] else "(1 = 0)"

    def _count_rows(self) -> str:
        """Count a group's rows in a type that holds any table's row count."""
        return "COUNT_BIG(*)" if _WIDE_COUNTS[self.dialect] else "COUNT(*)"

    def _mismatch_sum(self, predicate: str) -> str:
        """Sum the rows a predicate does not match, an unknown counted as a mismatch."""
        mismatch = f"CASE WHEN {self._truth(predicate)} THEN 0 ELSE 1 END"
        if _WIDE_COUNTS[self.dialect]:
            return f"SUM(CAST({mismatch} AS {self._cast_keyword('Int64')}))"
        return f"SUM({mismatch})"

    def _exact(self, operand: str) -> str:
        """Wrap a text operand so the dialect compares it character for character."""
        form = _EXACT_TEXT[self.dialect]
        return operand if form is None else form.format(operand)

    def _equality(self, source: str, target: str, exact: bool) -> str:
        """Write `=` between two operands, exactly when they are text."""
        if exact:
            return f"{self._exact(source)} = {self._exact(target)}"
        return f"{source} = {target}"

    def _text_columns(
        self,
        columns: Sequence[_Projection],
        source_types: ColumnTypes | None,
        target_types: ColumnTypes | None,
    ) -> frozenset[str]:
        """Name the projected columns that hold text on both sides after normalization."""
        return frozenset(
            target
            for source, target, rule in columns
            if self._output_is_text(rule, self._stored_type(source_types, source, target, True))
            and self._output_is_text(rule, self._stored_type(target_types, source, target, False))
        )

    def _float_columns(
        self,
        compared: Sequence[tuple[str, str, DiffRule]],
        source_types: ColumnTypes | None,
        target_types: ColumnTypes | None,
    ) -> frozenset[str]:
        """Name the compared columns that hold floats on either side after normalization."""
        return frozenset(
            target
            for source, target, rule in compared
            if self._output_is_float(rule, self._stored_type(source_types, source, target, True))
            or self._output_is_float(rule, self._stored_type(target_types, source, target, False))
        )

    def _integer_columns(
        self,
        compared: Sequence[tuple[str, str, DiffRule]],
        source_types: ColumnTypes | None,
        target_types: ColumnTypes | None,
    ) -> dict[str, _Integers]:
        """Say where each compared column holds integers, by target name."""
        return {
            target: self._integers(
                rule,
                self._stored_type(source_types, source, target, True),
                self._stored_type(target_types, source, target, False),
            )
            for source, target, rule in compared
        }

    @staticmethod
    def _integers(
        rule: DiffRule, source: pl.DataType | None, target: pl.DataType | None
    ) -> _Integers:
        """Say where one compared column holds integers as stored.

        A `cast_to` gives both sides one type and `pad_zeros` makes both text,
        so only stored types make such a column. The planner refuses a decimal
        or a wider integer against a float, which no `BIGINT` holds.
        """
        if rule.cast_to is not None or rule.pad_zeros is not None or source is None:
            return _NO_INTEGERS
        rounded = None
        if target is not None:
            rounded = rounded_side(source, target)
            if rounded is not None and not compares_as_bigint(
                source if rounded == "source" else target
            ):
                rounded = None
        return _Integers(rounded=rounded, source=source.is_integer())

    @staticmethod
    def _output_is_float(rule: DiffRule, dtype: pl.DataType | None) -> bool:
        """Predict whether one side holds floats after normalization, as the local engine does."""
        if rule.cast_to is not None:
            return rule.cast_to == "Float64"
        return dtype is not None and dtype.is_float()

    @staticmethod
    def _stored_type(
        types: ColumnTypes | None, source: str, target: str, is_source: bool
    ) -> pl.DataType | None:
        """Return one side's stored type for a projected column, if probed."""
        if types is None:
            return None
        return types.get(source if is_source else target)

    @staticmethod
    def _output_is_text(rule: DiffRule | None, dtype: pl.DataType | None) -> bool:
        """Predict whether one side holds text after normalization, as the local engine does.

        `_resolution.normalized_dtype` makes the same prediction for the local
        engine, and a test holds the two together. An unprobed side is not
        called text, so it compares as the dialect's `=` does.
        """
        if dtype is None:
            return False
        if rule is None:
            return isinstance(dtype, pl.String)
        if rule.cast_to is not None:
            return rule.cast_to == "String"
        if rule.pad_zeros is not None:
            return not rule.datetime_format
        return isinstance(dtype, pl.String) and not rule.datetime_format

    def _compared_columns(self, rules: list[DiffRule]) -> list[tuple[str, str, DiffRule]]:
        """Resolve the columns that a join query compares."""
        collected: dict[str, tuple[str, str, DiffRule]] = {}
        for rule in rules:
            if rule.pattern is not None and not rule.column_names:
                raise ConnectorError(
                    "Pattern-only DiffRule cannot be compiled without a resolved column name."
                )
            if rule.ignore or not rule.column_names:
                continue
            if rule.rename_to is not None and len(rule.column_names) != 1:
                raise ConnectorError(
                    "rename_to is only valid when column_names has exactly one entry."
                )
            for column in rule.column_names:
                target_column = rule.rename_to if rule.rename_to is not None else column
                # The first rule to name a target column wins, as in the local engine.
                collected.setdefault(target_column, (column, target_column, rule))
        return list(collected.values())

    def _normalized_with_clause(
        self,
        source_table: str,
        target_table: str,
        columns: Sequence[_Projection],
        *,
        source_types: ColumnTypes | None,
        target_types: ColumnTypes | None,
    ) -> str:
        """Build the CTE pair that applies stages 1-7 once per column."""
        # Projecting each normalized value once keeps later SQL linear in the number of columns.
        src_select = self._normalized_select(
            source_table, _SOURCE_ALIAS, columns, types=source_types, is_source=True
        )
        tgt_select = self._normalized_select(
            target_table, _TARGET_ALIAS, columns, types=target_types, is_source=False
        )
        return (
            f"WITH {self._quote_ident(_SOURCE_CTE)} AS ({src_select}), "
            f"{self._quote_ident(_TARGET_CTE)} AS ({tgt_select})"
        )

    def _normalized_select(
        self,
        table: str,
        alias: str,
        columns: Sequence[_Projection],
        *,
        types: ColumnTypes | None,
        is_source: bool,
    ) -> str:
        """Project one normalized expression per key and compared column."""
        projections: list[str] = []
        for source_column, target_column, rule in columns:
            raw_name = source_column if is_source else target_column
            dtype = None if types is None else types.get(raw_name)
            expr = self._entry(self._qualify(alias, raw_name), dtype)
            if rule is not None:
                expr = self._normalize_expr(expr, rule, dtype, is_source=is_source)
            projections.append(f"{expr} AS {self._quote_ident(target_column)}")
        return (
            f"SELECT {', '.join(projections)} "
            f"FROM {self._quote_relation(table)} AS {self._quote_ident(alias)}"
        )

    def _entry(self, column: str, dtype: pl.DataType | None) -> str:
        """Read a stored column the way the dialect must before any stage applies."""
        if isinstance(dtype, pl.String):
            form = _TEXT_ENTRIES[self.dialect]
        elif isinstance(dtype, pl.Datetime) and dtype.time_zone is not None:
            form = _AWARE_TIMESTAMP_ENTRIES[self.dialect]
        else:
            form = None
        return column if form is None else form.format(column)

    def _quote_ident(self, name: str) -> str:
        """Quote a single SQL identifier for the active dialect."""
        # The allowlist admits no quote character, so the name needs no escaping.
        opening, closing = _IDENTIFIER_QUOTES[self.dialect]
        return f"{opening}{_allowlisted(name)}{closing}"

    def _quote_relation(self, name: str) -> str:
        """Quote a possibly dotted table, schema, or catalog path."""
        return ".".join(self._quote_ident(part) for part in _relation_segments(name))

    def _qualify(self, alias: str, column: str) -> str:
        """Return `alias.column` with both parts quoted."""
        return f"{self._quote_ident(alias)}.{self._quote_ident(column)}"

    def _literal(self, value: str) -> str:
        """Render a single-quoted SQL string literal for the active dialect."""
        return _string_literal(self.dialect, value)

    def _integer(self, value: object) -> str:
        """Render an integer SQL operand, refusing anything that is not an `int`."""
        # Other numbers render through `repr`, so `True` or a NumPy scalar would reach SQL.
        if isinstance(value, bool) or not isinstance(value, int):
            raise ConnectorError(f"SQL integer operands must be int, got {value!r}.")
        return str(value)

    def _apply_null_values(
        self, expr: str, sentinels: Sequence[SentinelValue], dtype: pl.DataType | None
    ) -> str:
        """Coerce sentinel values to NULL with a single `CASE` expression."""
        if not sentinels:
            return expr
        rendered = ", ".join(self._sentinel_literal(value) for value in sentinels)
        # Sentinels are stage 1, so `expr` is a bare column and repeating it costs nothing.
        # Text sentinels survive type filtering only on a text column, so they compare exactly.
        test = self._exact(expr) if any(isinstance(value, str) for value in sentinels) else expr
        widened = _WIDENED_FLOAT_SENTINELS.get(self.dialect)
        if widened is not None and isinstance(dtype, pl.Float32):
            test = widened.format(expr)
        return f"CASE WHEN {test} IN ({rendered}) THEN NULL ELSE {expr} END"

    def _sentinel_literal(self, value: SentinelValue) -> str:
        """Render one sentinel as a SQL literal of its own type."""
        # bool first, since isinstance(True, int) is True in Python.
        if isinstance(value, bool):
            return _BOOLEAN_LITERALS[self.dialect][value]
        # A quoted number such as `'-999'` brings back the cast error that type filtering prevents.
        if isinstance(value, (int, float)):
            return repr(value)
        return self._exact(self._literal(value))

    def _apply_regex_replace(self, expr: str, rule: DiffRule) -> str:
        """Apply `REGEXP_REPLACE` for each pattern/replacement pair, to every match."""
        if not rule.regex_replace:
            return expr
        flags = _REGEX_REPLACE_FLAGS.get(self.dialect)
        if flags is None:
            raise ConfigError(
                f"regex_replace cannot be pushed down to {self.dialect.value}: "
                f"{_REGEX_REPLACE_REFUSALS[self.dialect]}. Compare locally instead "
                "(pushdown: false)."
            )
        wrapped = expr
        for pattern, replacement in rule.regex_replace.items():
            self._refuse_shorthand(pattern)
            self._refuse_sets_in_classes(pattern)
            written = self._regex_replacement(pattern, replacement)
            if self.dialect is SQLDialect.POSTGRES:
                pattern = _dot_within_a_line(pattern)
            wrapped = (
                f"REGEXP_REPLACE({wrapped}, {self._literal(pattern)}, "
                f"{self._literal(written)}{flags})"
            )
        return wrapped

    @staticmethod
    def _refuse_shorthand(pattern: str) -> None:
        """Refuse a pattern that holds a class each engine reads over other characters.

        Raises:
            ConfigError: If the pattern holds a shorthand class or a word
                boundary. The error names the explicit class to write.
        """
        letter = _shorthand_class(pattern)
        if letter is None:
            return
        explicit = _SHORTHAND_CLASSES[letter]
        remedy = (
            "Match the characters beside the word instead, such as a space or the start of "
            "the text,"
            if explicit is None
            else f"Write the characters out, as in {explicit},"
        )
        raise ConfigError(
            f"regex_replace pattern '{pattern}' holds \\{letter}, which SQL pushdown cannot "
            "read as a local run does: a local run reads it over every script, so that a "
            "letter such as 'ü' is a word character, and each database reads it by its own "
            f"rules. {remedy} which both read alike, or compare locally instead "
            "(pushdown: false)."
        )

    def _refuse_sets_in_classes(self, pattern: str) -> None:
        """Refuse a pattern whose bracket class holds a set the dialect reads as characters.

        Raises:
            ConfigError: If a class holds a class inside it or a set operator,
                or names a class and no run has shown the dialect to read the
                name over ASCII. The error names what to write instead.
        """
        where = f"regex_replace pattern '{pattern}' holds"
        for found in _sets_in_classes(pattern):
            named = _NAMED_CLASS.fullmatch(found)
            if named is None:
                what = "a class inside a class" if found == "[" else f"'{found}' inside a class"
                raise ConfigError(
                    f"{where} {what}, which SQL pushdown cannot read as a local run does: a "
                    "local run reads a class inside a class as a set of its own, and '&&', "
                    "'--', and '~~' as operations on two sets, where a database reads the "
                    "characters themselves. Write one class that lists its characters, with a "
                    "backslash before a '[', '&', '-', or '~' that stands for itself, which "
                    "both read alike, or compare locally instead (pushdown: false)."
                )
            if self.dialect in _NAMED_CLASS_READERS:
                continue
            explicit = f"[{named.group(1)}{_NAMED_CLASSES[named.group(2)]}]"
            raise ConfigError(
                f"{where} {found}, which SQL pushdown cannot read as a local run does in "
                f"{self.dialect.value}: a local run reads a named class over ASCII, so that a "
                "letter such as 'ü' is no letter, and a database can read it by its locale, "
                f"as Postgres does. Write the characters out, as in {explicit}, which both "
                "read alike, or compare locally instead (pushdown: false)."
            )

    def _regex_replacement(self, pattern: str, replacement: str) -> str:
        """Rewrite a Polars replacement in the dialect's replacement syntax.

        Raises:
            ConfigError: If the dialect takes only plain text and the
                replacement refers to a group or holds a `$` or a backslash.
        """
        tokens = _replacement_tokens(pattern, replacement)
        refusal = _PLAIN_REPLACEMENTS.get(self.dialect)
        if refusal is not None and any(
            isinstance(token, int) or "$" in token or "\\" in token for token in tokens
        ):
            raise ConfigError(
                f"regex_replace cannot be pushed down to {self.dialect.value} with the "
                f"replacement '{replacement}': {refusal}. Use a replacement of plain text, or "
                "compare locally instead (pushdown: false)."
            )
        written: list[str] = []
        follows_group = False
        for token in tokens:
            if isinstance(token, int):
                written.append(self._group_reference(token))
                follows_group = True
                continue
            # Polars reads a backslash as plain text; each dialect reads it as an escape.
            if self.dialect is SQLDialect.DATABRICKS:
                # Databricks follows Java: `$` starts a group, and a digit right after a group
                # extends its number.
                token = token.replace("\\", "\\\\").replace("$", "\\$")
                if follows_group and token[:1].isdigit():
                    token = f"\\{token}"
            else:
                token = token.replace("\\", "\\\\")
            written.append(token)
            follows_group = False
        return "".join(written)

    def _group_reference(self, group: int) -> str:
        """Write a reference to a numbered group in the dialect's replacement syntax."""
        if self.dialect is SQLDialect.DATABRICKS:
            return f"${group}"
        # Postgres reads `\0` as plain text and spells the whole match `\&`.
        if group == 0 and self.dialect is SQLDialect.POSTGRES:
            return "\\&"
        return f"\\{group}"

    def _apply_whitespace(self, expr: str, rule: DiffRule) -> str:
        """Trim the characters Polars strips, from the side `whitespace_mode` names."""
        mode = rule.whitespace_mode
        if mode not in _TRIM_FUNCTIONS:
            return expr
        # A bare `TRIM` strips only spaces on Snowflake, Databricks, and DuckDB.
        characters = self._literal(_WHITESPACE_CHARACTERS)
        form = _TRIM_FORMS[self.dialect]
        if form == "standard":
            return f"TRIM({_TRIM_SIDES[mode]} {characters} FROM {expr})"
        if form == "characters_first" and mode == "both":
            return f"TRIM({characters} FROM {expr})"
        return f"{_TRIM_FUNCTIONS[mode]}({expr}, {characters})"

    def _apply_case(self, expr: str, rule: DiffRule) -> str:
        """Lowercase an expression when `case_insensitive` is enabled."""
        if rule.case_insensitive:
            return f"LOWER({expr})"
        return expr

    def _apply_value_map(self, expr: str, rule: DiffRule) -> str:
        """Map source values with nested `IFF` on Snowflake, `CASE` elsewhere."""
        if not rule.value_map:
            return expr
        if self.dialect is SQLDialect.SNOWFLAKE:
            wrapped = expr
            for key, value in reversed(list(rule.value_map.items())):
                wrapped = f"IFF({expr} = {self._literal(key)}, {self._literal(value)}, {wrapped})"
            return wrapped

        branches = " ".join(
            f"WHEN {self._equality(expr, self._literal(key), True)} THEN {self._literal(value)}"
            for key, value in rule.value_map.items()
        )
        return f"CASE {branches} ELSE {expr} END"

    def _is_text_side(self, dtype: pl.DataType | None) -> bool:
        """Return whether stages 2 through 4 apply to one side of a comparison."""
        # Polars' `.str` rejects `Categorical` and `Enum`, so pushdown skips them too, for parity.
        return dtype is None or isinstance(dtype, pl.String)

    def _apply_pad_zeros(self, expr: str, rule: DiffRule, dtype: pl.DataType | None) -> str:
        """Left-pad with zeros the way Python's `str.zfill` does."""
        if rule.pad_zeros is None:
            return expr
        self._refuse_float_text("pad_zeros", dtype)
        text = f"CAST({expr} AS {self._cast_keyword('String')})"
        width = rule.pad_zeros
        # Width zero still casts, as the local engine does, because later stages branch on text.
        if width == 0:
            return text
        if self.dialect is SQLDialect.TSQL:
            return self._tsql_pad_zeros(text, width)
        # `LPAD` alone pads before a sign, so `-12` becomes `0-12`, not `-012`, and it truncates
        # longer input, which Polars leaves untouched.
        sign = f"SUBSTR({text}, 1, 1)"
        return (
            f"CASE WHEN LENGTH({text}) >= {width} THEN {text} "
            f"WHEN {sign} IN ('-', '+') "
            f"THEN {sign} || LPAD(SUBSTR({text}, 2), {width - 1}, '0') "
            f"ELSE LPAD({text}, {width}, '0') END"
        )

    def _tsql_pad_zeros(self, text: str, width: int) -> str:
        """Left-pad with zeros in T-SQL, which has no `LPAD` and whose `LEN` drops trailing spaces."""
        # An NVARCHAR holds two bytes a character, and DATALENGTH counts trailing spaces.
        length = f"DATALENGTH({text}) / 2"
        sign = f"SUBSTRING({text}, 1, 1)"
        zeros = self._literal("0")
        return (
            f"CASE WHEN {length} >= {width} THEN {text} "
            f"WHEN {sign} IN ({self._literal('-')}, {self._literal('+')}) "
            f"THEN {sign} + RIGHT(REPLICATE({zeros}, {width - 1}) + "
            f"SUBSTRING({text}, 2, {length}), {width - 1}) "
            f"ELSE RIGHT(REPLICATE({zeros}, {width}) + {text}, {width}) END"
        )

    def _refuse_float_text(self, setting: str, dtype: pl.DataType | None) -> None:
        """Refuse to write a float as text where the dialect writes it otherwise than Polars."""
        reason = _FLOAT_TEXT_REFUSALS.get(self.dialect)
        if reason is not None and dtype is not None and dtype.is_float():
            raise ConfigError(
                f"{setting} cannot be pushed down to {self.dialect.value} on a column of "
                f"floats: {reason}. Compare locally instead (pushdown: false)."
            )

    def _parses(self, rule: DiffRule, dtype: pl.DataType | None) -> bool:
        """Return whether `datetime_format` has text to parse on one side."""
        return rule.pad_zeros is not None or self._is_text_side(dtype)

    def _apply_datetime_format(self, expr: str, rule: DiffRule, dtype: pl.DataType | None) -> str:
        """Parse text timestamps with the dialect's non-throwing parser."""
        if not rule.datetime_format or not self._parses(rule, dtype):
            return expr
        parse_function = _PARSE_FUNCTIONS.get(self.dialect)
        if parse_function is None:
            raise ConfigError(
                f"datetime_format cannot be pushed down to {self.dialect.value}: "
                f"{_DATETIME_FORMAT_REFUSALS[self.dialect]}. Compare locally instead "
                "(pushdown: false)."
            )
        pattern = self._translate_datetime_format(rule.datetime_format)
        if self.dialect is SQLDialect.BIGQUERY:
            # BigQuery takes the format first, and only a TIMESTAMP holds an offset.
            parse = (
                _BIGQUERY_OFFSET_PARSE if _reads_offset(rule.datetime_format) else parse_function
            )
            return f"{parse}({self._literal(pattern)}, {expr})"
        return f"{parse_function}({expr}, {self._literal(pattern)})"

    def _translate_datetime_format(self, fmt: str) -> str:
        """Rewrite a Python `strptime` format in the dialect's format language."""
        directives = _STRPTIME_DIRECTIVES[self.dialect]
        quote = _FORMAT_LITERAL_QUOTES[self.dialect]
        out: list[str] = []
        literal: list[str] = []

        # Quoting each literal run keeps a separator from reading as a format element.
        def flush() -> None:
            if literal:
                out.append(f"{quote}{''.join(literal)}{quote}")
                literal.clear()

        # A substitution pass would mistake literal letters for directives and keep unknown ones.
        index = 0
        while index < len(fmt):
            char = fmt[index]
            if char != "%":
                if char not in _FORMAT_LITERALS:
                    allowed = "".join(sorted(_FORMAT_LITERALS))
                    raise ConfigError(
                        f"datetime_format '{fmt}' contains the literal character "
                        f"'{char}', which SQL pushdown cannot quote. Allowed "
                        f"separators: {allowed!r}."
                    )
                literal.append(char)
                index += 1
                continue

            if index + 1 >= len(fmt):
                raise ConfigError(f"datetime_format '{fmt}' ends with a dangling '%'.")
            code = fmt[index + 1]
            mapped = directives.get(code)
            # An unknown directive parses to NULL, which reads as a clean match, not an error.
            if mapped is None:
                supported = ", ".join(f"%{key}" for key in directives)
                raise ConfigError(
                    f"datetime_format '{fmt}' uses '%{code}', which SQL pushdown "
                    f"cannot translate for {self.dialect.value}. Supported "
                    f"directives: {supported}."
                )
            flush()
            out.append(mapped)
            index += 2

        flush()
        return "".join(out)

    def _apply_cast(self, expr: str, rule: DiffRule, dtype: pl.DataType | None) -> str:
        """Cast to the configured target type using the dialect's keyword."""
        if rule.cast_to is None:
            return expr
        precast = self._cast_source(rule, dtype)
        if rule.cast_to == "String":
            self._refuse_float_text("cast_to: String", precast)
        if (
            isinstance(precast, pl.String)
            and rule.cast_to in _CAST_TEXT_PATTERNS
            and self.dialect not in _CAST_TEXT_CHECKS
        ):
            raise ConfigError(
                f"cast_to cannot be pushed down to {self.dialect.value} on a column of text: "
                f"no run has shown that its cast to {rule.cast_to} refuses the text a local "
                "run refuses, such as ' 7 ' with its spaces. Cast the column to String "
                "instead, or compare locally (pushdown: false)."
            )
        if (
            self.dialect is SQLDialect.POSTGRES
            and isinstance(precast, pl.Boolean)
            and rule.cast_to in {"Int64", "Float64"}
        ):
            # Postgres casts a boolean to INTEGER and to no other number.
            expr = f"CAST({expr} AS INTEGER)"
        if (
            self.dialect is SQLDialect.POSTGRES
            and isinstance(precast, pl.Datetime)
            and precast.time_zone is not None
            and rule.cast_to in {"Date", "Datetime"}
        ):
            # Postgres reads the day and the hour of a `timestamptz` in the session's time
            # zone, which a role or a database sets. A local run reads them in UTC.
            expr = f"({expr} AT TIME ZONE 'UTC')"
        if (
            rule.cast_to == "Boolean"
            and self.dialect in _ZERO_TEST_BOOLEANS
            and precast is not None
            and precast.is_numeric()
        ):
            # Polars reads every nonzero number as true, NaN included, as `<> 0` does.
            return f"({expr} <> 0)"
        if (
            rule.cast_to == "Int64"
            and precast is not None
            and (precast.is_float() or precast.is_decimal())
        ):
            # The local engine truncates a float or a decimal toward zero on the
            # way to an integer. Snowflake and DuckDB round instead, so 10.7 would
            # compare as 11 under pushdown and 10 locally. Truncate explicitly
            # rather than inherit whichever behavior the warehouse happens to have.
            ceiling = _CEIL_FUNCTIONS[self.dialect]
            expr = f"CASE WHEN {expr} < 0 THEN {ceiling}({expr}) ELSE FLOOR({expr}) END"
        return f"CAST({expr} AS {self._cast_keyword(rule.cast_to)})"

    def _cast_keyword(self, target: CastTarget) -> str:
        """Look up the dialect keyword for a cast target."""
        keyword = _CAST_KEYWORDS[self.dialect].get(target)
        if keyword is None:
            raise ConnectorError(f"SQL pushdown has no {self.dialect.value} type for '{target}'.")
        return keyword

    def _numeric_predicate(
        self,
        src_expr: str,
        tgt_expr: str,
        rule: DiffRule,
        *,
        wide: bool = False,
        floats: bool = False,
        integer_source: bool = False,
    ) -> str:
        """Build the engine-equivalent absolute/relative tolerance predicate."""
        abs_tol = repr(rule.absolute_tolerance or 0.0)
        rel_tol = repr(rule.relative_tolerance or 0.0)
        if wide:
            wide_type = _WIDE_INTEGER_TYPES[self.dialect]
            src = f"CAST({src_expr} AS {wide_type})"
            tgt = f"CAST({tgt_expr} AS {wide_type})"
            return (
                f"({self._value_equality(src, tgt)} OR "
                f"ABS({tgt} - {src}) <= {abs_tol} + ({rel_tol} * ABS({src})))"
            )
        # An integer's own `ABS` overflows at its least value, such as -128 in a TINYINT.
        # The local engine measures such a source as a float too, in `tolerance_match`.
        magnitude = (
            f"ABS(CAST({src_expr} AS {self._cast_keyword('Float64')}))"
            if integer_source
            else f"ABS({src_expr})"
        )
        limit = f"{abs_tol} + ({rel_tol} * {magnitude})"
        if floats:
            limit = f"{limit} + ({ROUNDING_SLACK!r} * ({limit} + {magnitude}))"
        allowance = f"ABS({tgt_expr} - {src_expr}) <= {limit}"
        # The allowance needs a finite source, since `0 * ABS(inf)` is NaN. Every supported engine
        # sorts NaN above all numbers, so `ABS(diff) <= NaN` would accept any target.
        infinity = _INFINITY_LITERALS[self.dialect]
        if infinity is None:
            return f"({self._value_equality(src_expr, tgt_expr)} OR {allowance})"
        return (
            f"({self._value_equality(src_expr, tgt_expr)} OR ({magnitude} < {infinity} AND "
            f"{allowance}))"
        )

    def _edit_distance_predicate(self, src_expr: str, tgt_expr: str, limit: int) -> str:
        """Build the predicate matching text within a Levenshtein distance."""
        distance = _EDIT_DISTANCE_FUNCTIONS.get(self.dialect)
        if distance is None:
            raise ConfigError(
                f"max_levenshtein_distance cannot be pushed down to {self.dialect.value}: "
                f"{_EDIT_DISTANCE_REFUSALS[self.dialect]}. Compare locally instead "
                "(pushdown: false)."
            )
        return f"({src_expr} = {tgt_expr} OR {distance}({src_expr}, {tgt_expr}) <= {limit!r})"

    def _loosened_predicate(
        self,
        src_expr: str,
        tgt_expr: str,
        rule: DiffRule,
        *,
        wide: bool = False,
        floats: bool = False,
        integer_source: bool = False,
    ) -> str | None:
        """Build the stage 8 predicate for a rule that loosens equality."""
        if rule.min_jaro_winkler_similarity is not None:
            raise ConfigError(
                "min_jaro_winkler_similarity has no SQL translation: Snowflake's "
                "JAROWINKLER_SIMILARITY ignores case and returns a whole number from 0 "
                "to 100, and Databricks has no Jaro-Winkler function. Use "
                "max_levenshtein_distance, or compare the tables locally."
            )
        if rule.absolute_tolerance or rule.relative_tolerance:
            return self._numeric_predicate(
                src_expr, tgt_expr, rule, wide=wide, floats=floats, integer_source=integer_source
            )
        if rule.max_levenshtein_distance is not None:
            return self._edit_distance_predicate(src_expr, tgt_expr, rule.max_levenshtein_distance)
        return None

    def _compare(
        self,
        src_expr: str,
        tgt_expr: str,
        rule: DiffRule,
        *,
        wide: bool = False,
        drift: bool = False,
        exact: bool = False,
        floats: bool = False,
        integers: _Integers = _NO_INTEGERS,
    ) -> str:
        """Build the final match predicate, including null-safe equality."""
        if drift:
            if rule.treat_null_as_equal:
                return f"({src_expr} IS NULL AND {tgt_expr} IS NULL)"
            return self._never()
        loosened = self._loosened_predicate(
            src_expr, tgt_expr, rule, wide=wide, floats=floats, integer_source=integers.source
        )
        if loosened is None and integers.rounded is not None:
            # A declared tolerance governs the pair instead, as in a local run.
            loosened = (
                self._integer_float_equality(src_expr, tgt_expr)
                if integers.rounded == "source"
                else self._integer_float_equality(tgt_expr, src_expr)
            )
        if loosened is not None:
            if rule.treat_null_as_equal:
                return f"({src_expr} IS NULL AND {tgt_expr} IS NULL) OR ({loosened})"
            return loosened

        if rule.treat_null_as_equal:
            return self._null_safe_equality(src_expr, tgt_expr, exact)

        return self._value_equality(src_expr, tgt_expr, exact)

    def _integer_float_equality(self, integer: str, floats: str) -> str:
        """Build equality between an integer and a float that holds for the same number only.

        `=` converts the integer to a float, which rounds past 2**53. Here the
        float becomes a `BIGINT` instead, once it is known to lie in that
        type's range, so the cast cannot overflow, and it must come back from
        the cast unchanged, so a fraction, a NaN, or an infinity matches no
        integer. A local run reaches the same verdict in `_matching.exact_match`.
        """
        bigint = self._cast_keyword("Int64")
        in_range = f"{floats} >= {-_BIGINT_BOUND!r} AND {floats} < {_BIGINT_BOUND!r}"
        whole = f"CAST(CASE WHEN {in_range} THEN {floats} END AS {bigint})"
        return (
            f"(CAST({whole} AS {self._cast_keyword('Float64')}) = {floats} AND {whole} = {integer})"
        )

    def _null_safe_equality(self, src_expr: str, tgt_expr: str, exact: bool) -> str:
        """Build equality that holds for two NULLs, in the dialect's form."""
        form = _NULL_SAFE_EQUALITY[self.dialect]
        if form == "spelled_out":
            both_null = f"({src_expr} IS NULL AND {tgt_expr} IS NULL)"
            return f"({self._equality(src_expr, tgt_expr, exact)} OR {both_null})"
        if exact:
            src_expr, tgt_expr = self._exact(src_expr), self._exact(tgt_expr)
        if form == "equal_null":
            return f"EQUAL_NULL({src_expr}, {tgt_expr})"
        if form == "spaceship":
            return f"{src_expr} <=> {tgt_expr}"
        return f"{src_expr} IS NOT DISTINCT FROM {tgt_expr}"

    def _value_equality(self, src_expr: str, tgt_expr: str, exact: bool = False) -> str:
        """Build equality that, like Polars, treats two NaNs as equal."""
        # BigQuery's `=` calls two NaNs different, per IEEE 754. A NULL still compares as unknown.
        if self.dialect is SQLDialect.BIGQUERY:
            return (
                f"({src_expr} = {tgt_expr} OR "
                f"({src_expr} IS NOT DISTINCT FROM {tgt_expr} AND {src_expr} IS NOT NULL))"
            )
        return self._equality(src_expr, tgt_expr, exact)
