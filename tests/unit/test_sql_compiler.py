# Copyright 2026 The Veridelta Contributors
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for dialect-specific SQL pushdown compilation."""

import inspect
import warnings
from datetime import date, datetime
from decimal import Decimal

import polars as pl
import pytest

from veridelta.connectors import SQLDialect, SQLPushdownCompiler
from veridelta.connectors.sql import (
    _CAST_KEYWORDS,
    _DATABASE_IDENTIFIER_QUOTES,
    _EDIT_DISTANCE_FUNCTIONS,
    _EDIT_DISTANCE_REFUSALS,
    _LITERAL_ESCAPES,
    _NAMED_CLASSES,
    _PLAIN_REPLACEMENTS,
    _REGEX_REPLACE_FLAGS,
    _REGEX_REPLACE_REFUSALS,
    _SAMPLE_HASH_FUNCTIONS,
    _WHITESPACE_CHARACTERS,
    _WIDE_INTEGER_TYPES,
    COUNT_ALIAS,
    SAMPLE_BUCKETS,
    VALUE_MAP_AGREEING_ALIAS,
    VALUE_MAP_COLUMN_ALIAS,
    VALUE_MAP_ROWS_ALIAS,
    VALUE_MAP_SOURCE_ALIAS,
    VALUE_MAP_TARGET_ALIAS,
    SampleQuery,
    _dot_within_a_line,
    compile_database_partition_counts,
    compile_database_partition_range,
    compile_database_probe,
    compile_database_select,
    compile_duckdb_access_check,
    compile_duckdb_files_check,
    compile_duckdb_sandbox,
    compile_duckdb_select,
    compile_motherduck_hold,
    compile_mssql_utc_select,
    compile_postgres_columns_query,
    compile_postgres_text_select,
)
from veridelta.exceptions import ConfigError, ConnectorError
from veridelta.models import CastTarget, DiffRule

pytestmark = [pytest.mark.unit, pytest.mark.fast]

_BACKSLASH_ESCAPE_DIALECTS = frozenset(
    {SQLDialect.SNOWFLAKE, SQLDialect.DATABRICKS, SQLDialect.BIGQUERY, SQLDialect.REDSHIFT}
)
"""Dialects whose single-quoted strings read backslash escape sequences."""

_QUOTE_ENDS_LITERAL_DIALECTS = frozenset({SQLDialect.DATABRICKS, SQLDialect.BIGQUERY})
"""Dialects where `''` is not an escaped quote but the end of the literal."""

_BIGQUERY_ESCAPES = {"n": "\n", "r": "\r"}
"""BigQuery escape sequences that decode to something other than the escaped character."""

_PREFIXED_LITERAL_DIALECTS = frozenset({SQLDialect.TSQL})
"""Dialects whose literals take an `N` before the opening quote to hold any Unicode text."""


def _read_escape(sql: str, dialect: SQLDialect) -> tuple[str, int]:
    """Decode the escape sequence after a backslash the way `dialect` does.

    Spark's `unescapeSQLString` reads a `u` and four hex digits as one UTF-16
    code unit, and BigQuery reads `n` and `r` as line breaks. Any other escaped
    character stands for itself.

    Args:
        sql (str): SQL text right after the backslash.
        dialect (SQLDialect): Dialect whose lexing rules apply.

    Returns:
        tuple[str, int]: The decoded character and how many characters it took.
    """
    if dialect is SQLDialect.DATABRICKS and sql.startswith("u"):
        return chr(int(sql[1:5], 16)), 5
    if dialect is SQLDialect.BIGQUERY:
        return _BIGQUERY_ESCAPES.get(sql[0], sql[0]), 1
    return sql[0], 1


def _read_literal(sql: str, dialect: SQLDialect) -> tuple[str, str]:
    r"""Lex one single-quoted literal off the front of `sql` the way `dialect` does.

    A reference model of the vendor rules the compiler has to satisfy, kept
    independent of the code under test. Snowflake and Databricks treat a
    backslash inside quotes as an escape character, and so does BigQuery, which
    also decodes `\n` and `\r` and refuses a raw line break inside quotes.
    Snowflake and DuckDB read a doubled quote as one quote; Databricks reads it
    as the end of one literal and the start of the next, which it then
    concatenates, so the quote is lost; BigQuery reads it as the end. T-SQL
    reads a literal after an `N` as Unicode, and drops a backslash and the line
    break after it as a line continuation. Databricks decodes `\uXXXX` as one
    character, and Spark replaces a `${` in the raw statement with a variable
    before it reads any literal, so a raw `${` fails the check.

    Args:
        sql (str): SQL text starting with an opening quote.
        dialect (SQLDialect): Dialect whose lexing rules apply.

    Returns:
        tuple[str, str]: The decoded value and the SQL after its closing quote.
    """
    if dialect in _PREFIXED_LITERAL_DIALECTS:
        assert sql.startswith("N'"), f"{dialect.value} needs N before a literal: {sql!r}"
        sql = sql[1:]
    assert sql.startswith("'")
    if dialect is SQLDialect.DATABRICKS:
        assert "${" not in sql, f"Spark substitutes a variable for `${{`: {sql!r}"
    decoded: list[str] = []
    index = 1
    while index < len(sql):
        char = sql[index]
        if char == "\\" and dialect is SQLDialect.TSQL and sql[index + 1 : index + 2] in "\r\n":
            raise AssertionError(f"T-SQL drops a backslash before a line break: {sql!r}")
        if char == "\\" and dialect in _BACKSLASH_ESCAPE_DIALECTS:
            escaped, length = _read_escape(sql[index + 1 :], dialect)
            decoded.append(escaped)
            index += 1 + length
        elif char in "\r\n" and dialect is SQLDialect.BIGQUERY:
            raise AssertionError(f"BigQuery refuses a line break inside a literal: {sql!r}")
        elif char == "'":
            if dialect not in _QUOTE_ENDS_LITERAL_DIALECTS and sql[index + 1 : index + 2] == "'":
                decoded.append("'")
                index += 2
            else:
                return "".join(decoded), sql[index + 1 :]
        else:
            decoded.append(char)
            index += 1
    raise AssertionError(f"Literal never closed: {sql}")


def _snowflake() -> SQLPushdownCompiler:
    """Return a Snowflake-targeted compiler."""
    return SQLPushdownCompiler(SQLDialect.SNOWFLAKE)


def _databricks() -> SQLPushdownCompiler:
    """Return a Databricks-targeted compiler."""
    return SQLPushdownCompiler(SQLDialect.DATABRICKS)


def _duckdb() -> SQLPushdownCompiler:
    """Return a DuckDB-targeted compiler."""
    return SQLPushdownCompiler(SQLDialect.DUCKDB)


def _postgres() -> SQLPushdownCompiler:
    """Return a Postgres-targeted compiler."""
    return SQLPushdownCompiler(SQLDialect.POSTGRES)


class TestSQLDialect:
    """Validate the warehouse dialect enum."""

    def test_it_exposes_the_supported_dialect_values(self) -> None:
        """Ensure the enum is a closed set of compilable dialects."""
        assert SQLDialect.SNOWFLAKE.value == "snowflake"
        assert SQLDialect.DATABRICKS.value == "databricks"
        assert SQLDialect.DUCKDB.value == "duckdb"
        assert SQLDialect.BIGQUERY.value == "bigquery"
        assert SQLDialect.POSTGRES.value == "postgres"
        assert SQLDialect.TSQL.value == "tsql"
        assert SQLDialect.REDSHIFT.value == "redshift"
        assert {member.value for member in SQLDialect} == {
            "snowflake",
            "databricks",
            "duckdb",
            "bigquery",
            "postgres",
            "tsql",
            "redshift",
        }


class TestIdentifierQuoting:
    """Validate identifier quoting and literal escaping."""

    def test_it_quotes_snowflake_identifiers_with_double_quotes(self) -> None:
        """Ensure Snowflake column refs use double quotes."""
        sql = _snowflake().compile_column_predicate(DiffRule(column_names=["amount"]), "amount")
        assert '"src"."amount"' in sql
        assert '"tgt"."amount"' in sql

    def test_it_quotes_databricks_identifiers_with_backticks(self) -> None:
        """Ensure Databricks column refs use backticks."""
        sql = _databricks().compile_column_predicate(DiffRule(column_names=["amount"]), "amount")
        assert "`src`.`amount`" in sql
        assert "`tgt`.`amount`" in sql

    def test_it_escapes_apostrophes_in_maps_sentinels_and_regex(self) -> None:
        """Ensure every literal escapes an apostrophe the way its dialect reads it.

        Snowflake and DuckDB double it. Databricks cannot: it concatenates
        adjacent literals, so `'O''Brien'` would reach it as `OBrien`.
        """
        rule = DiffRule(
            column_names=["status"],
            value_map={"O'Brien": "OB"},
            null_values=["N/A'"],
            regex_replace={"x'": "y'"},
        )
        snowflake = _snowflake().compile_column_predicate(rule, "status")
        databricks = _databricks().compile_column_predicate(rule, "status")
        duckdb = _duckdb().compile_column_predicate(rule, "status")

        for sql in (snowflake, duckdb):
            assert "O''Brien" in sql
            assert "N/A''" in sql
            assert "x''" in sql
            assert "y''" in sql
        assert r"O\'Brien" in databricks
        assert r"N/A\'" in databricks
        assert r"x\'" in databricks
        assert r"y\'" in databricks
        assert "O''Brien" not in databricks


class TestStringLiteralEscaping:
    """Validate that configured text survives the trip into a SQL literal.

    The differential harness executes DuckDB, whose strings follow the SQL
    standard, so it cannot observe how Snowflake or Databricks read a literal.
    These tests check the emitted text against `_read_literal`, a reference
    model of each vendor's rules.
    """

    def test_it_defines_escapes_for_every_dialect(self) -> None:
        """Ensure a new dialect cannot inherit another dialect's escaping."""
        assert set(_LITERAL_ESCAPES) == set(SQLDialect)

    @pytest.mark.parametrize("dialect", list(SQLDialect), ids=lambda d: d.value)
    @pytest.mark.parametrize(
        "value",
        [
            pytest.param("O'Brien", id="apostrophe"),
            pytest.param("C:\\", id="trailing-backslash"),
            pytest.param("x\\' OR 1=1 --", id="escaped-quote-injection"),
            pytest.param("\\N", id="mysql-null-marker"),
            pytest.param("\\d+\\.\\d{2}", id="regex-classes"),
            pytest.param("''", id="doubled-quotes"),
            pytest.param("\\\\server\\share", id="unc-path"),
            pytest.param("line\nbreak\r", id="line-breaks"),
            pytest.param("${env:HOME}", id="spark-variable"),
            pytest.param("\\${x}$", id="escaped-spark-variable"),
            pytest.param("\\u0024", id="unicode-escape-text"),
        ],
    )
    def test_it_round_trips_text_through_a_literal(self, dialect: SQLDialect, value: str) -> None:
        """Ensure the dialect decodes the literal back to the configured text.

        The literal must also end exactly at its closing quote. A value that
        escapes the closing quote would carry the rest of the statement into
        the string, or configuration text out of it.
        """
        literal = SQLPushdownCompiler(dialect)._literal(value)  # pyright: ignore[reportPrivateUsage]

        decoded, remainder = _read_literal(literal, dialect)

        assert decoded == value
        assert remainder == ""

    @pytest.mark.parametrize("dialect", list(SQLDialect), ids=lambda d: d.value)
    @pytest.mark.parametrize("value", ["a\\\nb", "a\\\r\nb", "a\\\rb"], ids=["lf", "crlf", "cr"])
    def test_a_backslash_before_a_line_break_is_written_or_refused(
        self, dialect: SQLDialect, value: str
    ) -> None:
        """Ensure T-SQL refuses the text it would read as a line continuation, and others keep it."""
        compiler = SQLPushdownCompiler(dialect)
        if dialect is SQLDialect.TSQL:
            with pytest.raises(ConfigError, match="line continuation"):
                compiler._literal(value)  # pyright: ignore[reportPrivateUsage]
            return

        literal = compiler._literal(value)  # pyright: ignore[reportPrivateUsage]

        assert _read_literal(literal, dialect) == (value, "")

    def test_it_doubles_backslashes_for_warehouses_that_unescape_them(self) -> None:
        r"""Ensure a regex escape, a sentinel, and a map key reach the warehouse intact.

        Unescaped, `\.` arrives in Snowflake or Databricks as `.`, and `\N`
        as `N`, so the rule silently matches something else.
        """
        rule = DiffRule(
            column_names=["code"],
            regex_replace={"\\.+": ""},
            null_values=["\\N"],
            value_map={"C:\\": "root"},
        )

        for compiler in (_snowflake(), _databricks()):
            sql = compiler.compile_column_predicate(rule, "code")
            assert r"'\\.+'" in sql
            assert r"'\\N'" in sql
            assert r"'C:\\'" in sql

        duckdb = _duckdb().compile_column_predicate(rule, "code")
        assert r"'\.+'" in duckdb
        assert r"'\N'" in duckdb
        assert r"'C:\'" in duckdb

    def test_databricks_writes_no_dollar_sign_for_spark_to_substitute(self) -> None:
        r"""Ensure no rule text reaches Databricks as a `${` that Spark would expand.

        Spark replaces `${...}` in the raw statement with a session, environment,
        or JVM value before it parses it. Every `$` is written as `\u0024`, which
        Spark decodes only inside the literal, so a regex anchor, a group
        reference, and a literal dollar sign keep their meaning.
        """
        rule = DiffRule(
            column_names=["code"],
            regex_replace={"^\\$([0-9]+)$": "$1", "(a)": "$${env:HOME}$1"},
            null_values=["${system:user.name}"],
            value_map={"${spark.app.id}": "${env:HOME}"},
        )
        compiler = _databricks()

        sql = compiler.compile_column_predicate(rule, "code")
        replace = compiler._apply_regex_replace("x", rule)  # pyright: ignore[reportPrivateUsage]

        assert "$" not in sql
        inner = "REGEXP_REPLACE(REGEXP_REPLACE(x, "
        pattern, rest = _read_literal(replace[len(inner) :], SQLDialect.DATABRICKS)
        assert pattern == "^\\$([0-9]+)$"
        written, rest = _read_literal(rest[len(", ") :], SQLDialect.DATABRICKS)
        assert written == "$1"
        assert rest.startswith("), ")
        pattern, rest = _read_literal(rest[len("), ") :], SQLDialect.DATABRICKS)
        assert pattern == "(a)"
        written, rest = _read_literal(rest[len(", ") :], SQLDialect.DATABRICKS)
        assert written == "\\${env:HOME}$1"
        assert rest == ")"


class TestPredicateCompilation:
    """Validate DiffRule field translation into SQL fragments."""

    def test_it_emits_nested_regexp_replace_on_both_sides(self) -> None:
        """Ensure regex sanitization uses REGEXP_REPLACE in rule order."""
        rule = DiffRule(
            column_names=["amount"],
            regex_replace={"[^0-9.]": "", "^\\$": ""},
        )
        sql = _snowflake().compile_column_predicate(rule, "amount")
        assert sql.count("REGEXP_REPLACE(") == 4
        assert "'[^0-9.]'" in sql
        # Snowflake unescapes backslashes inside quotes, so the regex needs two.
        assert r"'^\\$'" in sql

    def test_it_emits_snowflake_iff_for_value_map(self) -> None:
        """Ensure Snowflake value maps nest IFF expressions on the source side."""
        rule = DiffRule(column_names=["status"], value_map={"M": "Male", "F": "Female"})
        sql = _snowflake().compile_column_predicate(rule, "status")
        assert "IFF(" in sql
        assert "CASE " not in sql
        assert "'M'" in sql
        assert "'Male'" in sql
        assert '"tgt"."status"' in sql
        assert sql.count("IFF(") == 2

    def test_it_emits_databricks_case_for_value_map(self) -> None:
        """Ensure Databricks value maps use CASE WHEN on the source side."""
        rule = DiffRule(column_names=["status"], value_map={"M": "Male", "F": "Female"})
        sql = _databricks().compile_column_predicate(rule, "status")
        assert "CASE " in sql
        assert "WHEN " in sql
        assert "IFF(" not in sql
        assert "`tgt`.`status`" in sql

    def test_it_nulls_sentinel_values_with_a_single_case_per_side(self) -> None:
        """Ensure sentinels collapse into one IN list on each side."""
        rule = DiffRule(column_names=["status"], null_values=["N/A", "-999"])
        sql = _snowflake().compile_column_predicate(rule, "status")
        assert sql.count("IN ('N/A', '-999') THEN NULL") == 2
        assert "NULLIF(" not in sql

    def test_it_emits_numeric_and_boolean_sentinels_unquoted(self) -> None:
        """Ensure only text sentinels are quoted, since quoting breaks casts."""
        sql = _snowflake().compile_column_predicate(
            DiffRule(column_names=["amount"], null_values=[-999, 0.5]), "amount"
        )
        assert "IN (-999, 0.5)" in sql
        assert "'-999'" not in sql

        flag_sql = _snowflake().compile_column_predicate(
            DiffRule(column_names=["flag"], null_values=[False, True]), "flag"
        )
        assert "IN (FALSE, TRUE)" in flag_sql

    def test_it_drops_sentinels_the_probed_column_cannot_hold(self) -> None:
        """Ensure a mixed list is narrowed to the sentinels each dtype accepts."""
        rule = DiffRule(column_names=["amount"], null_values=["N/A", -999, False])
        sql = _snowflake().compile_column_predicate(
            rule, "amount", source_dtype=pl.Float64(), target_dtype=pl.String()
        )
        assert 'CASE WHEN "src"."amount" IN (-999) THEN NULL' in sql
        assert 'CASE WHEN "tgt"."amount" IN (\'N/A\') THEN NULL' in sql
        assert "FALSE)" not in sql

    def test_duckdb_widens_a_32_bit_float_before_a_sentinel(self) -> None:
        """Ensure DuckDB compares a 32-bit float with a sentinel as two 64-bit floats, as Polars does.

        DuckDB narrows the sentinel `0.1` to 32 bits, so it met the stored
        `0.1` that a local run reads as `0.10000000149`. Only the test widens:
        the value the comparison reads stays the column.
        """
        rule = DiffRule(column_names=["amount"], null_values=[0.1])

        narrow = _duckdb().compile_column_predicate(
            rule, "amount", source_dtype=pl.Float32(), target_dtype=pl.Float64()
        )
        elsewhere = _snowflake().compile_column_predicate(
            rule, "amount", source_dtype=pl.Float32(), target_dtype=pl.Float32()
        )

        assert (
            'CASE WHEN CAST("src"."amount" AS DOUBLE) IN (0.1) THEN NULL ELSE "src"."amount" END'
        ) in narrow
        assert 'CASE WHEN "tgt"."amount" IN (0.1) THEN NULL ELSE "tgt"."amount" END' in narrow
        assert "CAST(" not in elsewhere

    def test_it_skips_the_case_wrapper_when_no_sentinel_applies(self) -> None:
        """Ensure a column no sentinel fits compares as a bare identifier."""
        rule = DiffRule(column_names=["amount"], null_values=["N/A"])
        sql = _snowflake().compile_column_predicate(
            rule, "amount", source_dtype=pl.Int64(), target_dtype=pl.Int64()
        )
        assert "CASE" not in sql
        assert sql == '"src"."amount" = "tgt"."amount"'

    def test_it_filters_sentinels_per_dialect_in_aggregate_queries(self) -> None:
        """Ensure probed types reach predicates built by the query compilers."""
        rules = [DiffRule(column_names=["amount"], null_values=["N/A", -999])]
        schema = pl.Schema({"id": pl.Int64(), "amount": pl.Int64()})
        for compiler, quote in ((_snowflake(), '"'), (_databricks(), "`")):
            sql = compiler.compile_column_mismatch_query(
                "SRC", "TGT", ["id"], rules, source_types=schema, target_types=schema
            )
            assert sql is not None
            assert f"{quote}src{quote}.{quote}amount{quote} IN (-999)" in sql
            assert "'N/A'" not in sql

    def test_it_uses_equal_null_on_snowflake_when_nulls_match(self) -> None:
        """Ensure Snowflake exact equality uses EQUAL_NULL when requested."""
        rule = DiffRule(column_names=["status"], treat_null_as_equal=True)
        sql = _snowflake().compile_column_predicate(rule, "status")
        assert "EQUAL_NULL(" in sql
        assert "<=>" not in sql

    def test_it_uses_null_safe_eq_on_databricks_when_nulls_match(self) -> None:
        """Ensure Databricks exact equality uses <=> when requested."""
        rule = DiffRule(column_names=["status"], treat_null_as_equal=True)
        sql = _databricks().compile_column_predicate(rule, "status")
        assert "<=>" in sql
        assert "EQUAL_NULL(" not in sql

    def test_it_emits_engine_tolerance_formula(self) -> None:
        """Ensure numeric compare matches ABS(tgt-src) <= abs + rel * ABS(src).

        The allowance only applies to a finite source, and equal values match
        outright, so a NaN or an infinity can match nothing but itself.
        """
        rule = DiffRule(
            column_names=["amount"],
            absolute_tolerance=0.01,
            relative_tolerance=0.05,
        )
        sql = _snowflake().compile_column_predicate(rule, "amount")
        assert sql == (
            '("src"."amount" = "tgt"."amount" OR '
            """(ABS("src"."amount") < 'inf'::FLOAT AND """
            'ABS("tgt"."amount" - "src"."amount") <= 0.01 + (0.05 * ABS("src"."amount"))))'
        )

    @pytest.mark.parametrize(
        ("dialect", "guard"),
        [
            pytest.param(
                SQLDialect.SNOWFLAKE, """ABS("src"."amount") < 'inf'::FLOAT AND """, id="snowflake"
            ),
            pytest.param(
                SQLDialect.DATABRICKS,
                "ABS(`src`.`amount`) < CAST('Infinity' AS DOUBLE) AND ",
                id="databricks",
            ),
            pytest.param(
                SQLDialect.DUCKDB, """ABS("src"."amount") < 'inf'::DOUBLE AND """, id="duckdb"
            ),
        ],
    )
    def test_it_confines_the_tolerance_to_a_finite_source(
        self, dialect: SQLDialect, guard: str
    ) -> None:
        """Ensure each dialect spells infinity so a non-finite source never uses the allowance.

        `0 * ABS(inf)` is NaN, and every supported engine sorts NaN above all
        numbers, so without the guard `ABS(diff) <= NaN` accepted any target.
        """
        rule = DiffRule(column_names=["amount"], absolute_tolerance=0.5)

        sql = SQLPushdownCompiler(dialect).compile_column_predicate(rule, "amount")

        assert guard in sql

    def test_it_emits_exact_equality_when_tolerances_are_zero(self) -> None:
        """Ensure zero tolerances compile to `=` rather than ABS predicates."""
        rule = DiffRule(
            column_names=["amount"],
            absolute_tolerance=0.0,
            relative_tolerance=0.0,
        )
        sql = _snowflake().compile_column_predicate(rule, "amount")
        assert '"src"."amount" = "tgt"."amount"' in sql
        assert "ABS(" not in sql

    def test_it_disjoins_null_equality_with_numeric_tolerance(self) -> None:
        """Ensure null-safe numeric compare ORs both-null with the ABS predicate."""
        rule = DiffRule(
            column_names=["amount"],
            absolute_tolerance=0.1,
            treat_null_as_equal=True,
        )
        sql = _databricks().compile_column_predicate(rule, "amount")
        assert "IS NULL AND" in sql
        assert "ABS(" in sql
        assert "<=>" not in sql

    def test_it_applies_trim_and_lower_for_string_normalization(self) -> None:
        """Ensure whitespace and case flags emit TRIM/LTRIM/RTRIM and LOWER."""
        both = _snowflake().compile_column_predicate(
            DiffRule(column_names=["name"], whitespace_mode="both", case_insensitive=True),
            "name",
        )
        left = _snowflake().compile_column_predicate(
            DiffRule(column_names=["name"], whitespace_mode="left"),
            "name",
        )
        right = _snowflake().compile_column_predicate(
            DiffRule(column_names=["name"], whitespace_mode="right"),
            "name",
        )
        assert "TRIM(" in both
        assert "LOWER(" in both
        assert "LTRIM(" in left
        assert "RTRIM(" in right

    def test_it_uses_rename_to_as_the_target_identifier(self) -> None:
        """Ensure rename_to selects a different target column name."""
        rule = DiffRule(column_names=["user_id"], rename_to="customer_id")
        sql = _snowflake().compile_column_predicate(rule, "user_id", "customer_id")
        assert '"src"."user_id"' in sql
        assert '"tgt"."customer_id"' in sql
        assert '"tgt"."user_id"' not in sql


class TestQueryAssembly:
    """Validate SELECT / JOIN / WHERE assembly."""

    def test_no_compile_method_takes_a_relation_alias(self) -> None:
        """Ensure every statement names the two relations `src` and `tgt`, since no caller chose others."""
        methods = [name for name in dir(SQLPushdownCompiler) if name.startswith("compile_")]
        taking = [
            name
            for name in methods
            if {"source_alias", "target_alias"}
            & set(inspect.signature(getattr(SQLPushdownCompiler, name)).parameters)
        ]

        assert len(methods) == 12
        assert taking == []

    def test_it_builds_changed_row_query_with_two_keys_and_two_rules(self) -> None:
        """Ensure the full statement shape uses INNER JOIN and WHERE NOT."""
        rules = [
            DiffRule(column_names=["status"], treat_null_as_equal=True),
            DiffRule(column_names=["amount"], absolute_tolerance=0.01),
        ]
        sql = _snowflake().compile_query(
            "analytics.public.source_orders",
            "analytics.public.target_orders",
            ["id", "line_id"],
            rules,
        )
        assert sql.startswith('WITH "_src_normalized" AS (')
        assert 'FROM "analytics"."public"."source_orders" AS "src"' in sql
        assert 'FROM "analytics"."public"."target_orders" AS "tgt"' in sql
        assert 'INNER JOIN "_tgt_normalized" AS "tgt"' in sql
        assert 'ON "src"."id" = "tgt"."id" AND "src"."line_id" = "tgt"."line_id"' in sql
        assert "WHERE NOT (" in sql
        assert "EQUAL_NULL(" in sql
        assert "ABS(" in sql

    def test_it_omits_ignored_columns_from_the_where_clause(self) -> None:
        """Ensure ignore rules do not contribute match predicates."""
        sql = _snowflake().compile_query(
            "src_tbl",
            "tgt_tbl",
            ["id"],
            [
                DiffRule(column_names=["notes"], ignore=True),
                DiffRule(column_names=["status"]),
            ],
        )
        assert '"src"."status"' in sql
        assert '"src"."notes"' not in sql
        assert "WHERE NOT" in sql

    def test_it_selects_no_rows_when_every_rule_is_ignored(self) -> None:
        """Ensure a comparison with no compared columns reports no changed rows.

        A bare inner join would return every shared key, which the engine
        would then count as drift even though nothing was compared.
        """
        sql = _databricks().compile_query(
            "src_tbl",
            "tgt_tbl",
            ["id"],
            [DiffRule(column_names=["notes"], ignore=True)],
        )
        assert "INNER JOIN" in sql
        assert sql.endswith("WHERE 1 = 0")
        assert "WHERE NOT" not in sql

    def test_it_coalesces_each_predicate_so_a_one_sided_null_is_a_mismatch(self) -> None:
        """Ensure `WHERE NOT` never sees a NULL predicate.

        `src = NULL` is NULL, not FALSE, and `NOT NULL` is still NULL, which
        `WHERE` drops. Without the coalesce a row where only one side is NULL
        would disappear from the changed set while the tally still counted it.
        """
        sql = _snowflake().compile_query(
            "src_tbl",
            "tgt_tbl",
            ["id"],
            [
                DiffRule(column_names=["status"], treat_null_as_equal=False),
                DiffRule(column_names=["amount"], absolute_tolerance=0.5),
            ],
        )
        where_clause = sql.split("WHERE NOT (", 1)[1]
        assert where_clause.startswith('COALESCE("src"."status" = "tgt"."status", FALSE) AND ')
        assert 'COALESCE(("src"."amount" = "tgt"."amount" OR (ABS(' in where_clause
        assert where_clause.endswith(", FALSE))")

    def test_it_expands_multi_column_rules_into_separate_predicates(self) -> None:
        """Ensure one DiffRule with two names produces two match predicates."""
        sql = _snowflake().compile_query(
            "src_tbl",
            "tgt_tbl",
            ["id"],
            [DiffRule(column_names=["a", "b"])],
        )
        assert '"src"."a" = "tgt"."a"' in sql
        assert '"src"."b" = "tgt"."b"' in sql


class TestChangedSampleQuery:
    """Validate the opt-in statement that fetches changed rows with their values."""

    _RULES = [  # noqa: RUF012
        DiffRule(column_names=["status"], whitespace_mode="both"),
        DiffRule(column_names=["old_amount"], rename_to="amount", absolute_tolerance=0.5),
        DiffRule(column_names=["notes"], ignore=True),
    ]

    def _sample(self, compiler: SQLPushdownCompiler, limit: int = 5) -> SampleQuery:
        sample = compiler.compile_changed_sample_query(
            "s", "t", ["id", "line"], self._RULES, limit=limit
        )
        assert sample is not None
        return sample

    def test_it_selects_the_rows_the_mismatch_query_reports(self) -> None:
        """Ensure a sampled row is one the changed-row count includes.

        Both statements share the normalized CTEs, the join, and the WHERE
        clause, so the sample can never show a row the count left out.
        """
        compiler = _duckdb()
        mismatch = compiler.compile_query("s", "t", ["id", "line"], self._RULES)
        sample = self._sample(compiler).statement

        where = mismatch[mismatch.index(" WHERE ") :]
        assert f"{where} ORDER BY " in sample
        assert sample.startswith(mismatch[: mismatch.index(" SELECT ")])
        assert (
            mismatch[mismatch.index('FROM "_src_normalized"') : mismatch.index(" WHERE ")] in sample
        )

    def test_it_projects_both_sides_and_each_predicate_under_positional_aliases(self) -> None:
        """Ensure values and match flags come back under names that cannot clash.

        A long column name could pass Postgres' identifier limit once suffixed,
        and a key could be named like a suffixed column, so every output takes
        a positional alias and `renames` maps it to the local engine's name.
        """
        sample = self._sample(_duckdb())

        assert '"src"."id" AS "_veridelta_key_0", "src"."line" AS "_veridelta_key_1"' in (
            sample.statement
        )
        assert '"src"."status" AS "_veridelta_source_0"' in sample.statement
        assert '"tgt"."status" AS "_veridelta_target_0"' in sample.statement
        assert '"src"."amount" AS "_veridelta_source_1"' in sample.statement
        assert ') AS "_veridelta_match_0"' in sample.statement
        assert '"notes"' not in sample.statement
        assert sample.renames == {
            "_veridelta_key_0": "id",
            "_veridelta_key_1": "line",
            "_veridelta_source_0": "status_source",
            "_veridelta_target_0": "status_target",
            "_veridelta_match_0": "status_is_match",
            "_veridelta_source_1": "amount_source",
            "_veridelta_target_1": "amount_target",
            "_veridelta_match_1": "amount_is_match",
        }

    def test_it_flags_each_column_with_the_predicate_that_decided_it(self) -> None:
        """Ensure each match flag is the WHERE predicate for that column, coalesced."""
        compiler = _duckdb()
        sample = self._sample(compiler).statement
        mismatch = compiler.compile_query("s", "t", ["id", "line"], self._RULES)
        where = mismatch[mismatch.index("WHERE NOT (") + len("WHERE NOT (") : -1]
        flags = where.split(" AND COALESCE(")

        assert f'{flags[0]} AS "_veridelta_match_0"' in sample
        assert f'COALESCE({flags[1]} AS "_veridelta_match_1"' in sample

    @pytest.mark.parametrize("dialect", list(SQLDialect))
    def test_it_orders_by_the_keys_and_limits_the_rows(self, dialect: SQLDialect) -> None:
        """Ensure every dialect returns the first rows in key order, so a sample repeats."""
        compiler = SQLPushdownCompiler(dialect)
        quote = compiler._quote_ident  # pyright: ignore[reportPrivateUsage]

        statement = self._sample(compiler, limit=25).statement

        keys = f"{quote('_veridelta_key_0')}, {quote('_veridelta_key_1')}"
        if dialect is SQLDialect.TSQL:
            assert " SELECT TOP (25) " in statement
            assert statement.endswith(f" ORDER BY {keys}")
        else:
            assert statement.endswith(f" ORDER BY {keys} LIMIT 25")

    def test_it_returns_none_when_no_column_is_compared(self) -> None:
        """Ensure there is nothing to sample when every rule is ignored."""
        sample = _duckdb().compile_changed_sample_query(
            "s", "t", ["id"], [DiffRule(column_names=["notes"], ignore=True)], limit=5
        )

        assert sample is None

    @pytest.mark.parametrize("limit", [0, -3, True])
    def test_it_refuses_a_limit_that_is_not_a_positive_count(self, limit: int) -> None:
        """Ensure the LIMIT is a real positive integer before it reaches SQL."""
        with pytest.raises(ConnectorError, match=r"LIMIT|SQL integer"):
            _duckdb().compile_changed_sample_query("s", "t", ["id"], self._RULES, limit=limit)


class TestChangedFlagsQuery:
    """Validate the statement a baseline run fetches match flags with, and no value."""

    _RULES = [  # noqa: RUF012
        DiffRule(column_names=["status"], whitespace_mode="both"),
        DiffRule(column_names=["old_amount"], rename_to="amount", absolute_tolerance=0.5),
        DiffRule(column_names=["notes"], ignore=True),
    ]
    _KEYS: list[dict[str, object]] = [{"id": 1, "line": "a"}, {"id": 2, "line": None}]  # noqa: RUF012

    def _flags(self, compiler: SQLPushdownCompiler, keys: list[dict[str, object]]) -> SampleQuery:
        query = compiler.compile_changed_flags_query("s", "t", ["id", "line"], self._RULES, keys)
        assert query is not None
        return query

    def test_it_shares_the_changed_row_statement_and_adds_a_row_filter(self) -> None:
        """Ensure a flagged row is one the changed-row count includes, and only a named one.

        The statement shares the CTEs, the join, and the WHERE clause with the
        changed-row count, then names each row as a conjunction over its keys,
        with a NULL key read as `IS NULL`.
        """
        compiler = _duckdb()
        mismatch = compiler.compile_query("s", "t", ["id", "line"], self._RULES)
        statement = self._flags(compiler, self._KEYS).statement

        where = mismatch[mismatch.index(" WHERE ") :]
        assert statement.startswith(mismatch[: mismatch.index(" SELECT ")])
        assert statement.endswith(
            f'{where} AND (("src"."id" = 1 AND "src"."line" = \'a\') '
            'OR ("src"."id" = 2 AND "src"."line" IS NULL))'
        )

    def test_it_projects_keys_and_flags_under_positional_aliases_and_no_value(self) -> None:
        """Ensure the statement returns keys and match flags, and never a side's value."""
        query = self._flags(_duckdb(), self._KEYS)

        assert '"src"."id" AS "_veridelta_key_0", "src"."line" AS "_veridelta_key_1"' in (
            query.statement
        )
        assert ', FALSE) AS "_veridelta_flag_0"' in query.statement
        assert ', FALSE) AS "_veridelta_flag_1"' in query.statement
        assert "_veridelta_source_" not in query.statement
        assert "_veridelta_target_" not in query.statement
        assert '"notes"' not in query.statement
        assert query.renames == {
            "_veridelta_key_0": "id",
            "_veridelta_key_1": "line",
            "_veridelta_flag_0": "status_is_match",
            "_veridelta_flag_1": "amount_is_match",
        }

    @pytest.mark.parametrize("dialect", list(SQLDialect))
    def test_a_text_key_goes_through_the_dialects_escapes(self, dialect: SQLDialect) -> None:
        """Ensure a quote, a backslash, or a `${` in a key keeps its text, on every dialect."""
        tricky = "O'Neil \\ end ${x}"
        query = SQLPushdownCompiler(dialect).compile_changed_flags_query(
            "s", "t", ["id"], self._RULES, [{"id": tricky}]
        )
        assert query is not None

        operand = query.statement[query.statement.rindex(" = ") + 3 : -2]
        assert _read_literal(operand, dialect) == (tricky, "")

    @pytest.mark.parametrize("dialect", list(SQLDialect))
    def test_a_date_or_timestamp_key_is_cast_from_its_iso_text(self, dialect: SQLDialect) -> None:
        """Ensure a temporal key, as Python holds it, reaches SQL through the dialect's cast table."""
        keys: list[dict[str, object]] = [
            {"day": date(2026, 1, 2), "at": datetime(2026, 1, 2, 3, 4, 5)}
        ]
        query = SQLPushdownCompiler(dialect).compile_changed_flags_query(
            "s", "t", ["day", "at"], [DiffRule(column_names=["amount"])], keys
        )
        assert query is not None

        casts = _CAST_KEYWORDS[dialect]
        literal = SQLPushdownCompiler(dialect)._literal  # pyright: ignore[reportPrivateUsage]
        assert f"= CAST({literal('2026-01-02')} AS {casts['Date']})" in query.statement
        assert f"= CAST({literal('2026-01-02 03:04:05')} AS {casts['Datetime']})" in query.statement

    @pytest.mark.parametrize(
        ("dtype", "cast"),
        [
            pytest.param(pl.Date(), "DATE", id="date"),
            pytest.param(pl.Datetime("us"), "TIMESTAMP", id="timestamp"),
            pytest.param(pl.String(), None, id="text"),
            pytest.param(None, None, id="unknown"),
        ],
    )
    def test_a_key_written_as_text_follows_its_stored_type(
        self, dtype: pl.DataType | None, cast: str | None
    ) -> None:
        """Ensure a baseline file's text key is cast for a temporal column and quoted for the rest."""
        query = _duckdb().compile_changed_flags_query(
            "s",
            "t",
            ["day"],
            [DiffRule(column_names=["amount"])],
            [{"day": "2026-01-02"}],
            target_types=None if dtype is None else {"day": dtype},
        )
        assert query is not None

        expected = "'2026-01-02'" if cast is None else f"CAST('2026-01-02' AS {cast})"
        assert query.statement.endswith(f'AND (("src"."day" = {expected}))')

    def test_booleans_integers_and_floats_render_as_themselves(self) -> None:
        """Ensure a key of each plain type renders without quotes, and an `int` through `_integer`."""
        query = _duckdb().compile_changed_flags_query(
            "s",
            "t",
            ["flag", "n", "x"],
            [DiffRule(column_names=["amount"])],
            [{"flag": True, "n": 7, "x": 2.5}],
        )
        assert query is not None

        assert query.statement.endswith(
            '(("src"."flag" = TRUE AND "src"."n" = 7 AND "src"."x" = 2.5))'
        )

    @pytest.mark.parametrize(
        "value", [Decimal("1.5"), float("nan"), float("inf"), [1], b"x"], ids=type
    )
    def test_a_key_of_another_type_is_refused(self, value: object) -> None:
        """Ensure no key reaches SQL through `repr` or `str` of a type no table here renders."""
        with pytest.raises(ConnectorError, match="cannot write into SQL"):
            _duckdb().compile_changed_flags_query("s", "t", ["id"], self._RULES, [{"id": value}])

    def test_a_text_key_for_a_time_or_duration_column_is_refused(self) -> None:
        """Ensure a temporal type with no cast keyword is refused rather than compared as text."""
        with pytest.raises(ConnectorError, match="Time"):
            _duckdb().compile_changed_flags_query(
                "s", "t", ["id"], self._RULES, [{"id": "10:00"}], target_types={"id": pl.Time()}
            )

    def test_it_returns_none_without_a_compared_column_or_a_key(self) -> None:
        """Ensure there is nothing to flag when every rule is ignored, or no row is named."""
        ignored = [DiffRule(column_names=["notes"], ignore=True)]
        none: list[dict[str, object]] = []

        assert _duckdb().compile_changed_flags_query("s", "t", ["id"], ignored, self._KEYS) is None
        assert _duckdb().compile_changed_flags_query("s", "t", ["id"], self._RULES, none) is None


class TestAntiJoinAssembly:
    """Validate LEFT/RIGHT JOIN SQL for added and removed warehouse rows."""

    def test_it_builds_snowflake_left_join_for_missing_source_rows(self) -> None:
        """Ensure removed rows use LEFT JOIN with target keys IS NULL."""
        sql = _snowflake().compile_missing_query("src_tbl", "tgt_tbl", ["id"])
        assert sql.startswith('WITH "_src_normalized" AS (SELECT "src"."id" AS "id" FROM')
        assert 'FROM "src_tbl" AS "src"' in sql
        assert 'FROM "tgt_tbl" AS "tgt"' in sql
        assert 'SELECT "src"."id" FROM "_src_normalized" AS "src"' in sql
        assert 'LEFT JOIN "_tgt_normalized" AS "tgt"' in sql
        assert 'ON "src"."id" = "tgt"."id"' in sql
        assert 'WHERE "tgt"."id" IS NULL' in sql
        assert "INNER JOIN" not in sql
        assert "RIGHT JOIN" not in sql

    def test_it_builds_snowflake_right_join_for_added_target_rows(self) -> None:
        """Ensure added rows use RIGHT JOIN with source keys IS NULL."""
        sql = _snowflake().compile_added_query("src_tbl", "tgt_tbl", ["id"])
        assert 'SELECT "tgt"."id" FROM "_src_normalized" AS "src"' in sql
        assert 'RIGHT JOIN "_tgt_normalized" AS "tgt"' in sql
        assert 'ON "src"."id" = "tgt"."id"' in sql
        assert 'WHERE "src"."id" IS NULL' in sql
        assert "LEFT JOIN" not in sql

    def test_it_quotes_databricks_anti_joins_with_backticks(self) -> None:
        """Ensure Databricks anti-joins use backtick identifiers."""
        missing = _databricks().compile_missing_query(
            "catalog.schema.src", "catalog.schema.tgt", ["id"]
        )
        added = _databricks().compile_added_query(
            "catalog.schema.src", "catalog.schema.tgt", ["id"]
        )
        assert "FROM `catalog`.`schema`.`tgt` AS `tgt`" in missing
        assert "LEFT JOIN `_tgt_normalized` AS `tgt`" in missing
        assert "WHERE `tgt`.`id` IS NULL" in missing
        assert "RIGHT JOIN `_tgt_normalized` AS `tgt`" in added
        assert "WHERE `src`.`id` IS NULL" in added
        assert "`src`.`id`" in missing
        assert "`tgt`.`id`" in added

    def test_it_ands_composite_keys_on_join_and_null_filters(self) -> None:
        """Ensure composite keys appear in ON and every missing-side IS NULL check."""
        missing = _snowflake().compile_missing_query(
            "analytics.public.src",
            "analytics.public.tgt",
            ["id", "line_id"],
        )
        added = _snowflake().compile_added_query(
            "analytics.public.src",
            "analytics.public.tgt",
            ["id", "line_id"],
        )
        on_clause = 'ON "src"."id" = "tgt"."id" AND "src"."line_id" = "tgt"."line_id"'
        assert on_clause in missing
        assert on_clause in added
        assert 'WHERE "tgt"."id" IS NULL AND "tgt"."line_id" IS NULL' in missing
        assert 'WHERE "src"."id" IS NULL AND "src"."line_id" IS NULL' in added
        assert 'SELECT "src"."id", "src"."line_id" FROM "_src_normalized"' in missing
        assert 'SELECT "tgt"."id", "tgt"."line_id" FROM "_src_normalized"' in added

    def test_it_rejects_empty_primary_keys_on_anti_joins(self) -> None:
        """Ensure anti-joins cannot be compiled without keys."""
        with pytest.raises(ConnectorError, match="primary key"):
            _snowflake().compile_missing_query("src_tbl", "tgt_tbl", [])
        with pytest.raises(ConnectorError, match="primary key"):
            _snowflake().compile_added_query("src_tbl", "tgt_tbl", [])


class TestKeyNormalization:
    """Validate that primary keys pass through stages 1-7 before any join.

    Keys used to be projected and joined as stored, so a key that differed
    only by whitespace, case, or padding split into one added and one removed
    row on the warehouse path while the local engine matched it.
    """

    _TEXT_TYPES: dict[str, pl.DataType] = {"id": pl.String(), "val": pl.String()}  # noqa: RUF012

    def test_it_normalizes_keys_in_both_ctes(self) -> None:
        """Ensure a key rule rewrites the key on both sides of the join."""
        sql = _duckdb().compile_query(
            "src_tbl",
            "tgt_tbl",
            ["id"],
            [DiffRule(column_names=["val"])],
            key_rules=[
                DiffRule(column_names=["id"], whitespace_mode="both", case_insensitive=True)
            ],
            source_types=self._TEXT_TYPES,
            target_types=self._TEXT_TYPES,
        )

        whitespace = f"'{_WHITESPACE_CHARACTERS}'"
        assert f'LOWER(TRIM(CAST("src"."id" AS VARCHAR), {whitespace})) AS "id"' in sql
        assert f'LOWER(TRIM(CAST("tgt"."id" AS VARCHAR), {whitespace})) AS "id"' in sql
        assert 'ON ("src"."id" COLLATE C) = ("tgt"."id" COLLATE C)' in sql

    def test_it_reads_a_renamed_key_under_its_stored_name(self) -> None:
        """Ensure a renamed key reads the old spelling on the source and joins on the new one."""
        sql = _snowflake().compile_query(
            "src_tbl",
            "tgt_tbl",
            ["user_id"],
            [],
            key_rules=[DiffRule(column_names=["legacy_id"], rename_to="user_id")],
        )

        assert '"src"."legacy_id" AS "user_id"' in sql
        assert '"tgt"."user_id" AS "user_id"' in sql
        assert 'ON "src"."user_id" = "tgt"."user_id"' in sql

    def test_it_maps_key_values_on_the_source_side_only(self) -> None:
        """Ensure a key crosswalk rewrites legacy codes without touching the target."""
        sql = _duckdb().compile_missing_query(
            "src_tbl",
            "tgt_tbl",
            ["code"],
            key_rules=[DiffRule(column_names=["code"], value_map={"A": "Alpha"})],
        )
        source_cte, target_cte = sql.split('"_tgt_normalized" AS (', 1)

        assert "THEN 'Alpha'" in source_cte
        assert "THEN 'Alpha'" not in target_cte.split(")", 1)[0]

    def test_it_joins_normalized_keys_in_every_join_query(self) -> None:
        """Ensure added, removed, changed, and tallied rows all match on the same keys."""
        compiler = _snowflake()
        key_rules = [DiffRule(column_names=["id"], case_insensitive=True)]
        rules = [DiffRule(column_names=["val"])]

        statements = [
            compiler.compile_query("src_tbl", "tgt_tbl", ["id"], rules, key_rules=key_rules),
            compiler.compile_missing_query("src_tbl", "tgt_tbl", ["id"], key_rules=key_rules),
            compiler.compile_added_query("src_tbl", "tgt_tbl", ["id"], key_rules=key_rules),
            compiler.compile_column_mismatch_query(
                "src_tbl", "tgt_tbl", ["id"], rules, key_rules=key_rules
            ),
        ]

        for sql in statements:
            assert sql is not None
            assert 'LOWER("src"."id") AS "id"' in sql
            assert 'LOWER("tgt"."id") AS "id"' in sql

    def test_it_passes_a_key_through_when_no_rule_normalizes_it(self) -> None:
        """Ensure a key without a rule is projected bare, exactly as stored."""
        sql = _snowflake().compile_added_query("src_tbl", "tgt_tbl", ["id", "line_id"])

        assert '"src"."id" AS "id", "src"."line_id" AS "line_id"' in sql

    @pytest.mark.parametrize(
        ("key_rule", "message"),
        [
            pytest.param(DiffRule(column_names=["a", "b"]), "exactly one", id="two-columns"),
            pytest.param(DiffRule(column_names=["other"]), "not a primary key", id="not-a-key"),
        ],
    )
    def test_it_rejects_a_key_rule_it_cannot_place(self, key_rule: DiffRule, message: str) -> None:
        """Ensure a malformed key rule fails instead of silently leaving a key raw."""
        with pytest.raises(ConnectorError, match=message):
            _snowflake().compile_added_query("src_tbl", "tgt_tbl", ["id"], key_rules=[key_rule])


class TestDuplicateKeyQuery:
    """Validate the per-side check that keys are unique after normalization."""

    def test_it_counts_the_rows_in_every_duplicated_key_group(self) -> None:
        """Ensure the statement sums group sizes, matching the local duplicate count.

        The local engine reports `filter(is_duplicated()).height`: every row
        that shares its key with another. Summing each group's size over the
        groups larger than one is the same number.
        """
        sql = _snowflake().compile_duplicate_key_query("src_tbl", ["id"], is_source=True)

        assert sql == (
            'SELECT COALESCE(SUM("_veridelta_rows"), 0) AS "_veridelta_total" '
            'FROM (SELECT COUNT(*) AS "_veridelta_rows" '
            'FROM (SELECT "src"."id" AS "id" FROM "src_tbl" AS "src") AS "_veridelta_keys" '
            'GROUP BY "id" HAVING COUNT(*) > 1) AS "_veridelta_duplicates"'
        )

    def test_it_groups_composite_keys_with_dialect_quoting(self) -> None:
        """Ensure every key column participates and Databricks quotes with backticks."""
        sql = _databricks().compile_duplicate_key_query(
            "main.default.src", ["tenant", "id"], is_source=True
        )

        assert "GROUP BY `tenant`, `id` HAVING COUNT(*) > 1" in sql
        assert "FROM `main`.`default`.`src` AS `src`" in sql

    def test_it_groups_the_normalized_keys(self) -> None:
        """Ensure duplicates are judged after normalization, as the local engine does."""
        sql = _duckdb().compile_duplicate_key_query(
            "src_tbl",
            ["id"],
            is_source=True,
            key_rules=[DiffRule(column_names=["id"], case_insensitive=True)],
            types={"id": pl.String()},
        )

        assert 'SELECT LOWER(CAST("src"."id" AS VARCHAR)) AS "id" FROM "src_tbl" AS "src"' in sql

    def test_it_reads_the_target_under_its_own_spelling(self) -> None:
        """Ensure the target side reads the renamed key and skips the source-only crosswalk."""
        sql = _snowflake().compile_duplicate_key_query(
            "tgt_tbl",
            ["user_id"],
            is_source=False,
            key_rules=[
                DiffRule(column_names=["legacy_id"], rename_to="user_id", value_map={"A": "B"})
            ],
        )

        assert 'SELECT "tgt"."user_id" AS "user_id" FROM "tgt_tbl" AS "tgt"' in sql
        assert "legacy_id" not in sql

    def test_it_rejects_empty_primary_keys(self) -> None:
        """Ensure the check cannot be compiled without keys."""
        with pytest.raises(ConnectorError, match="primary key"):
            _snowflake().compile_duplicate_key_query("src_tbl", [], is_source=True)


class TestCountAndProbeAssembly:
    """Validate the row-count and column-probe statements backing DiffSummary."""

    def test_it_counts_snowflake_rows_under_a_stable_alias(self) -> None:
        """Ensure counts project a dialect-neutral alias for scalar extraction."""
        sql = _snowflake().compile_count_query("analytics.public.src")

        assert sql == 'SELECT COUNT(*) AS "_veridelta_total" FROM "analytics"."public"."src"'
        assert COUNT_ALIAS == "_veridelta_total"

    def test_it_counts_databricks_rows_with_backtick_quoting(self) -> None:
        """Ensure the count query honors the Databricks quoting style."""
        sql = _databricks().compile_count_query("main.default.tgt")

        assert sql == "SELECT COUNT(*) AS `_veridelta_total` FROM `main`.`default`.`tgt`"

    def test_it_probes_columns_without_scanning_rows(self) -> None:
        """Ensure schema probes select every column but filter all rows out."""
        snowflake_sql = _snowflake().compile_schema_probe_query("analytics.public.src")
        databricks_sql = _databricks().compile_schema_probe_query("main.default.src")

        assert snowflake_sql == 'SELECT * FROM "analytics"."public"."src" WHERE 1 = 0'
        assert databricks_sql == "SELECT * FROM `main`.`default`.`src` WHERE 1 = 0"

    def test_it_rejects_unsafe_relations_on_counts_and_probes(self) -> None:
        """Ensure the identifier allowlist covers the count and probe statements."""
        with pytest.raises(ConnectorError, match="identifier"):
            _snowflake().compile_count_query('src"; DROP TABLE t')
        with pytest.raises(ConnectorError, match="identifier"):
            _snowflake().compile_schema_probe_query("src tbl")
        with pytest.raises(ConnectorError, match="Table name"):
            _databricks().compile_count_query("  ")
        with pytest.raises(ConnectorError, match="three dotted segments"):
            _databricks().compile_schema_probe_query("a.b.c.d")


class TestColumnMismatchAggregate:
    """Validate the per-column tally backing DiffSummary.column_mismatches."""

    def test_it_sums_one_case_expression_per_column_for_snowflake(self) -> None:
        """Ensure a single-column tally compiles to an exact, quoted aggregate."""
        sql = _snowflake().compile_column_mismatch_query(
            "src_tbl", "tgt_tbl", ["id"], [DiffRule(column_names=["amount"])]
        )

        assert sql is not None
        assert sql.startswith('WITH "_src_normalized" AS (')
        assert (
            'SUM(CASE WHEN COALESCE("src"."amount" = "tgt"."amount", FALSE) '
            'THEN 0 ELSE 1 END) AS "amount"'
        ) in sql
        assert 'FROM "src_tbl" AS "src"' in sql
        assert 'FROM "tgt_tbl" AS "tgt"' in sql
        assert 'INNER JOIN "_tgt_normalized" AS "tgt"' in sql
        assert 'ON "src"."id" = "tgt"."id"' in sql

    def test_it_quotes_the_databricks_aggregate_with_backticks(self) -> None:
        """Ensure the tally honors the Databricks quoting style."""
        sql = _databricks().compile_column_mismatch_query(
            "main.default.src", "main.default.tgt", ["id"], [DiffRule(column_names=["amount"])]
        )

        assert sql is not None
        assert "COALESCE(`src`.`amount` = `tgt`.`amount`, FALSE)" in sql
        assert "AS `amount`" in sql
        assert "FROM `main`.`default`.`tgt` AS `tgt`" in sql
        assert "INNER JOIN `_tgt_normalized` AS `tgt`" in sql

    def test_it_coalesces_null_predicates_so_they_count_as_mismatches(self) -> None:
        """Ensure three-valued logic cannot silently score NULL comparisons as matches."""
        sql = _snowflake().compile_column_mismatch_query(
            "src_tbl",
            "tgt_tbl",
            ["id"],
            [DiffRule(column_names=["amount"], absolute_tolerance=0.5)],
        )

        assert sql is not None
        assert sql.count("COALESCE(") == 1
        assert 'COALESCE(("src"."amount" = "tgt"."amount" OR (ABS(' in sql
        assert ", FALSE) THEN 0 ELSE 1 END)" in sql

    def test_it_aliases_renamed_columns_by_their_target_name(self) -> None:
        """Ensure the tally key matches the post-alignment name the local engine reports."""
        sql = _snowflake().compile_column_mismatch_query(
            "src_tbl",
            "tgt_tbl",
            ["id"],
            [DiffRule(column_names=["legacy_amt"], rename_to="amount")],
        )

        assert sql is not None
        assert '"src"."legacy_amt" AS "amount"' in sql
        assert '"src"."amount" = "tgt"."amount"' in sql
        assert 'AS "legacy_amt"' not in sql

    def test_it_emits_one_term_per_column_across_composite_keys(self) -> None:
        """Ensure multi-column rules and composite keys expand correctly."""
        sql = _snowflake().compile_column_mismatch_query(
            "src_tbl",
            "tgt_tbl",
            ["id", "line_id"],
            [DiffRule(column_names=["a", "b"])],
        )

        assert sql is not None
        assert sql.count("SUM(CASE WHEN") == 2
        assert 'AS "a"' in sql
        assert 'AS "b"' in sql
        assert 'ON "src"."id" = "tgt"."id" AND "src"."line_id" = "tgt"."line_id"' in sql

    def test_it_keeps_the_first_rule_when_two_rules_name_one_column(self) -> None:
        """Ensure duplicate aliases cannot reach the select list, matching rule precedence."""
        sql = _snowflake().compile_column_mismatch_query(
            "src_tbl",
            "tgt_tbl",
            ["id"],
            [
                DiffRule(column_names=["amount"], absolute_tolerance=0.5),
                DiffRule(column_names=["amount"], case_insensitive=True),
            ],
        )

        assert sql is not None
        assert sql.count("SUM(CASE WHEN") == 1
        assert "ABS(" in sql
        assert "LOWER(" not in sql

    def test_it_returns_none_when_no_column_is_comparable(self) -> None:
        """Ensure an all-ignored or empty rule set skips the round trip entirely."""
        compiler = _snowflake()

        assert compiler.compile_column_mismatch_query("src_tbl", "tgt_tbl", ["id"], []) is None
        assert (
            compiler.compile_column_mismatch_query(
                "src_tbl", "tgt_tbl", ["id"], [DiffRule(column_names=["notes"], ignore=True)]
            )
            is None
        )

    def test_it_rejects_unsafe_identifiers_and_empty_keys(self) -> None:
        """Ensure the allowlist and key guard cover the aggregate statement too."""
        compiler = _snowflake()
        with pytest.raises(ConnectorError, match="primary key"):
            compiler.compile_column_mismatch_query(
                "src_tbl", "tgt_tbl", [], [DiffRule(column_names=["amount"])]
            )
        with pytest.raises(ConnectorError, match="identifier"):
            compiler.compile_column_mismatch_query(
                "src_tbl", "tgt_tbl", ["id"], [DiffRule(column_names=["amount; DROP TABLE t"])]
            )
        with pytest.raises(ConnectorError, match="identifier"):
            compiler.compile_column_mismatch_query(
                'src"; DROP', "tgt_tbl", ["id"], [DiffRule(column_names=["amount"])]
            )


class TestCompilerErrors:
    """Validate ConnectorError guards for unsupported or invalid input."""

    @pytest.mark.parametrize(
        ("source", "keys", "rules", "message"),
        [
            # Joins cannot compile without keys.
            pytest.param("src_tbl", [], [], "primary key", id="empty-keys"),
            # `catalog.schema.table` is the longest allowed relation path.
            pytest.param("a.b.c.d", ["id"], [], "three dotted segments", id="four-segments"),
            # Pattern rules cannot expand without a resolved column list.
            pytest.param(
                "src_tbl", ["id"], [DiffRule(pattern="^AMT_")], "Pattern-only", id="pattern-only"
            ),
            pytest.param(
                "src_tbl",
                ["id"],
                [DiffRule(column_names=["a", "b"], rename_to="c")],
                "rename_to",
                id="rename-to-two-columns",
            ),
        ],
    )
    def test_it_rejects_a_query_it_cannot_compile(
        self, source: str, keys: list[str], rules: list[DiffRule], message: str
    ) -> None:
        """Ensure `compile_query` fails closed on keys, relations, or rules it cannot compile."""
        with pytest.raises(ConnectorError, match=message):
            _snowflake().compile_query(source, "tgt_tbl", keys, rules)

    def test_it_rejects_empty_table_names(self) -> None:
        """Ensure blank source or target relations raise ConnectorError."""
        with pytest.raises(ConnectorError, match="Table name"):
            _snowflake().compile_query(" ", "tgt_tbl", ["id"], [])
        with pytest.raises(ConnectorError, match="Table name"):
            _snowflake().compile_query("src_tbl", "", ["id"], [])

    def test_it_rejects_empty_column_identifiers(self) -> None:
        """Ensure blank column names cannot be quoted."""
        with pytest.raises(ConnectorError, match="identifier"):
            _snowflake().compile_column_predicate(DiffRule(), "  ")

    def test_it_rejects_sql_metacharacters_in_keys_and_tables(self) -> None:
        """Ensure injected SQL in identifiers fails closed before quoting."""
        with pytest.raises(ConnectorError, match="identifier"):
            _snowflake().compile_query("src_tbl", "tgt_tbl", ["id; DROP TABLE t"], [])
        with pytest.raises(ConnectorError, match="identifier"):
            _snowflake().compile_query('src"; DROP', "tgt_tbl", ["id"], [])
        with pytest.raises(ConnectorError, match="identifier"):
            _databricks().compile_missing_query("src_tbl", "tgt`x", ["id"])
        with pytest.raises(ConnectorError, match="identifier"):
            _snowflake().compile_added_query("src_tbl", "tgt_tbl", ["id dropped"])

    def test_it_compiles_every_transform_stage(self) -> None:
        """Ensure no transform stage is rejected as unimplemented any more.

        The only setting the compiler refuses is `min_jaro_winkler_similarity`,
        which no warehouse computes the way a local run does.
        """
        compiler = _snowflake()
        rule = DiffRule(
            column_names=["ts"],
            pad_zeros=8,
            datetime_format="%Y-%m-%d",
            timezone="UTC",
            cast_to="Date",
        )

        sql = compiler.compile_column_predicate(rule, "ts")

        assert "LPAD" in sql
        assert "TRY_TO_TIMESTAMP" in sql
        assert "CAST" in sql


class TestCastCompilation:
    """Validate stage 7 across the dialect keyword table."""

    @pytest.mark.parametrize(
        ("compiler", "column", "target", "keyword"),
        [
            pytest.param(_snowflake(), '"src"."c"', "Int64", "BIGINT", id="snowflake-int64"),
            pytest.param(_snowflake(), '"src"."c"', "Float64", "FLOAT", id="snowflake-float64"),
            pytest.param(_snowflake(), '"src"."c"', "String", "VARCHAR", id="snowflake-string"),
            pytest.param(_snowflake(), '"src"."c"', "Boolean", "BOOLEAN", id="snowflake-boolean"),
            pytest.param(_snowflake(), '"src"."c"', "Date", "DATE", id="snowflake-date"),
            pytest.param(
                _snowflake(), '"src"."c"', "Datetime", "TIMESTAMP_NTZ", id="snowflake-datetime"
            ),
            pytest.param(_databricks(), "`src`.`c`", "Int64", "BIGINT", id="databricks-int64"),
            pytest.param(_databricks(), "`src`.`c`", "Float64", "DOUBLE", id="databricks-float64"),
            pytest.param(_databricks(), "`src`.`c`", "String", "STRING", id="databricks-string"),
            pytest.param(_databricks(), "`src`.`c`", "Boolean", "BOOLEAN", id="databricks-boolean"),
            pytest.param(_databricks(), "`src`.`c`", "Date", "DATE", id="databricks-date"),
            pytest.param(
                _databricks(), "`src`.`c`", "Datetime", "TIMESTAMP", id="databricks-datetime"
            ),
        ],
    )
    def test_it_maps_cast_keywords(
        self, compiler: SQLPushdownCompiler, column: str, target: str, keyword: str
    ) -> None:
        """Ensure each cast target resolves to the type name of each dialect."""
        rule = DiffRule(column_names=["c"], cast_to=target)  # type: ignore[arg-type]

        assert f"CAST({column} AS {keyword})" in compiler.compile_column_predicate(rule, "c")

    def test_it_truncates_a_float_bound_for_an_integer(self) -> None:
        """Ensure the float-to-integer cast truncates instead of rounding.

        Polars truncates toward zero where SQL rounds, so the guard has to be
        emitted whenever the probed dtype says a float reaches the cast.
        """
        rule = DiffRule(column_names=["n"], cast_to="Int64")

        sql = _snowflake().compile_column_predicate(
            rule, "n", source_dtype=pl.Float64(), target_dtype=pl.Float64()
        )

        assert 'CASE WHEN "src"."n" < 0 THEN CEIL("src"."n") ELSE FLOOR("src"."n") END' in sql

    def test_it_truncates_a_decimal_bound_for_an_integer(self) -> None:
        """Ensure the decimal-to-integer cast truncates too, where a database rounds half up.

        Polars rounded a decimal half to even before 2.0 and truncates it
        since, so the local engine truncates on every release, and so must
        the statement.
        """
        rule = DiffRule(column_names=["n"], cast_to="Int64")

        sql = _snowflake().compile_column_predicate(
            rule, "n", source_dtype=pl.Decimal(10, 2), target_dtype=pl.Int64()
        )

        assert (
            'CAST(CASE WHEN "src"."n" < 0 THEN CEIL("src"."n") ELSE FLOOR("src"."n") END AS BIGINT)'
            in sql
        )
        assert 'CAST("tgt"."n" AS BIGINT)' in sql

    def test_it_skips_truncation_when_an_earlier_stage_changed_the_type(self) -> None:
        """Ensure the float guard is dropped once stage 5 has stringified.

        The probed dtype describes the column, not the value reaching stage 7.
        Comparing a padded string against zero would be a type error.
        """
        rule = DiffRule(column_names=["n"], pad_zeros=4, cast_to="Int64")

        sql = _duckdb().compile_column_predicate(
            rule, "n", source_dtype=pl.Float64(), target_dtype=pl.Float64()
        )

        assert "FLOOR" not in sql

    @pytest.mark.parametrize(
        "dialect",
        [
            SQLDialect.SNOWFLAKE,
            SQLDialect.DATABRICKS,
            SQLDialect.BIGQUERY,
            SQLDialect.TSQL,
            SQLDialect.REDSHIFT,
        ],
        ids=str,
    )
    @pytest.mark.parametrize("target", ["Int64", "Float64", "Date", "Datetime"])
    def test_a_dialect_that_cannot_test_text_refuses_to_cast_it(
        self, dialect: SQLDialect, target: CastTarget
    ) -> None:
        """Ensure text reaches a number or a date only where a run counts what does not convert.

        A database's own cast reads text Polars refuses, such as `'1.5'` as
        an integer, so the two engines would reach two verdicts.
        """
        rule = DiffRule(column_names=["n"], cast_to=target)

        with pytest.raises(
            ConfigError, match=r"^cast_to cannot be pushed down to .* column of text"
        ):
            SQLPushdownCompiler(dialect).compile_column_predicate(
                rule, "n", source_dtype=pl.String(), target_dtype=pl.Int64()
            )

    def test_padded_text_is_refused_as_stored_text_is(self) -> None:
        """Ensure `pad_zeros` ahead of the cast counts as text, whatever the column stores."""
        rule = DiffRule(column_names=["n"], pad_zeros=4, cast_to="Int64")

        with pytest.raises(ConfigError, match=r"^cast_to cannot be pushed down to snowflake"):
            _snowflake().compile_column_predicate(rule, "n")

    @pytest.mark.parametrize("target", ["String", "Boolean"])
    def test_text_still_casts_to_a_type_that_reads_no_number(self, target: CastTarget) -> None:
        """Ensure the refusal covers only the targets a database parses text into."""
        rule = DiffRule(column_names=["n"], cast_to=target)

        sql = _snowflake().compile_column_predicate(
            rule, "n", source_dtype=pl.String(), target_dtype=pl.String()
        )

        assert f'CAST("src"."n" AS {"VARCHAR" if target == "String" else "BOOLEAN"})' in sql

    def test_a_column_of_unknown_type_casts_as_written(self) -> None:
        """Ensure a side with no probed type compiles, since the refusal reads the type."""
        rule = DiffRule(column_names=["n"], cast_to="Int64")

        assert 'CAST("src"."n" AS BIGINT)' in _snowflake().compile_column_predicate(rule, "n")

    @pytest.mark.parametrize(("target", "keyword"), [("Date", "DATE"), ("Datetime", "TIMESTAMP")])
    def test_postgres_reads_a_timestamp_with_a_zone_in_utc_before_a_cast(
        self, target: CastTarget, keyword: str
    ) -> None:
        """Ensure the day a timestamp falls on never follows the session's time zone.

        Postgres casts a `timestamptz` to a date in the session's zone, so
        02:00 UTC on the 5th became the 4th under `America/New_York` and matched
        23:00 UTC on the 4th. A local run reads the day in UTC.
        """
        rule = DiffRule(column_names=["at"], cast_to=target)
        aware = pl.Datetime("us", "UTC")

        sql = SQLPushdownCompiler(SQLDialect.POSTGRES).compile_column_predicate(
            rule, "at", source_dtype=aware, target_dtype=aware
        )

        assert f"""CAST(("src"."at" AT TIME ZONE 'UTC') AS {keyword})""" in sql
        assert f"""CAST(("tgt"."at" AT TIME ZONE 'UTC') AS {keyword})""" in sql

    def test_postgres_leaves_a_timestamp_without_a_zone_as_stored(self) -> None:
        """Ensure only a timestamp that carries a zone is moved to UTC."""
        rule = DiffRule(column_names=["at"], cast_to="Date")
        naive = pl.Datetime("us")

        sql = SQLPushdownCompiler(SQLDialect.POSTGRES).compile_column_predicate(
            rule, "at", source_dtype=naive, target_dtype=naive
        )

        assert 'CAST("src"."at" AS DATE)' in sql

    def test_postgres_writes_a_timestamp_with_a_zone_as_text_as_stored(self) -> None:
        """Ensure a cast to text, which both sides write in one zone, is left alone."""
        rule = DiffRule(column_names=["at"], cast_to="String")
        aware = pl.Datetime("us", "UTC")

        sql = SQLPushdownCompiler(SQLDialect.POSTGRES).compile_column_predicate(
            rule, "at", source_dtype=aware, target_dtype=aware
        )

        assert "AT TIME ZONE" not in sql

    def test_duckdb_reads_a_timestamp_with_a_zone_as_its_session_holds_it(self) -> None:
        """Ensure DuckDB, whose session is set to UTC, casts the column as stored."""
        rule = DiffRule(column_names=["at"], cast_to="Date")
        aware = pl.Datetime("us", "UTC")

        sql = _duckdb().compile_column_predicate(rule, "at", source_dtype=aware, target_dtype=aware)

        assert 'CAST("src"."at" AS DATE)' in sql

    @pytest.mark.parametrize(
        ("target", "keyword"), [("Int64", "BIGINT"), ("Float64", "DOUBLE PRECISION")]
    )
    def test_postgres_casts_a_boolean_to_a_number_through_an_integer(
        self, target: CastTarget, keyword: str
    ) -> None:
        """Ensure a boolean reaches `BIGINT`, which Postgres casts it to only from `INTEGER`."""
        rule = DiffRule(column_names=["on"], cast_to=target)

        sql = _postgres().compile_column_predicate(
            rule, "on", source_dtype=pl.Boolean(), target_dtype=pl.Int64()
        )

        assert f'CAST(CAST("src"."on" AS INTEGER) AS {keyword})' in sql
        assert f'CAST("tgt"."on" AS {keyword})' in sql

    def test_it_leaves_an_integer_cast_alone(self) -> None:
        """Ensure a source of whole numbers skips the truncation guard."""
        rule = DiffRule(column_names=["n"], cast_to="Int64")

        sql = _snowflake().compile_column_predicate(
            rule, "n", source_dtype=pl.Int32(), target_dtype=pl.Int32()
        )

        assert "FLOOR" not in sql
        assert 'CAST("src"."n" AS BIGINT)' in sql

    def test_it_rejects_a_cast_target_with_no_keyword(self) -> None:
        """Ensure an unmapped cast target fails closed rather than reaching SQL.

        Unreachable through a validated config. It exists so that adding a new
        `CastTarget` without filling in every dialect breaks loudly instead of
        emitting an unquoted config string into a `CAST`.
        """
        with pytest.raises(ConnectorError, match="Decimal"):
            _snowflake()._cast_keyword("Decimal")  # type: ignore[arg-type]


class TestPadZerosCompilation:
    """Validate stage 5, which has no single-function SQL equivalent."""

    def test_it_pads_after_a_sign(self) -> None:
        """Ensure the emitted SQL splits the sign off before padding."""
        rule = DiffRule(column_names=["c"], pad_zeros=4)

        sql = _duckdb().compile_column_predicate(rule, "c")

        assert "SUBSTR(CAST(\"src\".\"c\" AS VARCHAR), 1, 1) IN ('-', '+')" in sql
        assert 'LPAD(SUBSTR(CAST("src"."c" AS VARCHAR), 2), 3, \'0\')' in sql

    def test_it_leaves_over_long_values_untouched(self) -> None:
        """Ensure a length guard precedes any `LPAD`, which would truncate."""
        rule = DiffRule(column_names=["c"], pad_zeros=4)

        sql = _duckdb().compile_column_predicate(rule, "c")

        assert 'CASE WHEN LENGTH(CAST("src"."c" AS VARCHAR)) >= 4' in sql

    def test_it_still_stringifies_at_width_zero(self) -> None:
        """Ensure width zero casts to text without emitting a pad."""
        rule = DiffRule(column_names=["c"], pad_zeros=0)

        sql = _duckdb().compile_column_predicate(rule, "c")

        assert 'CAST("src"."c" AS VARCHAR)' in sql
        assert "LPAD" not in sql


class TestDatetimeFormatCompilation:
    """Validate stage 6a, whose translation tables DuckDB cannot exercise.

    The differential harness runs DuckDB, which reads Python directives
    natively. These string assertions are the only coverage the Snowflake and
    Databricks format languages get.
    """

    @pytest.mark.parametrize(
        ("compiler", "datetime_format", "expected"),
        [
            pytest.param(
                _snowflake(),
                "%Y-%m-%d %H:%M:%S",
                'TRY_TO_TIMESTAMP("src"."ts", \'YYYY"-"MM"-"DD" "HH24":"MI":"SS\')',
                id="snowflake",
            ),
            # Unquoted letters are pattern symbols, and a backslash keeps the quotes in one literal.
            pytest.param(
                _databricks(),
                "%Y-%m-%d",
                r"try_to_timestamp(`src`.`ts`, 'yyyy\'-\'MM\'-\'dd')",
                id="databricks",
            ),
            pytest.param(
                _duckdb(), "%Y-%m-%d", 'try_strptime("src"."ts", \'%Y-%m-%d\')', id="duckdb"
            ),
        ],
    )
    def test_it_translates_a_format(
        self, compiler: SQLPushdownCompiler, datetime_format: str, expected: str
    ) -> None:
        """Ensure the format reaches each dialect in the language its parser reads."""
        rule = DiffRule(column_names=["ts"], datetime_format=datetime_format)

        assert expected in compiler.compile_column_predicate(rule, "ts")

    def test_it_translates_a_literal_percent(self) -> None:
        """Ensure `%%` becomes a quoted literal rather than a directive."""
        rule = DiffRule(column_names=["ts"], datetime_format="%Y%%")

        assert "'YYYY\"%\"'" in _snowflake().compile_column_predicate(rule, "ts")
        assert r"'yyyy\'%\''" in _databricks().compile_column_predicate(rule, "ts")
        assert "'%Y%%'" in _duckdb().compile_column_predicate(rule, "ts")

    @pytest.mark.parametrize(
        ("datetime_format", "message"),
        [
            # A `%j` left in the format makes every row NULL, which reads as a clean match.
            pytest.param("%Y-%j", "%j", id="untranslatable-directive"),
            # The separator allowlist has no quotes, so no literal can close the quoting around it.
            pytest.param("%Y'X", "literal character", id="unquotable-literal"),
            # A truncated directive is an error, not a silent literal.
            pytest.param("%Y-%", "dangling", id="dangling-percent"),
        ],
    )
    def test_it_rejects_a_format_it_cannot_translate(
        self, datetime_format: str, message: str
    ) -> None:
        """Ensure a format the translator cannot render fails closed."""
        rule = DiffRule(column_names=["ts"], datetime_format=datetime_format)

        with pytest.raises(ConfigError, match=message):
            _snowflake().compile_column_predicate(rule, "ts")

    def test_it_skips_parsing_a_non_text_column(self) -> None:
        """Ensure a native timestamp column is not fed to a text parser."""
        rule = DiffRule(column_names=["ts"], datetime_format="%Y-%m-%d")

        sql = _duckdb().compile_column_predicate(
            rule, "ts", source_dtype=pl.Datetime(), target_dtype=pl.Datetime()
        )

        assert "try_strptime" not in sql


class TestUnparsedQuery:
    """Validate the count of values a `datetime_format` does not fit, which stops a run."""

    def test_it_counts_each_parsed_column_that_holds_text(self) -> None:
        """Ensure one count per parsed column tests the value the format reads, not the stored one."""
        rules = [
            DiffRule(column_names=["seen"], datetime_format="%Y-%m-%d", null_values=["N/A"]),
            DiffRule(column_names=["amount"]),
        ]

        query = _duckdb().compile_unparsed_query(
            "s", ["id"], rules, is_source=True, types={"id": pl.Int64(), "seen": pl.String()}
        )

        assert query is not None
        seen = 'CAST("src"."seen" AS VARCHAR)'
        text = f"CASE WHEN ({seen} COLLATE C) IN (('N/A' COLLATE C)) THEN NULL ELSE {seen} END"
        assert query.statement == (
            f"SELECT COALESCE(SUM(CASE WHEN {text} IS NOT NULL AND "
            f"(try_strptime({text}, '%Y-%m-%d') IS NULL OR "
            rf"regexp_matches({text}, '[ \t\n\r\f\v]$')) THEN 1 ELSE 0 END), 0) "
            'AS "_veridelta_unparsed_0" FROM "s" AS "src"'
        )
        assert query.columns == (("seen", "%Y-%m-%d"),)

    def test_only_duckdb_counts_text_its_parse_reads_past_the_format(self) -> None:
        """Ensure whitespace after a date, which only DuckDB's parse is known to read, is counted there.

        `try_strptime` reads `2026-01-05` with a space after it, and Polars
        stops on it, so the pair passed in place where a local run stops.
        """
        rules = [DiffRule(column_names=["seen"], datetime_format="%Y-%m-%d")]
        types = {"id": pl.Int64(), "seen": pl.String()}

        for compiler in (_snowflake(), _databricks()):
            query = compiler.compile_unparsed_query("s", ["id"], rules, is_source=True, types=types)

            assert query is not None
            assert "regexp" not in query.statement.lower()

    def test_duckdb_counts_no_whitespace_a_format_asks_for(self) -> None:
        """Ensure a format that ends in a space counts only what DuckDB's parse refuses.

        Both parsers read whitespace after the date under such a format, so
        counting it would stop a run that a local one completes.
        """
        rules = [DiffRule(column_names=["seen"], datetime_format="%Y-%m-%d ")]

        query = _duckdb().compile_unparsed_query(
            "s", ["id"], rules, is_source=True, types={"id": pl.Int64(), "seen": pl.String()}
        )

        assert query is not None
        assert query.statement == (
            'SELECT COALESCE(SUM(CASE WHEN CAST("src"."seen" AS VARCHAR) IS NOT NULL AND '
            """try_strptime(CAST("src"."seen" AS VARCHAR), '%Y-%m-%d ') IS NULL """
            "THEN 1 ELSE 0 END), 0) "
            'AS "_veridelta_unparsed_0" FROM "s" AS "src"'
        )

    def test_a_side_that_holds_timestamps_has_nothing_to_count(self) -> None:
        """Ensure a side the format does not parse gets no statement."""
        rules = [DiffRule(column_names=["seen"], datetime_format="%Y-%m-%d")]

        query = _duckdb().compile_unparsed_query(
            "t", ["id"], rules, is_source=False, types={"id": pl.Int64(), "seen": pl.Datetime()}
        )

        assert query is None

    def test_a_padded_number_is_counted_as_the_text_it_becomes(self) -> None:
        """Ensure `pad_zeros` makes a number text for the format to read, as in a local run."""
        rules = [DiffRule(column_names=["day"], pad_zeros=8, datetime_format="%Y%m%d")]

        query = _duckdb().compile_unparsed_query(
            "t", ["id"], rules, is_source=False, types={"id": pl.Int64(), "day": pl.Int64()}
        )

        assert query is not None
        assert "LPAD(" in query.statement
        assert query.columns == (("day", "%Y%m%d"),)

    def test_a_parsed_key_is_counted_first_under_its_stored_name(self) -> None:
        """Ensure a key joins the counts, read on the source as the source stores it."""
        key_rule = DiffRule(column_names=["day_text"], rename_to="day", datetime_format="%Y-%m-%d")
        rules = [DiffRule(column_names=["seen"], datetime_format="%d/%m/%Y")]

        source = _duckdb().compile_unparsed_query(
            "s", ["day"], rules, is_source=True, key_rules=[key_rule]
        )
        target = _duckdb().compile_unparsed_query(
            "t", ["day"], rules, is_source=False, key_rules=[key_rule]
        )

        assert source is not None
        assert target is not None
        assert source.columns == target.columns == (("day", "%Y-%m-%d"), ("seen", "%d/%m/%Y"))
        assert """try_strptime("src"."day_text", '%Y-%m-%d')""" in source.statement
        assert """try_strptime("tgt"."day", '%Y-%m-%d')""" in target.statement
        assert 'AS "_veridelta_unparsed_1" FROM "t" AS "tgt"' in target.statement

    def test_bigquery_takes_the_format_first(self) -> None:
        """Ensure the count reads through the same parse call the comparison does."""
        rules = [DiffRule(column_names=["seen"], datetime_format="%Y-%m-%d %H:%M:%S%z")]

        query = SQLPushdownCompiler(SQLDialect.BIGQUERY).compile_unparsed_query(
            "sales.t", ["id"], rules, is_source=True
        )

        assert query is not None
        assert "SAFE.PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S%Ez', `src`.`seen`) IS NULL" in (
            query.statement
        )

    @pytest.mark.parametrize(
        "dialect", [SQLDialect.POSTGRES, SQLDialect.TSQL, SQLDialect.REDSHIFT], ids=str
    )
    def test_a_dialect_with_no_such_parse_refuses_before_any_statement(
        self, dialect: SQLDialect
    ) -> None:
        """Ensure the count is refused where the comparison is, with the same reason."""
        rules = [DiffRule(column_names=["seen"], datetime_format="%Y-%m-%d")]

        with pytest.raises(ConfigError, match="datetime_format cannot be pushed down"):
            SQLPushdownCompiler(dialect).compile_unparsed_query("t", ["id"], rules, is_source=True)


class TestUnconvertedCounts:
    """Validate the count of values a `cast_to` cannot read, which stops a run as locally."""

    _TYPES: dict[str, pl.DataType] = {  # noqa: RUF012
        "id": pl.Int64(),
        "code": pl.String(),
        "ratio": pl.Float64(),
        "price": pl.Decimal(38, 2),
        "cents": pl.Decimal(20, 2),
        "big": pl.UInt64(),
        "n": pl.Int32(),
    }

    def test_duckdb_tests_text_with_a_pattern_and_a_cast_that_cannot_fail(self) -> None:
        """Ensure text counts unless it fits the pattern and the type's range."""
        rules = [DiffRule(column_names=["code"], cast_to="Int64", null_values=["N/A"])]

        query = _duckdb().compile_unparsed_query(
            "s", ["id"], rules, is_source=True, types=self._TYPES
        )

        assert query is not None
        code = 'CAST("src"."code" AS VARCHAR)'
        text = f"CASE WHEN ({code} COLLATE C) IN (('N/A' COLLATE C)) THEN NULL ELSE {code} END"
        assert query.statement == (
            f"SELECT COALESCE(SUM(CASE WHEN {text} IS NOT NULL AND NOT "
            f"(regexp_full_match({text}, '[+-]?[0-9]+') AND TRY_CAST({text} AS BIGINT) "
            'IS NOT NULL) THEN 1 ELSE 0 END), 0) AS "_veridelta_unparsed_0" FROM "s" AS "src"'
        )
        assert query.columns == ()
        assert query.casts == (("code", "Int64"),)

    @pytest.mark.parametrize(
        ("target", "expected"),
        [
            ("Int64", "CAST({0} AS NUMERIC) BETWEEN -9223372036854775808 AND 9223372036854775807"),
            ("Float64", "ABS(CAST({0} AS NUMERIC)) < 1e308 AND (CAST({0} AS NUMERIC) = 0 OR"),
            ("Date", "EXTRACT(MONTH FROM make_date(CAST(SUBSTR({0}, 1, 4) AS INTEGER), "),
            ("Datetime", "EXTRACT(MONTH FROM make_date(CAST(SUBSTR({0}, 1, 4) AS INTEGER), "),
        ],
    )
    def test_postgres_tests_text_with_arithmetic_behind_the_pattern(
        self, target: CastTarget, expected: str
    ) -> None:
        """Ensure Postgres, which has no `TRY_CAST`, runs each further test only on fitting text."""
        rules = [DiffRule(column_names=["code"], cast_to=target)]

        query = _postgres().compile_unparsed_query(
            "t", ["id"], rules, is_source=False, types=self._TYPES
        )

        assert query is not None
        text = """(CASE WHEN "tgt"."code" IS NULL THEN NULL ELSE concat("tgt"."code") END COLLATE "default")"""
        assert f"AND NOT (CASE WHEN {text} ~ '^(" in query.statement
        assert f")$' THEN {expected.format(text)}" in query.statement
        assert " ELSE FALSE END) THEN 1 ELSE 0 END" in query.statement
        assert query.casts == (("code", target),)

    @pytest.mark.parametrize("compiler", [_duckdb(), _postgres()], ids=["duckdb", "postgres"])
    def test_a_number_cast_to_an_integer_is_tested_against_the_range(
        self, compiler: SQLPushdownCompiler
    ) -> None:
        """Ensure a float, a decimal, or an unsigned integer past 64 signed bits is counted."""
        rules = [
            DiffRule(column_names=["ratio"], cast_to="Int64"),
            DiffRule(column_names=["price"], cast_to="Int64"),
            DiffRule(column_names=["big"], cast_to="Int64"),
            DiffRule(column_names=["n"], cast_to="Int64"),
        ]

        query = compiler.compile_unparsed_query(
            "s", ["id"], rules, is_source=True, types=self._TYPES
        )

        assert query is not None
        assert (
            'NOT ("src"."ratio" >= -9223372036854775808 AND "src"."ratio" < 9223372036854775808)'
            in query.statement
        )
        assert (
            'NOT ("src"."price" > -9223372036854775809 AND "src"."price" < 9223372036854775808)'
            in query.statement
        )
        assert '"src"."big" > -9223372036854775809' in query.statement
        assert query.casts == (("ratio", "Int64"), ("price", "Int64"), ("big", "Int64"))

    def test_formats_are_counted_ahead_of_casts(self) -> None:
        """Ensure the counts a format owns come first, whatever order the columns have."""
        rules = [
            DiffRule(column_names=["code"], cast_to="Float64"),
            DiffRule(column_names=["seen"], datetime_format="%Y-%m-%d", cast_to="Date"),
        ]
        types = {**self._TYPES, "seen": pl.String()}

        query = _duckdb().compile_unparsed_query("s", ["id"], rules, is_source=True, types=types)

        assert query is not None
        assert query.columns == (("seen", "%Y-%m-%d"),)
        assert query.casts == (("code", "Float64"),)
        first, second = query.statement.split('AS "_veridelta_unparsed_0"')
        assert "try_strptime" in first
        assert "TRY_CAST" in second

    @pytest.mark.parametrize(
        "rule",
        [
            DiffRule(column_names=["code"], cast_to="String"),
            DiffRule(column_names=["code"], cast_to="Boolean"),
            DiffRule(column_names=["ratio"], cast_to="Float64"),
            DiffRule(column_names=["n"], cast_to="Int64"),
            DiffRule(column_names=["cents"], cast_to="Int64"),
            DiffRule(column_names=["unprobed"], cast_to="Int64"),
            DiffRule(column_names=["n"]),
        ],
        ids=[
            "text-to-text",
            "text-to-boolean",
            "float-to-float",
            "integer",
            "decimal-of-18-digits",
            "unprobed",
            "no-cast",
        ],
    )
    def test_a_cast_every_value_survives_has_nothing_to_count(self, rule: DiffRule) -> None:
        """Ensure a statement is issued only for a cast that can meet a value it refuses."""
        query = _duckdb().compile_unparsed_query(
            "s", ["id"], [rule], is_source=True, types=self._TYPES
        )

        assert query is None

    def test_a_dialect_that_writes_no_test_counts_nothing(self) -> None:
        """Ensure a warehouse issues no count for a number, whose cast it runs as before."""
        rules = [DiffRule(column_names=["ratio"], cast_to="Int64")]

        query = _snowflake().compile_unparsed_query(
            "s", ["id"], rules, is_source=True, types=self._TYPES
        )

        assert query is None


class TestCTENormalization:
    """Validate that join SQL stays linear after stages 1-7 are projected once."""

    def test_it_projects_each_source_column_once_in_the_normalization_cte(self) -> None:
        """Ensure a fully loaded rule does not re-embed the raw column 24 times.

        Before the CTE rewrite, `_apply_pad_zeros` alone copied its input five
        times, and the mismatch tally then copied the whole predicate again.
        """
        rule = DiffRule(
            column_names=["amount"],
            null_values=["N/A", ""],
            regex_replace={r"\$": "", ",": ""},
            whitespace_mode="both",
            case_insensitive=True,
            value_map={"A": "B"},
            pad_zeros=10,
            cast_to="String",
            treat_null_as_equal=True,
        )
        sql = _snowflake().compile_query(
            "src_tbl",
            "tgt_tbl",
            ["id"],
            [rule],
            source_types={"id": pl.Int64(), "amount": pl.String()},
            target_types={"id": pl.Int64(), "amount": pl.String()},
        )

        where_clause = sql.split("WHERE NOT", 1)[1]
        assert "LPAD" not in where_clause
        assert "REGEXP_REPLACE" not in where_clause
        assert 'EQUAL_NULL("src"."amount", "tgt"."amount")' in where_clause
        assert "LPAD" in sql

    def test_it_grows_roughly_linearly_as_rules_are_added(self) -> None:
        """Ensure adding a column adds a bounded amount of SQL, not a nested copy."""
        lengths: list[int] = []
        for count in (1, 2, 4, 8):
            rules = [
                DiffRule(
                    column_names=[f"c{index}"],
                    null_values=["N/A"],
                    regex_replace={r"\$": ""},
                    whitespace_mode="both",
                    pad_zeros=8,
                    cast_to="String",
                )
                for index in range(count)
            ]
            sql = _snowflake().compile_query("src_tbl", "tgt_tbl", ["id"], rules)
            lengths.append(len(sql))

        first = lengths[0]
        last = lengths[-1]
        # Eight copies of the same stage list cannot cost eight times a nested
        # rewrite of the first column. A 3x budget over the single-column
        # length times the column count is generous for quoting and aliases.
        assert last < first * 8 * 3
        assert last / first < 12


class TestEditDistanceCompilation:
    """Validate stage 8's text similarity limits across the dialect table."""

    def test_it_names_a_function_or_a_refusal_for_every_dialect(self) -> None:
        """Ensure each dialect either computes an edit distance or says why it refuses to.

        Postgres' `levenshtein` needs an extension and refuses text over 255
        characters, DuckDB's counts bytes rather than characters and
        MotherDuck's service has counted both ways, T-SQL has none before SQL
        Server 2025, and Redshift has none.
        """
        functions, refusals = set(_EDIT_DISTANCE_FUNCTIONS), set(_EDIT_DISTANCE_REFUSALS)

        assert functions | refusals == set(SQLDialect)
        assert functions & refusals == set()
        assert refusals == {
            SQLDialect.POSTGRES,
            SQLDialect.DUCKDB,
            SQLDialect.TSQL,
            SQLDialect.REDSHIFT,
        }

    @pytest.mark.parametrize(
        ("dialect", "reason"),
        [
            pytest.param(SQLDialect.POSTGRES, "fuzzystrmatch", id="postgres"),
            pytest.param(SQLDialect.DUCKDB, "counts UTF-8 bytes", id="duckdb"),
            pytest.param(SQLDialect.DUCKDB, "MotherDuck has counted", id="motherduck"),
            pytest.param(SQLDialect.REDSHIFT, "no edit distance function", id="redshift"),
        ],
    )
    def test_it_refuses_an_edit_distance_with_its_reason(
        self, dialect: SQLDialect, reason: str
    ) -> None:
        """Ensure a refusing dialect names why, and how to compare instead."""
        rule = DiffRule(column_names=["name"], max_levenshtein_distance=2)

        with pytest.raises(ConfigError, match=f"cannot be pushed down to {dialect.value}") as info:
            SQLPushdownCompiler(dialect).compile_column_predicate(rule, "name")

        assert reason in str(info.value)
        assert "pushdown: false" in str(info.value)

    @pytest.mark.parametrize(
        ("compiler", "expected"),
        [
            pytest.param(
                _snowflake(),
                '("src"."name" = "tgt"."name" OR EDITDISTANCE("src"."name", "tgt"."name") <= 2)',
                id="snowflake",
            ),
            pytest.param(
                _databricks(),
                "(`src`.`name` = `tgt`.`name` OR levenshtein(`src`.`name`, `tgt`.`name`) <= 2)",
                id="databricks",
            ),
        ],
    )
    def test_it_matches_text_within_the_edit_distance(
        self, compiler: SQLPushdownCompiler, expected: str
    ) -> None:
        """Ensure equal text matches outright and differing text within the limit."""
        rule = DiffRule(column_names=["name"], max_levenshtein_distance=2)

        assert compiler.compile_column_predicate(rule, "name") == expected

    def test_it_keeps_null_pairs_to_treat_null_as_equal(self) -> None:
        """Ensure the limit sits inside the same null-safe form a tolerance uses."""
        rule = DiffRule(column_names=["name"], max_levenshtein_distance=2, treat_null_as_equal=True)

        sql = _snowflake().compile_column_predicate(rule, "name")

        assert sql == (
            '("src"."name" IS NULL AND "tgt"."name" IS NULL) OR '
            '(("src"."name" = "tgt"."name" OR EDITDISTANCE("src"."name", "tgt"."name") <= 2))'
        )
        assert "EQUAL_NULL" not in sql

    def test_it_loosens_the_join_and_the_tally_alike(self) -> None:
        """Ensure a changed row and the per-column count read the same predicate."""
        rules = [DiffRule(column_names=["name"], max_levenshtein_distance=2)]
        predicate = (
            'COALESCE(("src"."name" = "tgt"."name" OR '
            'EDITDISTANCE("src"."name", "tgt"."name") <= 2), FALSE)'
        )

        query = _snowflake().compile_query("src_tbl", "tgt_tbl", ["id"], rules)
        tally = _snowflake().compile_column_mismatch_query("src_tbl", "tgt_tbl", ["id"], rules)

        assert predicate in query
        assert tally is not None
        assert predicate in tally

    def test_it_refuses_a_jaro_winkler_floor(self) -> None:
        """Ensure a caller using the compiler directly cannot get an approximation."""
        rule = DiffRule(column_names=["name"], min_jaro_winkler_similarity=0.9)

        with pytest.raises(ConfigError, match="min_jaro_winkler_similarity has no SQL"):
            _databricks().compile_column_predicate(rule, "name")


class TestDatabaseSelect:
    """Validate the statement a database source's `table` is read with."""

    @pytest.mark.parametrize(
        ("scheme", "table", "expected"),
        [
            pytest.param("postgresql", "orders", 'SELECT * FROM "orders"', id="postgresql"),
            pytest.param(
                "postgres", "public.orders", 'SELECT * FROM "public"."orders"', id="postgres"
            ),
            pytest.param(
                "redshift",
                "analytics.public.orders",
                'SELECT * FROM "analytics"."public"."orders"',
                id="redshift-three-segments",
            ),
            pytest.param("sqlite", "orders", 'SELECT * FROM "orders"', id="sqlite"),
            pytest.param("oracle", "HR.EMPLOYEES", 'SELECT * FROM "HR"."EMPLOYEES"', id="oracle"),
            pytest.param("mysql", "sales.orders", "SELECT * FROM `sales`.`orders`", id="mysql"),
            pytest.param("clickhouse", "events", "SELECT * FROM `events`", id="clickhouse"),
            pytest.param("mssql", "dbo.orders", "SELECT * FROM [dbo].[orders]", id="mssql"),
        ],
    )
    def test_it_quotes_each_segment_the_way_the_database_does(
        self, scheme: str, table: str, expected: str
    ) -> None:
        """Ensure a table name keeps its stored case and may be a reserved word."""
        assert compile_database_select(scheme, table) == expected

    def test_it_knows_the_quoting_of_every_documented_scheme(self) -> None:
        """Ensure the quote table covers exactly the schemes the guide lists for `table`."""
        assert set(_DATABASE_IDENTIFIER_QUOTES) == {
            "clickhouse",
            "mssql",
            "mysql",
            "oracle",
            "postgres",
            "postgresql",
            "redshift",
            "sqlite",
        }

    @pytest.mark.parametrize("scheme", ["bigquery", "duckdb", "trino"])
    def test_it_refuses_a_table_for_a_scheme_it_cannot_quote(self, scheme: str) -> None:
        """Ensure an unknown database never borrows another database's quotes."""
        with pytest.raises(ConfigError) as exc_info:
            compile_database_select(scheme, "orders")

        message = str(exc_info.value)
        assert f"'{scheme}' is not one" in message
        assert (
            "(clickhouse, mssql, mysql, oracle, postgres, postgresql, redshift, sqlite)" in message
        )
        assert "Write the statement in 'query' instead." in message

    @pytest.mark.parametrize(
        ("table", "message"),
        [
            pytest.param(
                "orders; DROP TABLE orders", "not a valid unquoted identifier", id="statement"
            ),
            pytest.param('"orders"', "not a valid unquoted identifier", id="quoted"),
            pytest.param("a.b.c.d", "at most three dotted segments", id="four-segments"),
            pytest.param("  ", "non-empty", id="blank"),
        ],
    )
    def test_it_fails_closed_on_a_table_outside_the_allowlist(
        self, table: str, message: str
    ) -> None:
        """Ensure a table name reaching the compiler directly can never carry SQL."""
        with pytest.raises(ConnectorError, match=message):
            compile_database_select("postgresql", table)

    @pytest.mark.parametrize(
        ("scheme", "counts", "bounds"),
        [
            pytest.param(
                "postgresql",
                "SELECT COUNT(*) - COUNT(order_id) AS null_rows, COUNT(order_id) AS valued_rows "
                'FROM "sales"."orders"',
                'SELECT MIN(order_id) AS low, MAX(order_id) AS high FROM "sales"."orders"',
                id="postgres",
            ),
            pytest.param(
                "mysql",
                "SELECT COUNT(*) - COUNT(order_id) AS null_rows, COUNT(order_id) AS valued_rows "
                "FROM `sales`.`orders`",
                "SELECT MIN(order_id) AS low, MAX(order_id) AS high FROM `sales`.`orders`",
                id="mysql",
            ),
        ],
    )
    def test_it_measures_the_column_a_partitioned_read_splits_on(
        self, scheme: str, counts: str, bounds: str
    ) -> None:
        """Ensure the column is written unquoted, as ConnectorX writes it into each range."""
        assert compile_database_partition_counts(scheme, "sales.orders", "order_id") == counts
        assert compile_database_partition_range(scheme, "sales.orders", "order_id") == bounds

    @pytest.mark.parametrize(
        "column",
        [
            pytest.param("order id", id="space"),
            pytest.param("orders.id", id="dotted"),
            pytest.param('"id"', id="quoted"),
            pytest.param("id) OR (1 = 1", id="predicate"),
        ],
    )
    def test_it_fails_closed_on_a_partition_column_outside_the_allowlist(self, column: str) -> None:
        """Ensure a column reaching the compiler directly can never carry SQL."""
        with pytest.raises(ConnectorError, match="not a valid unquoted identifier"):
            compile_database_partition_counts("postgresql", "orders", column)
        with pytest.raises(ConnectorError, match="not a valid unquoted identifier"):
            compile_database_partition_range("postgresql", "orders", column)


class TestDuckDBSelect:
    """Validate the statements a DuckDB source reads a `table` with."""

    @pytest.mark.parametrize(
        ("table", "probe", "expected"),
        [
            pytest.param("orders", False, 'SELECT * FROM "orders"', id="table"),
            pytest.param(
                "warehouse.main.Orders",
                False,
                'SELECT * FROM "warehouse"."main"."Orders"',
                id="three-segments",
            ),
            pytest.param(
                "main.orders", True, 'SELECT * FROM "main"."orders" WHERE 1 = 0', id="probe"
            ),
        ],
    )
    def test_it_quotes_each_segment_with_double_quotes(
        self, table: str, probe: bool, expected: str
    ) -> None:
        """Ensure a table keeps its stored case, and a probe reads no rows."""
        assert compile_duckdb_select(table, probe=probe) == expected

    def test_it_fails_closed_on_a_table_outside_the_allowlist(self) -> None:
        """Ensure a table name reaching the compiler directly can never carry SQL."""
        with pytest.raises(ConnectorError, match="not a valid unquoted identifier"):
            compile_duckdb_select('orders"; DROP TABLE orders; --')

    def test_it_locks_a_connection_to_its_folders_last(self) -> None:
        """Ensure the folders are set before access is cut, and the lock comes last.

        Each folder is a string literal, so a quote in its name stays text.
        """
        statements = compile_duckdb_sandbox(["/data/", "/it's/"])

        assert statements == (
            "SET autoinstall_known_extensions = false",
            "SET autoload_known_extensions = false",
            "SET allowed_directories = ['/data/', '/it''s/']",
            "SET enable_external_access = false",
            "SET allow_persistent_secrets = false",
            "SET lock_configuration = true",
        )

    def test_it_disables_the_local_file_system_after_access_is_cut(self) -> None:
        """Ensure a connection held to no other file drops the file system before the lock.

        Cutting access resolves the open database's path, so the file system
        goes after it.
        """
        statements = compile_duckdb_sandbox(["/data/"], other_files=False)

        assert statements == (
            "SET autoinstall_known_extensions = false",
            "SET autoload_known_extensions = false",
            "SET allowed_directories = ['/data/']",
            "SET enable_external_access = false",
            "SET allow_persistent_secrets = false",
            "SET disabled_filesystems = 'LocalFileSystem'",
            "SET lock_configuration = true",
        )

    def test_it_holds_an_open_motherduck_connection_with_saas_mode(self) -> None:
        """Ensure the hold is MotherDuck's own switch, after the time zone, since it locks the configuration.

        The time zone is set for the database, so a second connection to a
        database that is still open reads in UTC too. MotherDuck's extension
        is asked to release the database as its last connection closes, so
        the next read opens it again.
        """
        assert compile_motherduck_hold() == (
            "SET GLOBAL TimeZone = 'UTC'",
            "SET GLOBAL motherduck_dbinstance_inactivity_ttl = '0s'",
            "SET motherduck_saas_mode = true",
        )

    def test_it_holds_a_motherduck_connection_with_duckdbs_own_settings_in_place_of_saas_mode(
        self,
    ) -> None:
        """Ensure the hold without SaaS mode disables DuckDB's file system on this machine, and allows no folder.

        SaaS mode fails once that file system is disabled, so the two do not
        combine. The time zone and the release come first here too, since
        the last statement locks the configuration.
        """
        assert compile_motherduck_hold(saas_mode=False) == (
            "SET GLOBAL TimeZone = 'UTC'",
            "SET GLOBAL motherduck_dbinstance_inactivity_ttl = '0s'",
            "SET autoinstall_known_extensions = false",
            "SET autoload_known_extensions = false",
            "SET allowed_directories = []",
            "SET enable_external_access = false",
            "SET allow_persistent_secrets = false",
            "SET disabled_filesystems = 'LocalFileSystem'",
            "SET lock_configuration = true",
        )

    def test_it_asks_duckdb_for_a_file_that_names_no_path(self) -> None:
        """Ensure the query that shows a disabled file system lists an empty pattern, so it reaches no file."""
        assert compile_duckdb_files_check() == "SELECT count(*) FROM glob('')"

    def test_it_reads_back_the_settings_that_hold_a_connection(self) -> None:
        """Ensure the check asks DuckDB for external access, the lock, the folders allowed, and the time zone."""
        assert compile_duckdb_access_check() == (
            "SELECT current_setting('enable_external_access'), "
            "current_setting('lock_configuration'), current_setting('allowed_directories'), "
            "current_setting('TimeZone')"
        )


class TestWhitespaceTrim:
    """Validate that `whitespace_mode` trims the characters Polars strips, in every dialect.

    A bare SQL `TRIM` removes only spaces on Snowflake, Databricks, and DuckDB,
    while Polars' `strip_chars` removes every Unicode whitespace character, so
    each dialect is handed the set explicitly.
    """

    def test_its_characters_are_the_ones_polars_strips(self) -> None:
        """Ensure the set is exactly what `strip_chars` removes on the installed Polars.

        The candidates are everything Python calls a space, plus the format
        characters that are often mistaken for one, which Polars keeps.
        """
        candidates = [
            *(chr(code) for code in range(0x110000) if chr(code).isspace()),
            "\u180e",
            "\u200b",
            "\ufeff",
        ]
        stripped = pl.Series([f"{char}a{char}" for char in candidates]).str.strip_chars()

        removed = [char for char, value in zip(candidates, stripped, strict=True) if value == "a"]

        assert "".join(removed) == _WHITESPACE_CHARACTERS

    @pytest.mark.parametrize(
        ("mode", "function"),
        [("left", "LTRIM"), ("right", "RTRIM"), ("both", "TRIM")],
    )
    @pytest.mark.parametrize(
        "dialect", [SQLDialect.SNOWFLAKE, SQLDialect.DUCKDB, SQLDialect.BIGQUERY]
    )
    def test_it_hands_the_characters_to_the_trim_function(
        self, dialect: SQLDialect, mode: str, function: str
    ) -> None:
        """Ensure `LTRIM`, `RTRIM`, and `TRIM` get the set as their second argument.

        The set is decoded with the dialect's own literal rules, so BigQuery's
        escaped line breaks count as the characters they stand for.
        """
        rule = DiffRule(column_names=["name"], whitespace_mode=mode)  # type: ignore[arg-type]
        compiler = SQLPushdownCompiler(dialect)

        sql = compiler._apply_whitespace("x", rule)  # pyright: ignore[reportPrivateUsage]

        prefix = f"{function}(x, "
        assert sql.startswith(prefix)
        characters, rest = _read_literal(sql[len(prefix) :], dialect)
        assert characters == _WHITESPACE_CHARACTERS
        assert rest == ")"

    @pytest.mark.parametrize(
        ("mode", "side"),
        [("left", "LEADING"), ("right", "TRAILING"), ("both", "BOTH")],
    )
    def test_it_names_the_side_on_databricks(self, mode: str, side: str) -> None:
        """Ensure Databricks gets the standard `TRIM(side chars FROM x)` form.

        Its two-argument `ltrim` and `rtrim` read their arguments in the
        opposite order and are deprecated, so the standard form is unambiguous.
        """
        rule = DiffRule(column_names=["name"], whitespace_mode=mode)  # type: ignore[arg-type]
        compiler = SQLPushdownCompiler(SQLDialect.DATABRICKS)

        sql = compiler._apply_whitespace("x", rule)  # pyright: ignore[reportPrivateUsage]

        prefix = f"TRIM({side} "
        assert sql.startswith(prefix)
        characters, rest = _read_literal(sql[len(prefix) :], SQLDialect.DATABRICKS)
        assert characters == _WHITESPACE_CHARACTERS
        assert rest == " FROM x)"

    @pytest.mark.parametrize("mode", [None, "none"])
    def test_it_leaves_the_value_alone_without_a_mode(self, mode: str | None) -> None:
        """Ensure an unset or `none` mode emits no trim at all."""
        rule = DiffRule(column_names=["name"], whitespace_mode=mode)  # type: ignore[arg-type]

        sql = _snowflake()._apply_whitespace("x", rule)  # pyright: ignore[reportPrivateUsage]

        assert sql == "x"


class TestRegexReplaceEveryMatch:
    """Validate that `regex_replace` replaces every match in every dialect, as Polars does."""

    def test_the_flag_table_covers_every_dialect(self) -> None:
        """Ensure a new dialect cannot be added without deciding its flags or its refusal."""
        flags, refusals = set(_REGEX_REPLACE_FLAGS), set(_REGEX_REPLACE_REFUSALS)

        assert flags | refusals == set(SQLDialect)
        assert flags & refusals == set()

    @pytest.mark.parametrize("dialect", sorted(_REGEX_REPLACE_REFUSALS), ids=lambda d: d.value)
    def test_a_dialect_without_regexp_replace_refuses_it(self, dialect: SQLDialect) -> None:
        """Ensure a rule the dialect cannot run is refused before any statement, with the reason."""
        rule = DiffRule(column_names=["code"], regex_replace={"-": ""})

        with pytest.raises(
            ConfigError, match=f"regex_replace cannot be pushed down to {dialect.value}"
        ):
            SQLPushdownCompiler(dialect).compile_column_predicate(rule, "code")

    @pytest.mark.parametrize(
        ("dialect", "expected"),
        [
            pytest.param(
                SQLDialect.SNOWFLAKE, "REGEXP_REPLACE(\"src\".\"phone\", '-', '')", id="snowflake"
            ),
            pytest.param(
                SQLDialect.DATABRICKS, "REGEXP_REPLACE(`src`.`phone`, '-', '')", id="databricks"
            ),
            pytest.param(
                SQLDialect.DUCKDB, "REGEXP_REPLACE(\"src\".\"phone\", '-', '', 'g')", id="duckdb"
            ),
            pytest.param(
                SQLDialect.REDSHIFT,
                "REGEXP_REPLACE(\"src\".\"phone\", '-', '', 1, 'p')",
                id="redshift",
            ),
        ],
    )
    def test_it_asks_for_a_global_replace_where_the_default_is_first_only(
        self, dialect: SQLDialect, expected: str
    ) -> None:
        """Ensure DuckDB gets `'g'`, and the dialects that already replace all get nothing."""
        rule = DiffRule(column_names=["phone"], regex_replace={"-": ""})

        sql = SQLPushdownCompiler(dialect).compile_column_predicate(rule, "phone")

        assert expected in sql


_BACKSLASH_REFERENCE_DIALECTS = [SQLDialect.SNOWFLAKE, SQLDialect.DUCKDB, SQLDialect.BIGQUERY]
r"""Dialects whose `REGEXP_REPLACE` reads a group reference as `\N`."""


class TestRegexShorthandClasses:
    r"""Validate that a class each engine reads its own way never reaches a statement.

    Polars reads `\w`, `\d`, `\s`, and `\b` over every script, so `ü` is a
    letter and a no-break space is a space. DuckDB reads them as ASCII, and
    every other engine by its own rules, so one rule would give two verdicts.
    """

    @pytest.mark.parametrize(
        ("pattern", "found", "written"),
        [
            pytest.param(r"\d+", r"\d", "[0-9]", id="digit"),
            pytest.param(r"\D", r"\D", "[^0-9]", id="not-a-digit"),
            pytest.param(r"^\w+@", r"\w", "[A-Za-z0-9_]", id="word"),
            pytest.param(r"[\W_]+", r"\W", "[^A-Za-z0-9_]", id="not-a-word-inside-a-class"),
            pytest.param(r"a\s*b", r"\s", r"[ \t\n\r\f\v]", id="space"),
            pytest.param(r"\S+$", r"\S", r"[^ \t\n\r\f\v]", id="not-a-space"),
            pytest.param(r"\\\d", r"\d", "[0-9]", id="after-an-escaped-backslash"),
        ],
    )
    @pytest.mark.parametrize(
        "dialect",
        [dialect for dialect in SQLDialect if dialect is not SQLDialect.TSQL],
        ids=str,
    )
    def test_a_shorthand_class_is_refused_with_the_class_to_write(
        self, dialect: SQLDialect, pattern: str, found: str, written: str
    ) -> None:
        """Ensure the error names the class found and the explicit one that reads alike."""
        rule = DiffRule(column_names=["name"], regex_replace={pattern: ""})

        with pytest.raises(ConfigError) as caught:
            SQLPushdownCompiler(dialect).compile_column_predicate(rule, "name")

        message = str(caught.value)
        assert message.startswith(f"regex_replace pattern {pattern!r} holds {found}, which")
        assert f"Write the characters out, as in {written}," in message
        assert message.endswith("or compare locally instead (pushdown: false).")

    @pytest.mark.parametrize("pattern", [r"\bcat", r"cat\B"])
    def test_a_word_boundary_is_refused_with_no_class_to_write(self, pattern: str) -> None:
        """Ensure a boundary, which no class stands for, names what to match instead."""
        rule = DiffRule(column_names=["name"], regex_replace={pattern: ""})

        with pytest.raises(ConfigError, match="Match the characters beside the word instead"):
            _duckdb().compile_column_predicate(rule, "name")

    @pytest.mark.parametrize(
        "pattern",
        [
            pytest.param(r"\\d", id="an-escaped-backslash-then-a-letter"),
            pytest.param(r"[ \t\n]+", id="escapes-that-name-one-character"),
            pytest.param(r"\$\.\(", id="escaped-punctuation"),
            pytest.param("[0-9]+", id="an-explicit-class"),
        ],
    )
    def test_any_other_escape_compiles(self, pattern: str) -> None:
        """Ensure only the classes are refused, and a backslash that escapes one character stays."""
        rule = DiffRule(column_names=["name"], regex_replace={pattern: ""})

        assert "regexp_replace" in _duckdb().compile_column_predicate(rule, "name").lower()

    def test_every_statement_that_rewrites_text_refuses_it(self) -> None:
        """Ensure the counts and the value map proposals refuse the class, as the comparison does."""
        rules = [DiffRule(column_names=["name"], regex_replace={r"\s+": " "}, cast_to="Int64")]
        types = {"id": pl.Int64(), "name": pl.String()}

        with pytest.raises(ConfigError, match="regex_replace pattern"):
            _duckdb().compile_unparsed_query("s", ["id"], rules, is_source=True, types=types)
        with pytest.raises(ConfigError, match="regex_replace pattern"):
            _duckdb().compile_duplicate_key_query(
                "s", ["name"], is_source=True, key_rules=rules, types=types
            )

    def test_sql_server_still_refuses_the_whole_rule_first(self) -> None:
        """Ensure a dialect with no `REGEXP_REPLACE` gives its own reason."""
        rule = DiffRule(column_names=["name"], regex_replace={r"\d": ""})

        with pytest.raises(ConfigError, match="regex_replace cannot be pushed down to tsql"):
            SQLPushdownCompiler(SQLDialect.TSQL).compile_column_predicate(rule, "name")


def _class_rule(pattern: str) -> DiffRule:
    """Build a rule around a pattern that Python's `re`, which the model checks it with, warns on.

    Python warns that `[[`, `&&`, `--`, and `~~` inside a class may come to
    mean what they already mean to Polars.
    """
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", FutureWarning)
        return DiffRule(column_names=["name"], regex_replace={pattern: ""})


_REGEX_DIALECTS = [dialect for dialect in SQLDialect if dialect is not SQLDialect.TSQL]
"""The dialects that take `regex_replace` at all."""


class TestRegexClassSyntax:
    """Validate that what Polars reads as a set inside a class never reaches a database that does not.

    Polars reads `[[:alpha:]]` as the ASCII letters. Postgres reads it by the
    database's locale, so it removed the `ü` of `Müller` where a local run
    keeps it. Polars also reads a class inside a class as a set of its own,
    and `&&`, `--`, and `~~` as operations on two sets, where DuckDB and
    Postgres read the characters. One rule gave two verdicts.
    """

    @pytest.mark.parametrize(
        ("pattern", "found", "written"),
        [
            pytest.param("[[:alpha:]]+", "[:alpha:]", "[A-Za-z]", id="letters"),
            pytest.param("[^[:alnum:]_]", "[:alnum:]", "[0-9A-Za-z]", id="in-a-negated-class"),
            pytest.param("[[:^digit:]]", "[:^digit:]", "[^0-9]", id="negated-by-name"),
            pytest.param("[a-f[:space:]]", "[:space:]", r"[ \t\n\r\f\v]", id="after-a-range"),
            pytest.param("[][:upper:]]", "[:upper:]", "[A-Z]", id="after-a-bracket-that-is-text"),
            pytest.param(r"x[\][:punct:]]", "[:punct:]", r"[!-/:-@\[-`{-~]", id="after-an-escape"),
        ],
    )
    @pytest.mark.parametrize(
        "dialect",
        [dialect for dialect in _REGEX_DIALECTS if dialect is not SQLDialect.DUCKDB],
        ids=str,
    )
    def test_a_named_class_is_refused_with_the_characters_to_write(
        self, dialect: SQLDialect, pattern: str, found: str, written: str
    ) -> None:
        """Ensure the error names the class found and the explicit one that reads alike."""
        with pytest.raises(ConfigError) as caught:
            SQLPushdownCompiler(dialect).compile_column_predicate(_class_rule(pattern), "name")

        message = str(caught.value)
        assert message.startswith(f"regex_replace pattern {pattern!r} holds {found}, which")
        assert f"Write the characters out, as in {written}," in message
        assert message.endswith("or compare locally instead (pushdown: false).")

    @pytest.mark.parametrize("name", sorted(_NAMED_CLASSES))
    def test_duckdb_takes_a_named_class_as_written(self, name: str) -> None:
        """Ensure DuckDB, which reads each name over ASCII as Polars does, gets the pattern."""
        pattern = f"[^[:{name}:]x]+"

        sql = _duckdb().compile_column_predicate(_class_rule(pattern), "name")

        assert f", '{pattern}', '', 'g')" in sql

    @pytest.mark.parametrize(
        ("pattern", "found"),
        [
            pytest.param("[a[bc]]", "a class inside a class", id="nested"),
            pytest.param("[a-z&&[^aeiou]]", "'&&' inside a class", id="intersection"),
            pytest.param("[a-z--b]", "'--' inside a class", id="difference"),
            pytest.param("[a~~b]", "'~~' inside a class", id="symmetric-difference"),
            pytest.param(
                "[[:letters:]]", "a class inside a class", id="a-name-polars-does-not-know"
            ),
        ],
    )
    @pytest.mark.parametrize("dialect", _REGEX_DIALECTS, ids=str)
    def test_a_set_inside_a_class_is_refused_everywhere(
        self, dialect: SQLDialect, pattern: str, found: str
    ) -> None:
        """Ensure a nested class and each set operator stop every dialect, DuckDB included."""
        with pytest.raises(ConfigError) as caught:
            SQLPushdownCompiler(dialect).compile_column_predicate(_class_rule(pattern), "name")

        message = str(caught.value)
        assert message.startswith(f"regex_replace pattern {pattern!r} holds {found}, which")
        assert "with a backslash before" in message
        assert message.endswith("or compare locally instead (pushdown: false).")

    def test_duckdb_reads_past_a_named_class_to_a_set(self) -> None:
        """Ensure a named class DuckDB takes does not end the check of the class it sits in."""
        with pytest.raises(ConfigError, match="holds a class inside a class, which"):
            _duckdb().compile_column_predicate(_class_rule("[[:alpha:][.a.]]"), "name")

    @pytest.mark.parametrize(
        "pattern",
        [
            pytest.param(r"[\[\]]", id="escaped-brackets"),
            pytest.param(r"[a\-\-b\&\&c\~\~]", id="escaped-operators"),
            pytest.param("[]a]", id="a-bracket-that-opens-a-class"),
            pytest.param("[^]a]", id="a-bracket-after-a-caret"),
            pytest.param("[a-]&&[b~]~~--", id="operators-outside-a-class"),
            pytest.param(r"\[[a]", id="an-escaped-bracket-before-a-class"),
            pytest.param("[a&b-c~d]", id="single-characters"),
        ],
    )
    @pytest.mark.parametrize("dialect", [SQLDialect.DUCKDB, SQLDialect.POSTGRES], ids=str)
    def test_a_class_of_plain_characters_compiles(self, dialect: SQLDialect, pattern: str) -> None:
        """Ensure only a set inside a class is refused, and each character that stands for itself stays."""
        sql = SQLPushdownCompiler(dialect).compile_column_predicate(_class_rule(pattern), "name")

        assert "regexp_replace" in sql.lower()

    def test_every_named_class_has_the_characters_polars_reads(self) -> None:
        """Ensure the class each error names removes what the name removes, over ASCII and past it."""
        text = "".join(chr(code) for code in range(1, 128)) + "üÉ\u00a0\u0663\uff11ß\u3000"
        frame = pl.DataFrame({"text": [text]})

        for name, characters in _NAMED_CLASSES.items():
            named = frame.select(pl.col("text").str.replace_all(f"[[:{name}:]]", "")).item()
            written = frame.select(pl.col("text").str.replace_all(f"[{characters}]", "")).item()
            assert written == named, name


class TestPostgresDot:
    """Validate that `.` stops at a line break in Postgres, as it does in a local run.

    Postgres reads `.` as any character, a line break included, where Polars
    leaves the line break out. `^.*$` then emptied a value of two lines that a
    local run keeps, so one rule gave two verdicts.
    """

    @pytest.mark.parametrize(
        ("pattern", "written"),
        [
            pytest.param("^.*$", r"^[^\n]*$", id="a-dot"),
            pytest.param("a.b.c", r"a[^\n]b[^\n]c", id="every-dot"),
            pytest.param(r"a\.b", r"a\.b", id="an-escaped-dot-stays"),
            pytest.param("[.]x.", r"[.]x[^\n]", id="a-dot-in-a-class-stays"),
            pytest.param("[^.]+.", r"[^.]+[^\n]", id="a-dot-in-a-negated-class-stays"),
            pytest.param("[].].", r"[].][^\n]", id="a-bracket-that-opens-a-class-is-text"),
            pytest.param("[^].].", r"[^].][^\n]", id="a-bracket-after-a-caret-is-text"),
            pytest.param("[[:alpha:].].", r"[[:alpha:].][^\n]", id="a-named-class-inside"),
            pytest.param("[[:.]x.", r"[[:.]x[^\n]", id="a-named-class-left-open"),
            pytest.param(r"[\].].", r"[\].][^\n]", id="an-escaped-bracket-in-a-class"),
            pytest.param("(?s)a.b", "(?s)a.b", id="the-flag-that-lets-a-dot-cross-lines"),
            pytest.param("(?is)a.b", "(?is)a.b", id="that-flag-among-others"),
            pytest.param("(?i)a.b", r"(?i)a[^\n]b", id="another-flag"),
            pytest.param("(?:a.)s.", r"(?:a[^\n])s[^\n]", id="a-group-that-sets-no-flag"),
            pytest.param(r"\(?s.", r"\(?s[^\n]", id="an-escaped-parenthesis"),
        ],
    )
    def test_a_dot_outside_a_class_leaves_out_the_line_break(
        self, pattern: str, written: str
    ) -> None:
        r"""Ensure each `.` that Polars reads as any character is written as `[^\n]`."""
        assert _dot_within_a_line(pattern) == written

    def test_postgres_writes_the_pattern_that_way(self) -> None:
        """Ensure the statement holds the rewritten pattern, as a literal Postgres reads as is."""
        rule = DiffRule(column_names=["note"], regex_replace={"^.*$": ""})

        sql = SQLPushdownCompiler(SQLDialect.POSTGRES).compile_column_predicate(rule, "note")

        assert r""", '^[^\n]*$', '', 'g')""" in sql

    @pytest.mark.parametrize(
        "dialect",
        [
            dialect
            for dialect in SQLDialect
            if dialect not in {SQLDialect.POSTGRES, SQLDialect.TSQL}
        ],
        ids=str,
    )
    def test_the_other_dialects_keep_the_pattern(self, dialect: SQLDialect) -> None:
        """Ensure only Postgres, whose `.` crosses lines, has its pattern rewritten."""
        rule = DiffRule(column_names=["note"], regex_replace={"a.b": ""})

        sql = SQLPushdownCompiler(dialect).compile_column_predicate(rule, "note")

        assert "'a.b'" in sql


class TestRegexReplacementReferences:
    r"""Validate that replacements are written the way each warehouse reads them.

    Polars reads `$1`, `${1}`, and `$0` as group references, `$$` as a dollar
    sign, and a backslash as plain text. Snowflake, BigQuery, DuckDB, and
    Postgres write a reference as `\1` and read `$` as plain text, though
    Postgres writes the whole match as `\&`; Databricks follows Java, where
    `$1` is a reference and a backslash escapes the next character.
    """

    @pytest.mark.parametrize(
        ("replacement", "backslash_form", "postgres_form", "databricks_form"),
        [
            pytest.param("$2$1", r"\2\1", r"\2\1", "$2$1", id="numbered"),
            pytest.param("${1}0", r"\10", r"\10", r"$1\0", id="braced-before-a-digit"),
            pytest.param("$0", r"\0", r"\&", "$0", id="whole-match"),
            pytest.param("$01", r"\1", r"\1", "$1", id="leading-zero"),
            pytest.param("$$5", "$5", "$5", r"\$5", id="escaped-dollar"),
            pytest.param("$!", "$!", "$!", r"\$!", id="dollar-before-punctuation"),
            pytest.param("x$", "x$", "x$", r"x\$", id="trailing-dollar"),
            pytest.param("${1", "${1", "${1", r"\${1", id="unclosed-brace"),
            pytest.param(r"a\b", r"a\\b", r"a\\b", r"a\\b", id="backslash"),
        ],
    )
    def test_it_rewrites_a_polars_replacement_for_each_dialect(
        self, replacement: str, backslash_form: str, postgres_form: str, databricks_form: str
    ) -> None:
        r"""Ensure each dialect's regex engine reads what Polars reads.

        Postgres reads `\0` as plain text, so it is the one dialect whose
        whole-match reference differs from its numbered ones.
        """
        for dialect in _BACKSLASH_REFERENCE_DIALECTS:
            compiler = SQLPushdownCompiler(dialect)
            written = compiler._regex_replacement("(a)(b)", replacement)  # pyright: ignore[reportPrivateUsage]
            assert written == backslash_form, dialect

        postgres = SQLPushdownCompiler(SQLDialect.POSTGRES)
        written = postgres._regex_replacement("(a)(b)", replacement)  # pyright: ignore[reportPrivateUsage]
        assert written == postgres_form

        databricks = SQLPushdownCompiler(SQLDialect.DATABRICKS)
        written = databricks._regex_replacement("(a)(b)", replacement)  # pyright: ignore[reportPrivateUsage]
        assert written == databricks_form

    @pytest.mark.parametrize(
        "replacement",
        [
            pytest.param("$first", id="named"),
            pytest.param("${first}", id="braced-name"),
            pytest.param("$1a", id="number-run-into-text"),
            pytest.param("$_", id="underscore"),
            pytest.param("${}", id="empty-braces"),
        ],
    )
    @pytest.mark.parametrize("dialect", list(SQLDialect))
    def test_it_refuses_a_reference_by_name(self, dialect: SQLDialect, replacement: str) -> None:
        """Ensure a named reference fails loudly rather than reading as text.

        No warehouse refers to a group by name in a replacement. Polars reads
        `$1a` as the group named `1a`, so it is refused too, with the braced
        spelling as the fix.
        """
        compiler = SQLPushdownCompiler(dialect)

        with pytest.raises(ConfigError, match=r"refers to a group by name.*\$\{1\}a"):
            compiler._regex_replacement("(?P<first>a)", replacement)  # pyright: ignore[reportPrivateUsage]

    @pytest.mark.parametrize("replacement", ["$10", "${12}"])
    @pytest.mark.parametrize("dialect", list(SQLDialect))
    def test_it_refuses_a_group_above_nine(self, dialect: SQLDialect, replacement: str) -> None:
        """Ensure a two-digit reference is refused, since warehouses read one digit."""
        compiler = SQLPushdownCompiler(dialect)

        with pytest.raises(ConfigError, match="groups 0 through 9"):
            compiler._regex_replacement("(a)", replacement)  # pyright: ignore[reportPrivateUsage]

    @pytest.mark.parametrize(
        "dialect", sorted(set(_REGEX_REPLACE_FLAGS) - set(_PLAIN_REPLACEMENTS))
    )
    def test_it_quotes_the_rewritten_replacement_as_a_literal(self, dialect: SQLDialect) -> None:
        """Ensure the rewritten replacement reaches `REGEXP_REPLACE` intact.

        The reference lexer decodes the third argument with the dialect's own
        literal rules, so a backslash doubled for the literal is undone first.
        """
        compiler = SQLPushdownCompiler(dialect)
        rule = DiffRule(column_names=["phone"], regex_replace={r"([0-9]{3})\.([0-9]{4})": "$1$2"})

        sql = compiler._apply_regex_replace("x", rule)  # pyright: ignore[reportPrivateUsage]

        pattern = compiler._literal(r"([0-9]{3})\.([0-9]{4})")  # pyright: ignore[reportPrivateUsage]
        prefix = f"REGEXP_REPLACE(x, {pattern}, "
        assert sql.startswith(prefix)
        replacement, rest = _read_literal(sql[len(prefix) :], dialect)
        expected = "$1$2" if dialect is SQLDialect.DATABRICKS else r"\1\2"
        assert replacement == expected
        assert rest == f"{_REGEX_REPLACE_FLAGS[dialect]})"

    @pytest.mark.parametrize(
        "replacement",
        [
            pytest.param("$1", id="numbered"),
            pytest.param("${1}x", id="braced"),
            pytest.param("$$", id="escaped-dollar"),
            pytest.param("x$", id="trailing-dollar"),
            pytest.param(r"a\b", id="backslash"),
        ],
    )
    @pytest.mark.parametrize("dialect", sorted(_PLAIN_REPLACEMENTS), ids=lambda d: d.value)
    def test_a_dialect_that_takes_plain_text_refuses_anything_else(
        self, dialect: SQLDialect, replacement: str
    ) -> None:
        """Ensure a replacement whose meaning the dialect does not document is never guessed."""
        rule = DiffRule(column_names=["code"], regex_replace={"(a)": replacement})

        with pytest.raises(ConfigError, match="documents no way to refer to a group"):
            SQLPushdownCompiler(dialect).compile_column_predicate(rule, "code")

    @pytest.mark.parametrize("dialect", sorted(_PLAIN_REPLACEMENTS), ids=lambda d: d.value)
    def test_a_dialect_that_takes_plain_text_writes_it_as_a_literal(
        self, dialect: SQLDialect
    ) -> None:
        """Ensure plain text, an apostrophe included, reaches the replacement intact."""
        compiler = SQLPushdownCompiler(dialect)
        rule = DiffRule(column_names=["code"], regex_replace={"-": "O'B"})

        sql = compiler._apply_regex_replace("x", rule)  # pyright: ignore[reportPrivateUsage]

        replacement, rest = _read_literal(sql[len("REGEXP_REPLACE(x, '-', ") :], dialect)
        assert replacement == "O'B"
        assert rest == f"{_REGEX_REPLACE_FLAGS[dialect]})"


class TestWideIntegerTolerances:
    """Validate that integer tolerance operands are widened before they are subtracted."""

    def test_the_wide_type_table_covers_every_dialect(self) -> None:
        """Ensure a new dialect cannot be added without a type wide enough to subtract in."""
        assert set(_WIDE_INTEGER_TYPES) == set(SQLDialect)

    @pytest.mark.parametrize(
        ("dialect", "cast"),
        [
            pytest.param(
                SQLDialect.SNOWFLAKE, 'CAST("src"."qty" AS NUMBER(38, 0))', id="snowflake"
            ),
            pytest.param(
                SQLDialect.DATABRICKS, "CAST(`src`.`qty` AS DECIMAL(38, 0))", id="databricks"
            ),
            pytest.param(SQLDialect.DUCKDB, 'CAST("src"."qty" AS DECIMAL(38, 0))', id="duckdb"),
        ],
    )
    def test_it_widens_the_named_columns_in_both_statements(
        self, dialect: SQLDialect, cast: str
    ) -> None:
        """Ensure the join query and the tally both measure in the wide type, with no guard."""
        compiler = SQLPushdownCompiler(dialect)
        rules = [
            DiffRule(column_names=["qty"], absolute_tolerance=1.0),
            DiffRule(column_names=["price"], absolute_tolerance=1.0),
        ]
        wide = frozenset({"qty"})

        query = compiler.compile_query("s", "t", ["id"], rules, wide_integers=wide)
        tally = compiler.compile_column_mismatch_query("s", "t", ["id"], rules, wide_integers=wide)

        for sql in (query, tally):
            assert sql is not None
            assert f"ABS({cast.replace('src', 'tgt')} - {cast})" in sql
            assert sql.count("ABS(") == 5

    def test_it_leaves_unnamed_columns_alone(self) -> None:
        """Ensure no cast appears unless the engine asked for one."""
        rule = DiffRule(column_names=["qty"], absolute_tolerance=1.0)

        sql = _duckdb().compile_query("s", "t", ["id"], [rule])

        assert "DECIMAL(38, 0)" not in sql


class TestIntegerAgainstFloat:
    """Validate that an integer meets a float as an integer, never as the float it rounds to."""

    _TYPES = ({"id": pl.Int64(), "n": pl.Int64()}, {"id": pl.Int64(), "n": pl.Float64()})

    @pytest.mark.parametrize(
        ("dialect", "bigint", "double", "source", "target"),
        [
            pytest.param(
                SQLDialect.SNOWFLAKE, "BIGINT", "FLOAT", '"src"."n"', '"tgt"."n"', id="snowflake"
            ),
            pytest.param(
                SQLDialect.DATABRICKS, "BIGINT", "DOUBLE", "`src`.`n`", "`tgt`.`n`", id="databricks"
            ),
            pytest.param(
                SQLDialect.BIGQUERY, "INT64", "FLOAT64", "`src`.`n`", "`tgt`.`n`", id="bigquery"
            ),
            pytest.param(
                SQLDialect.POSTGRES,
                "BIGINT",
                "DOUBLE PRECISION",
                '"src"."n"',
                '"tgt"."n"',
                id="postgres",
            ),
            pytest.param(
                SQLDialect.DUCKDB, "BIGINT", "DOUBLE", '"src"."n"', '"tgt"."n"', id="duckdb"
            ),
            pytest.param(SQLDialect.TSQL, "BIGINT", "FLOAT", "[src].[n]", "[tgt].[n]", id="tsql"),
            pytest.param(
                SQLDialect.REDSHIFT,
                "BIGINT",
                "DOUBLE PRECISION",
                '"src"."n"',
                '"tgt"."n"',
                id="redshift",
            ),
        ],
    )
    def test_the_float_is_compared_as_a_bigint_once_it_is_in_range(
        self, dialect: SQLDialect, bigint: str, double: str, source: str, target: str
    ) -> None:
        """Ensure every dialect guards the cast by range, and holds the float to its round trip."""
        source_types, target_types = self._TYPES
        whole = (
            f"CAST(CASE WHEN {target} >= -9.223372036854776e+18 AND "
            f"{target} < 9.223372036854776e+18 THEN {target} END AS {bigint})"
        )

        sql = SQLPushdownCompiler(dialect).compile_query(
            "s",
            "t",
            ["id"],
            [DiffRule(column_names=["n"])],
            source_types=source_types,
            target_types=target_types,
        )

        assert f"(CAST({whole} AS {double}) = {target} AND {whole} = {source})" in sql
        assert f"{source} = {target}" not in sql

    def test_the_cast_keywords_cover_every_dialect(self) -> None:
        """Ensure the dialects above are all of them, so a new one gets its line."""
        assert {
            SQLDialect.SNOWFLAKE,
            SQLDialect.DATABRICKS,
            SQLDialect.BIGQUERY,
            SQLDialect.POSTGRES,
            SQLDialect.DUCKDB,
            SQLDialect.TSQL,
            SQLDialect.REDSHIFT,
        } == set(SQLDialect)

    def test_a_float_source_is_the_side_that_is_cast(self) -> None:
        """Ensure the float is found on whichever side holds it."""
        target_types, source_types = self._TYPES

        sql = _duckdb().compile_column_predicate(
            DiffRule(column_names=["n"]),
            "n",
            source_dtype=source_types["n"],
            target_dtype=target_types["n"],
        )

        assert sql.endswith('END AS BIGINT) = "tgt"."n")')
        assert 'THEN "src"."n" END' in sql

    def test_two_nulls_still_meet_under_null_equality(self) -> None:
        """Ensure `treat_null_as_equal` keeps its own clause beside the exact comparison."""
        source_types, target_types = self._TYPES

        sql = _duckdb().compile_column_predicate(
            DiffRule(column_names=["n"], treat_null_as_equal=True),
            "n",
            source_dtype=source_types["n"],
            target_dtype=target_types["n"],
        )

        assert sql.startswith('("src"."n" IS NULL AND "tgt"."n" IS NULL) OR ((CAST(CAST(CASE')

    @pytest.mark.parametrize(
        "target",
        [
            pytest.param(pl.Float64(), id="against-a-float"),
            pytest.param(pl.Decimal(10, 2), id="against-a-decimal"),
            pytest.param(None, id="against-an-unprobed-type"),
        ],
    )
    def test_an_integer_source_is_measured_as_a_float_under_a_tolerance(
        self, target: pl.DataType | None
    ) -> None:
        """Ensure no `ABS` reads the integer itself, which overflows at the type's least value."""
        sql = _duckdb().compile_column_predicate(
            DiffRule(column_names=["n"], relative_tolerance=0.1),
            "n",
            source_dtype=pl.Int8(),
            target_dtype=target,
        )

        assert '(0.1 * ABS(CAST("src"."n" AS DOUBLE)))' in sql
        assert 'ABS("src"."n")' not in sql

    def test_a_float_source_is_measured_as_it_is(self) -> None:
        """Ensure only an integer source is cast, so a decimal still subtracts exactly."""
        sql = _duckdb().compile_column_predicate(
            DiffRule(column_names=["n"], relative_tolerance=0.1),
            "n",
            source_dtype=pl.Float64(),
            target_dtype=pl.Int8(),
        )

        assert '(0.1 * ABS("src"."n"))' in sql

    @pytest.mark.parametrize(
        ("rule", "source", "target"),
        [
            pytest.param(
                DiffRule(column_names=["n"], absolute_tolerance=0.5),
                pl.Int64(),
                pl.Float64(),
                id="tolerance",
            ),
            pytest.param(
                DiffRule(column_names=["n"], cast_to="Float64"),
                pl.Int64(),
                pl.Float64(),
                id="cast",
            ),
            pytest.param(
                DiffRule(column_names=["n"], pad_zeros=3), pl.Int64(), pl.Float64(), id="padded"
            ),
            pytest.param(DiffRule(column_names=["n"]), pl.Int32(), pl.Float64(), id="held"),
            pytest.param(
                DiffRule(column_names=["n"]), pl.Decimal(10, 2), pl.Float64(), id="decimal"
            ),
            pytest.param(DiffRule(column_names=["n"]), pl.Int64(), None, id="unprobed"),
        ],
    )
    def test_any_other_pair_keeps_its_own_comparison(
        self, rule: DiffRule, source: pl.DataType, target: pl.DataType | None
    ) -> None:
        """Ensure a tolerance, a rule that retypes both sides, and a pair `=` compares exactly stay as they were."""
        sql = _duckdb().compile_column_predicate(
            rule, "n", source_dtype=source, target_dtype=target
        )

        assert "CASE WHEN" not in sql.replace("CASE WHEN LENGTH", "")


class TestStrictTypeDrift:
    """Validate that a column whose types differ under `strict_types` never matches."""

    @pytest.mark.parametrize(
        ("treat_null", "predicate"),
        [
            pytest.param(None, "COALESCE(FALSE, FALSE)", id="mismatch"),
            pytest.param(
                True,
                'COALESCE(("src"."qty" IS NULL AND "tgt"."qty" IS NULL), FALSE)',
                id="nulls-still-meet",
            ),
        ],
    )
    def test_it_replaces_the_comparison_in_both_statements(
        self, treat_null: bool | None, predicate: str
    ) -> None:
        """Ensure no value comparison, and so no cross-type cast, reaches the warehouse."""
        rules = [
            DiffRule(column_names=["qty"], absolute_tolerance=1.0, treat_null_as_equal=treat_null),
            DiffRule(column_names=["name"]),
        ]
        drift = frozenset({"qty"})

        query = _duckdb().compile_query("s", "t", ["id"], rules, type_drift=drift)
        tally = _duckdb().compile_column_mismatch_query("s", "t", ["id"], rules, type_drift=drift)

        for sql in (query, tally):
            assert sql is not None
            assert predicate in sql
            assert 'ABS("tgt"."qty"' not in sql
            assert '"src"."name" = "tgt"."name"' in sql


class TestDatabaseProbe:
    """Validate the zero-row statement `veridelta validate --schemas` reads a table's schema with."""

    @pytest.mark.parametrize(
        ("scheme", "expected"),
        [
            pytest.param(
                "postgresql", 'SELECT * FROM "sales"."orders" WHERE 1 = 0', id="postgresql"
            ),
            pytest.param("mysql", "SELECT * FROM `sales`.`orders` WHERE 1 = 0", id="mysql"),
            pytest.param("mssql", "SELECT * FROM [sales].[orders] WHERE 1 = 0", id="mssql"),
        ],
    )
    def test_it_selects_no_rows_from_the_quoted_table(self, scheme: str, expected: str) -> None:
        """Ensure the probe is the table read with a filter no row passes."""
        assert compile_database_probe(scheme, "sales.orders") == expected

    def test_it_refuses_a_scheme_it_cannot_quote(self) -> None:
        """Ensure the probe fails exactly as the read would."""
        with pytest.raises(ConfigError, match="'trino' is not one"):
            compile_database_probe("trino", "orders")


class TestPostgresDeclaredNumerics:
    """Validate the statements that read a Postgres `numeric` at its declared scale."""

    def test_it_asks_the_catalog_for_every_column_in_table_order(self) -> None:
        """Ensure the relation reaches `regclass` quoted as the table read quotes it."""
        assert compile_postgres_columns_query("public.Orders") == (
            "SELECT attname, atttypmod, atttypid = 'numeric'::regtype AS is_numeric "
            'FROM pg_attribute WHERE attrelid = \'"public"."Orders"\'::regclass '
            "AND attnum > 0 AND NOT attisdropped ORDER BY attnum"
        )

    def test_it_fails_closed_on_a_catalog_table_outside_the_allowlist(self) -> None:
        """Ensure no table name can close the literal `regclass` reads."""
        with pytest.raises(ConnectorError, match="not a valid unquoted identifier"):
            compile_postgres_columns_query("orders'::regclass; DROP TABLE orders; --")

    def test_it_reads_the_chosen_columns_as_text(self) -> None:
        """Ensure every column is read in table order, the declared ones cast to text."""
        sql = compile_postgres_text_select(
            "public.orders", ["id", "amount", "rate"], {"amount", "rate"}
        )

        assert sql == (
            'SELECT "id", CAST("amount" AS TEXT) AS "amount", CAST("rate" AS TEXT) AS "rate" '
            'FROM "public"."orders"'
        )

    def test_it_doubles_a_quote_inside_a_catalog_column_name(self) -> None:
        """Ensure a column name from the catalog stays one quoted identifier."""
        sql = compile_postgres_text_select("orders", ['say "hi"', "n"], {'say "hi"'})

        assert sql == 'SELECT CAST("say ""hi""" AS TEXT) AS "say ""hi""", "n" FROM "orders"'

    def test_it_probes_with_the_same_columns_and_no_rows(self) -> None:
        """Ensure `validate --schemas` sees the types the read produces."""
        sql = compile_postgres_text_select("orders", ["amount"], {"amount"}, probe=True)

        assert sql == 'SELECT CAST("amount" AS TEXT) AS "amount" FROM "orders" WHERE 1 = 0'


class TestSqlServerUtcSelect:
    """Validate the statement that reads a SQL Server `DATETIMEOFFSET` at offset zero."""

    def test_it_switches_the_chosen_columns_to_offset_zero(self) -> None:
        """Ensure every column is read in table order, the chosen ones moved to `+00:00`."""
        sql = compile_mssql_utc_select("sales.dbo.orders", ["id", "placed", "seen"], {"placed"})

        assert sql == (
            "SELECT [id], SWITCHOFFSET([placed], '+00:00') AS [placed], [seen] "
            "FROM [sales].[dbo].[orders]"
        )

    def test_it_doubles_a_bracket_inside_a_column_name(self) -> None:
        """Ensure a column name from the server stays one bracketed identifier."""
        sql = compile_mssql_utc_select("orders", ["at] UTC", "n"], {"at] UTC"})

        assert sql == "SELECT SWITCHOFFSET([at]] UTC], '+00:00') AS [at]] UTC], [n] FROM [orders]"

    def test_it_fails_closed_on_a_table_outside_the_allowlist(self) -> None:
        """Ensure the table name is checked as every database read checks it."""
        with pytest.raises(ConnectorError, match="not a valid unquoted identifier"):
            compile_mssql_utc_select("orders]; DROP TABLE orders; --", ["id"], set())


_VALUE_MAP_RULES = [
    DiffRule(column_names=["gender"]),
    DiffRule(column_names=["legacy_status"], rename_to="status", value_map={"A": "O'Brien"}),
]
"""Two candidate columns: one plain, one renamed with a map whose output needs escaping."""


class TestValueMapQuery:
    """Validate the single statement that counts value map evidence in a warehouse."""

    def test_it_counts_every_candidate_in_one_statement(self) -> None:
        """Ensure one joined CTE feeds an integer-labeled branch per column."""
        sql = _duckdb().compile_value_map_query("s", "t", ["id"], _VALUE_MAP_RULES, min_support=5)

        assert sql is not None
        assert sql.count("UNION ALL") == 1
        assert '"_veridelta_joined" AS (SELECT' in sql
        assert 'INNER JOIN "_tgt_normalized" AS "tgt" ON "src"."id" = "tgt"."id"' in sql
        assert f'SELECT 0 AS "{VALUE_MAP_COLUMN_ALIAS}"' in sql
        assert f'SELECT 1 AS "{VALUE_MAP_COLUMN_ALIAS}"' in sql
        # No column name ever becomes a string literal.
        assert "'gender'" not in sql
        assert "'status'" not in sql

    def test_it_keeps_only_pairs_that_can_qualify(self) -> None:
        """Ensure the exact predicates run in SQL, and the confidence floor does not."""
        sql = _duckdb().compile_value_map_query("s", "t", ["id"], _VALUE_MAP_RULES, min_support=5)

        assert sql is not None
        assert (
            f'("{VALUE_MAP_TARGET_ALIAS}" COLLATE C) <> ("{VALUE_MAP_SOURCE_ALIAS}" COLLATE C)'
            in sql
        )
        assert f'"{VALUE_MAP_AGREEING_ALIAS}" >= 5' in sql
        assert f'2 * "{VALUE_MAP_AGREEING_ALIAS}" > "{VALUE_MAP_ROWS_ALIAS}"' in sql
        assert "0.95" not in sql
        assert "ORDER BY" not in sql

    def test_it_counts_in_sixty_four_bit_integers(self) -> None:
        """Ensure counts arrive as Int64, not as a warehouse's wide decimal."""
        sql = _snowflake().compile_value_map_query(
            "s", "t", ["ID"], [DiffRule(column_names=["GENDER"])], min_support=5
        )

        assert sql is not None
        assert f'CAST("{VALUE_MAP_ROWS_ALIAS}" AS BIGINT)' in sql
        assert f'CAST("{VALUE_MAP_AGREEING_ALIAS}" AS BIGINT)' in sql

    def test_it_leaves_out_rows_an_existing_map_already_translates(self) -> None:
        """Ensure the map's outputs are excluded as escaped literals, and only where a map exists."""
        sql = _databricks().compile_value_map_query(
            "s", "t", ["id"], _VALUE_MAP_RULES, min_support=5
        )

        assert sql is not None
        assert sql.count("NOT IN") == 1
        literal, rest = _read_literal(
            sql[sql.index("NOT IN (") + len("NOT IN (") :], SQLDialect.DATABRICKS
        )
        assert literal == "O'Brien"
        assert rest.startswith(")")

    def test_it_compiles_nothing_without_candidates(self) -> None:
        """Ensure no statement is sent when no column can take a map."""
        assert _duckdb().compile_value_map_query("s", "t", ["id"], [], min_support=5) is None

    @pytest.mark.parametrize(
        ("compiler", "bucket"),
        [
            pytest.param(
                _snowflake(),
                'MOD(MOD(HASH("src"."id", "src"."region"), 1000000) + 1000000, 1000000)',
                id="snowflake",
            ),
            pytest.param(
                _databricks(),
                "pmod(xxhash64(`src`.`id`, `src`.`region`), 1000000)",
                id="databricks",
            ),
            pytest.param(_duckdb(), 'hash("src"."id", "src"."region") % 1000000', id="duckdb"),
        ],
    )
    def test_it_samples_by_a_hash_of_the_normalized_keys(
        self, compiler: SQLPushdownCompiler, bucket: str
    ) -> None:
        """Ensure a sample keeps a key's rows together, picked in the joined CTE."""
        sql = compiler.compile_value_map_query(
            "s",
            "t",
            ["id", "region"],
            [DiffRule(column_names=["gender"])],
            min_support=5,
            sample_fraction=0.25,
        )

        assert sql is not None
        assert f"WHERE {bucket} < 250000" in sql

    def test_it_reads_every_row_unless_sampling(self) -> None:
        """Ensure a full read carries no hash filter."""
        sql = _duckdb().compile_value_map_query("s", "t", ["id"], _VALUE_MAP_RULES, min_support=5)

        assert sql is not None
        assert "hash(" not in sql

    def test_the_hash_table_covers_every_dialect(self) -> None:
        """Ensure a new dialect cannot be added without deciding how it samples."""
        assert set(_SAMPLE_HASH_FUNCTIONS) == set(SQLDialect)
        assert SAMPLE_BUCKETS == 1_000_000

    @pytest.mark.parametrize(
        "support",
        [
            pytest.param(True, id="bool"),
            pytest.param(5.0, id="float"),
            pytest.param("5", id="text"),
        ],
    )
    def test_it_renders_only_real_integers(self, support: object) -> None:
        """Ensure a threshold reaches SQL only as an `int`, never as whatever `repr` gives."""
        with pytest.raises(ConnectorError, match="SQL integer"):
            _duckdb().compile_value_map_query(
                "s",
                "t",
                ["id"],
                _VALUE_MAP_RULES,
                min_support=support,  # type: ignore[arg-type]
            )


class TestExactTextInDuckDBAndPostgres:
    """Validate that DuckDB and Postgres compare text character for character.

    A DuckDB column can be `COLLATE NOCASE`, and a Postgres column can be
    `citext`, `character(n)`, or under a collation that calls `"a"` and `"A"`
    equal, so plain `=` would pass text a local run reports.
    """

    _TYPES: dict[str, pl.DataType] = {  # noqa: RUF012
        "code": pl.String(),
        "name": pl.String(),
        "n": pl.Int64(),
    }

    @pytest.mark.parametrize(
        ("dialect", "collation"),
        [
            pytest.param(SQLDialect.DUCKDB, "COLLATE C", id="duckdb"),
            pytest.param(SQLDialect.POSTGRES, 'COLLATE "C"', id="postgres"),
        ],
    )
    def test_text_columns_and_keys_compare_under_a_byte_collation(
        self, dialect: SQLDialect, collation: str
    ) -> None:
        """Ensure the join and the text predicate name the collation, and a number does not."""
        sql = SQLPushdownCompiler(dialect).compile_query(
            "s",
            "t",
            ["code"],
            [DiffRule(column_names=["name"]), DiffRule(column_names=["n"])],
            source_types=self._TYPES,
            target_types=self._TYPES,
        )

        assert f'ON ("src"."code" {collation}) = ("tgt"."code" {collation})' in sql
        assert f'("src"."name" {collation}) = ("tgt"."name" {collation})' in sql
        assert '"src"."n" = "tgt"."n"' in sql

    @pytest.mark.parametrize(
        ("dialect", "collation"),
        [
            pytest.param(SQLDialect.DUCKDB, "COLLATE C", id="duckdb"),
            pytest.param(SQLDialect.POSTGRES, 'COLLATE "C"', id="postgres"),
        ],
    )
    def test_null_safe_equality_compares_text_under_it_too(
        self, dialect: SQLDialect, collation: str
    ) -> None:
        """Ensure `treat_null_as_equal` keeps the collation on both operands."""
        sql = SQLPushdownCompiler(dialect).compile_query(
            "s",
            "t",
            ["n"],
            [DiffRule(column_names=["name"], treat_null_as_equal=True)],
            source_types=self._TYPES,
            target_types=self._TYPES,
        )

        assert f'("src"."name" {collation}) IS NOT DISTINCT FROM ("tgt"."name" {collation})' in sql

    @pytest.mark.parametrize(
        ("dialect", "collation"),
        [
            pytest.param(SQLDialect.DUCKDB, "COLLATE C", id="duckdb"),
            pytest.param(SQLDialect.POSTGRES, 'COLLATE "C"', id="postgres"),
        ],
    )
    def test_sentinels_value_maps_and_key_groups_compare_under_it(
        self, dialect: SQLDialect, collation: str
    ) -> None:
        """Ensure `"n/a"` is no sentinel `"N/A"`, and `"a"` and `"A"` are two keys."""
        compiler = SQLPushdownCompiler(dialect)

        predicate = compiler.compile_column_predicate(
            DiffRule(column_names=["name"], null_values=["N/A"], value_map={"A": "Active"}),
            "name",
            source_dtype=pl.String(),
            target_dtype=pl.String(),
        )
        duplicates = compiler.compile_duplicate_key_query(
            "s", ["code", "n"], is_source=True, types=self._TYPES
        )

        assert f"IN (('N/A' {collation}))" in predicate
        assert f"= ('A' {collation}) THEN 'Active'" in predicate
        assert f'GROUP BY ("code" {collation}), "n" HAVING' in duplicates

    def test_postgres_reads_stored_text_as_a_local_run_reads_it(self) -> None:
        """Ensure a text column enters through `concat`, NULL kept, under the default collation.

        `concat` writes a `citext`, a `jsonb`, or a `character(n)` as its text,
        the last with its padding, so each compares as the text a local run
        reads. The default collation is one a regular expression accepts.
        """
        sql = _postgres().compile_query(
            "s",
            "t",
            ["n"],
            [DiffRule(column_names=["name"], regex_replace={"-": ""})],
            source_types=self._TYPES,
            target_types=self._TYPES,
        )

        entry = (
            '(CASE WHEN "src"."name" IS NULL THEN NULL ELSE concat("src"."name") END '
            'COLLATE "default")'
        )
        assert f"REGEXP_REPLACE({entry}, '-', '', 'g')" in sql

    def test_an_unprobed_side_compares_as_stored(self) -> None:
        """Ensure text is only wrapped where both sides are known to hold it."""
        for compiler in (_duckdb(), _postgres()):
            sql = compiler.compile_query("s", "t", ["code"], [DiffRule(column_names=["name"])])

            assert "COLLATE" not in sql


class TestPostgresDialect:
    """Validate the Postgres dialect, which runs where a database source opts into pushdown.

    The live parity suite runs these statements against a real Postgres; these
    tests pin the spellings that suite depends on.
    """

    _TYPES: dict[str, pl.DataType] = {  # noqa: RUF012
        "id": pl.Int64(),
        "name": pl.String(),
        "price": pl.Float64(),
    }

    def test_it_spells_casts_with_postgres_type_names(self) -> None:
        """Ensure `cast_to` uses `DOUBLE PRECISION` and `TEXT`, which Postgres knows."""
        double = _postgres().compile_column_predicate(
            DiffRule(column_names=["price"], cast_to="Float64"), "price"
        )
        text = _postgres().compile_column_predicate(
            DiffRule(column_names=["name"], cast_to="String"), "name"
        )

        assert 'CAST("src"."price" AS DOUBLE PRECISION)' in double
        assert 'CAST("src"."name" AS TEXT)' in text

    def test_it_tests_numbers_against_zero_to_make_booleans(self) -> None:
        """Ensure `cast_to: Boolean` turns a number into a comparison with zero.

        Postgres casts only `integer` to `boolean`, and refuses `smallint`,
        `bigint`, `numeric`, and floats. Polars reads every nonzero number as
        true, NaN included, which is what `<> 0` returns for each of them.
        """
        rule = DiffRule(column_names=["flag"], cast_to="Boolean")

        numbers = _postgres().compile_column_predicate(
            rule, "flag", source_dtype=pl.Int64(), target_dtype=pl.Decimal(10, 2)
        )
        others = _postgres().compile_column_predicate(
            rule, "flag", source_dtype=pl.String(), target_dtype=pl.Boolean()
        )
        padded = _postgres().compile_column_predicate(
            DiffRule(column_names=["flag"], pad_zeros=2, cast_to="Boolean"),
            "flag",
            source_dtype=pl.Float64(),
        )

        assert '("src"."flag" <> 0)' in numbers
        assert '("tgt"."flag" <> 0)' in numbers
        assert "AS BOOLEAN" not in numbers
        assert 'CAST("src"."flag" AS BOOLEAN)' in others
        assert 'CAST("tgt"."flag" AS BOOLEAN)' in others
        assert "<> 0" not in padded

    def test_it_bounds_tolerances_with_postgres_infinity(self) -> None:
        """Ensure the infinity guard uses a literal Postgres can parse."""
        sql = _postgres().compile_column_predicate(
            DiffRule(column_names=["price"], absolute_tolerance=0.5), "price"
        )

        assert "'Infinity'::double precision" in sql

    def test_it_replaces_every_regex_match(self) -> None:
        """Ensure `regexp_replace` gets the `'g'` flag, as on DuckDB."""
        sql = _postgres().compile_column_predicate(
            DiffRule(column_names=["name"], regex_replace={"-": ""}), "name"
        )

        assert "REGEXP_REPLACE(\"src\".\"name\", '-', '', 'g')" in sql

    @pytest.mark.parametrize(
        ("mode", "function"), [("left", "LTRIM"), ("right", "RTRIM"), ("both", "TRIM")]
    )
    def test_it_trims_with_the_characters_after_the_value(self, mode: str, function: str) -> None:
        """Ensure `whitespace_mode` keeps the form Postgres reads.

        Postgres' `ltrim`, `rtrim`, and two-argument `trim` all take the
        characters to strip after the value, unlike Databricks' functions.
        """
        sql = _postgres().compile_column_predicate(
            DiffRule(column_names=["name"], whitespace_mode=mode),  # type: ignore[arg-type]
            "name",
        )

        assert f'{function}("src"."name", ' in sql
        assert " FROM " not in sql

    def test_it_widens_integers_to_numeric(self) -> None:
        """Ensure tolerance arithmetic on integers cannot overflow."""
        sql = _postgres().compile_query(
            "s",
            "t",
            ["id"],
            [DiffRule(column_names=["qty"], absolute_tolerance=1)],
            wide_integers=frozenset({"qty"}),
        )

        assert "AS NUMERIC(38, 0)" in sql

    def test_it_compares_nulls_as_equal_with_is_not_distinct_from(self) -> None:
        """Ensure `treat_null_as_equal` uses the standard null-safe operator."""
        sql = _postgres().compile_column_predicate(
            DiffRule(column_names=["name"], treat_null_as_equal=True), "name"
        )

        assert '"src"."name" IS NOT DISTINCT FROM "tgt"."name"' in sql

    def test_it_samples_by_a_hash_of_the_keys_as_one_row(self) -> None:
        """Ensure a crosswalk sample hashes the keys as one value and folds the sign."""
        sql = _postgres().compile_value_map_query(
            "s",
            "t",
            ["id"],
            [DiffRule(column_names=["name"])],
            min_support=1,
            sample_fraction=0.5,
            source_types=self._TYPES,
            target_types=self._TYPES,
        )

        assert sql is not None
        hashed = 'hashtextextended(ROW("src"."id")::text, 0)'
        assert f"MOD(MOD({hashed}, 1000000) + 1000000, 1000000)" in sql

    def test_it_refuses_a_datetime_format(self) -> None:
        """Ensure a parse that would fail the statement on one bad row is refused.

        Postgres' `to_timestamp` raises on a value it cannot read, where a local
        run yields NULL and keeps going.
        """
        rule = DiffRule(column_names=["seen_at"], datetime_format="%Y-%m-%d")

        with pytest.raises(ConfigError, match=r"datetime_format.*postgres.*pushdown: false"):
            _postgres().compile_column_predicate(
                rule, "seen_at", source_dtype=pl.String(), target_dtype=pl.String()
            )

    def test_it_refuses_an_edit_distance(self) -> None:
        """Ensure `max_levenshtein_distance` is refused rather than left to fail at run time."""
        rule = DiffRule(column_names=["name"], max_levenshtein_distance=1)

        with pytest.raises(ConfigError, match=r"max_levenshtein_distance.*postgres.*255"):
            _postgres().compile_column_predicate(rule, "name")
