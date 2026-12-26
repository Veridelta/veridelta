# Copyright 2026 The Veridelta Contributors
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for Veridelta configuration and result data models."""

import os
import re
import sys
from typing import Any, get_args

import polars as pl
import pytest
from pydantic import BaseModel, ValidationError
from pytest_mock import MockerFixture

from veridelta.engine import DiffEngine
from veridelta.exceptions import ConfigError
from veridelta.models import (  # pyright: ignore[reportPrivateUsage]
    _SUFFIX_FORMATS,
    ConfigFinding,
    DatabaseConfig,
    DatabricksConfig,
    DeltaLakeConfig,
    DiffConfig,
    DiffResult,
    DiffRule,
    DiffSummary,
    DuckDBConfig,
    FindingLocation,
    IcebergConfig,
    SnowflakeConfig,
    SourceConfig,
    SourceType,
    ValueMapEntry,
    ValueMapProposal,
    redacted_location,
)

pytestmark = [pytest.mark.unit, pytest.mark.fast]


class TestDiffRuleValidation:
    """Validate specific field constraints and regex parsing within individual rules."""

    def test_it_rejects_invalid_regex_patterns_at_initialization(self) -> None:
        """Ensure malformed regex in the 'pattern' field raises a ValidationError."""
        with pytest.raises(ValidationError, match="Invalid regex pattern"):
            DiffRule(pattern="[unclosed_bracket")

    def test_it_accepts_an_explicitly_empty_pattern(self) -> None:
        """Ensure the validator's None branch is taken, not only the compile path."""
        assert DiffRule.model_validate({"pattern": None}).pattern is None

    def test_it_rejects_invalid_regex_replace_patterns(self) -> None:
        """Ensure malformed regex keys in 'regex_replace' dictionary are caught."""
        with pytest.raises(ValidationError, match="Invalid regex replace pattern"):
            DiffRule(column_names=["col"], regex_replace={"*bad_regex": "clean"})

    def test_it_enforces_positive_numeric_constraints_on_tolerances(self) -> None:
        """Ensure negative values for absolute or relative tolerance are rejected."""
        with pytest.raises(ValidationError):
            DiffRule(column_names=["col"], absolute_tolerance=-1.0)


_SECRET = "hunter2-do-not-print"
"""Credential that must never appear in an error message."""


def _snowflake_table(table: str) -> SnowflakeConfig:
    """Build a Snowflake config with a caller-supplied table name."""
    return SnowflakeConfig(
        account="xy12345",
        user="analyst",
        warehouse="COMPUTE_WH",
        database="ANALYTICS",
        schema_name="PUBLIC",
        table=table,
    )


def _snowflake_sign_in(
    *,
    password: str | None = None,
    private_key_path: str | None = None,
    private_key_passphrase: str | None = None,
) -> SnowflakeConfig:
    """Build a Snowflake config that signs in with the given credentials."""
    return SnowflakeConfig(
        account="xy12345",
        user="SVC_VERIDELTA",
        warehouse="COMPUTE_WH",
        database="ANALYTICS",
        schema_name="PUBLIC",
        table="EVENTS",
        password=password,
        private_key_path=private_key_path,
        private_key_passphrase=private_key_passphrase,
    )


def _databricks_table(table: str) -> DatabricksConfig:
    """Build a Databricks config with a caller-supplied table name."""
    return DatabricksConfig(
        server_hostname="adb.azuredatabricks.net",
        http_path="/sql/1.0/warehouses/abc",
        table=table,
    )


class TestWarehouseTableAllowlist:
    """Validate dotted SQL identifier allowlists on warehouse table fields."""

    def test_it_accepts_one_to_three_identifier_segments(self) -> None:
        """Ensure catalog.schema.table paths used in YAML remain valid."""
        assert _snowflake_table("ANALYTICS.PUBLIC.SRC").table == "ANALYTICS.PUBLIC.SRC"
        assert _databricks_table("main.default.events").table == "main.default.events"
        assert _snowflake_table("EVENTS").table == "EVENTS"

    def test_it_rejects_sql_metacharacters_spaces_and_extra_segments(self) -> None:
        """Ensure injected SQL, quotes, spaces, and four-part paths fail at parse time."""
        with pytest.raises(ValidationError, match="String should match pattern"):
            _snowflake_table("src; DROP")
        with pytest.raises(ValidationError, match="String should match pattern"):
            _snowflake_table("a.b.c.d")
        with pytest.raises(ValidationError, match="String should match pattern"):
            _databricks_table('tgt"')
        with pytest.raises(ValidationError, match="String should match pattern"):
            _databricks_table("main default events")


class TestSnowflakeSignIn:
    """Validate the ways a Snowflake source signs in."""

    @pytest.mark.parametrize("passphrase", [None, _SECRET], ids=["unencrypted", "encrypted"])
    def test_it_accepts_a_key_pair(self, passphrase: str | None) -> None:
        """Ensure a service user can sign in with a key file instead of a password.

        Snowflake refuses a password alone for scripted users, so a key pair is
        how a CI job signs in.
        """
        config = _snowflake_sign_in(
            private_key_path="/keys/rsa_key.p8", private_key_passphrase=passphrase
        )

        assert config.private_key_path == "/keys/rsa_key.p8"
        assert config.private_key_passphrase == passphrase
        assert config.password is None

    def test_it_refuses_a_password_together_with_a_key(self) -> None:
        """Ensure there is never a question which credential signs in."""
        with pytest.raises(ValidationError, match="a 'password' or a 'private_key_path', not both"):
            _snowflake_sign_in(password=_SECRET, private_key_path="/keys/rsa_key.p8")

    def test_it_refuses_a_passphrase_without_a_key(self) -> None:
        """Ensure a passphrase is never set where nothing would read it."""
        with pytest.raises(ValidationError, match="decrypts 'private_key_path', which is not set"):
            _snowflake_sign_in(private_key_passphrase=_SECRET)


class TestStrictNumericFields:
    """Validate that SQL-adjacent numerics reject string coercion."""

    def test_it_rejects_string_tolerances(self) -> None:
        """Ensure tolerance strings cannot reach SQL numeric literals."""
        with pytest.raises(ValidationError):
            DiffRule.model_validate({"column_names": ["col"], "absolute_tolerance": "0.01"})
        with pytest.raises(ValidationError):
            DiffConfig.model_validate(
                {"primary_keys": ["id"], "default_relative_tolerance": "0.05"}
            )

    def test_it_rejects_infinite_tolerances(self) -> None:
        """Ensure an infinite tolerance fails when the config loads.

        Locally it quietly passes every row, and in a warehouse the bare `inf`
        it renders as is not a valid literal, so the two engines could only
        disagree. `ignore` is the way to stop comparing a column.
        """
        with pytest.raises(ValidationError):
            DiffRule(column_names=["amount"], absolute_tolerance=float("inf"))
        with pytest.raises(ValidationError):
            DiffRule(column_names=["amount"], relative_tolerance=float("inf"))
        with pytest.raises(ValidationError):
            DiffConfig(primary_keys=["id"], default_absolute_tolerance=float("inf"))
        with pytest.raises(ValidationError):
            DiffConfig(primary_keys=["id"], default_relative_tolerance=float("inf"))

    def test_it_rejects_an_empty_primary_key_list(self) -> None:
        """Ensure a comparison cannot be configured without a join key."""
        with pytest.raises(ValidationError, match="at least 1"):
            DiffConfig(primary_keys=[])

    def test_it_rejects_coerced_pad_zeros_widths(self) -> None:
        """Ensure a padding width cannot arrive as text or a float."""
        with pytest.raises(ValidationError):
            DiffRule.model_validate({"column_names": ["zip"], "pad_zeros": "5"})
        with pytest.raises(ValidationError):
            DiffRule.model_validate({"column_names": ["zip"], "pad_zeros": 5.0})

        assert DiffRule.model_validate({"column_names": ["zip"], "pad_zeros": 5}).pad_zeros == 5
        assert DiffRule(column_names=["zip"]).pad_zeros is None

    def test_it_preserves_the_declared_type_of_every_sentinel(self) -> None:
        """Ensure -999 stays an int, since coercion would retarget the sentinel."""
        rule = DiffRule.model_validate(
            {"column_names": ["col"], "null_values": ["-999", -999, -9.5, False]}
        )
        assert rule.null_values is not None
        assert [type(value) for value in rule.null_values] == [str, int, float, bool]

        config = DiffConfig.model_validate({"primary_keys": ["id"], "default_null_values": [0]})
        assert config.default_null_values == [0]
        assert type(config.default_null_values[0]) is int

    def test_it_rejects_sentinels_that_could_never_match(self) -> None:
        """Ensure NaN and infinity are refused rather than silently never firing."""
        with pytest.raises(ValidationError, match="non-finite"):
            DiffRule.model_validate({"column_names": ["col"], "null_values": [float("nan")]})
        with pytest.raises(ValidationError, match="non-finite"):
            DiffConfig.model_validate(
                {"primary_keys": ["id"], "default_null_values": [float("inf")]}
            )

    def test_it_rejects_string_time_travel_arguments(self) -> None:
        """Ensure version and snapshot_id cannot be injected as strings."""
        with pytest.raises(ValidationError):
            DeltaLakeConfig.model_validate({"table_uri": "s3://lake/events", "version": "12"})
        with pytest.raises(ValidationError):
            IcebergConfig.model_validate(
                {"table_uri": "s3://lake/iceberg/events", "snapshot_id": "12;"}
            )

    @pytest.mark.parametrize(
        "key", ["py-io-impl", "s3.retry-strategy-impl", "write.py-location-provider.impl"]
    )
    def test_it_refuses_an_iceberg_storage_option_that_names_a_class(self, key: str) -> None:
        """Ensure each key whose class PyIceberg imports is named, but its value is not."""
        with pytest.raises(ValidationError, match=f"may not set '{re.escape(key)}'") as exc_info:
            IcebergConfig.model_validate(
                {
                    "table_uri": "s3://lake/iceberg/events",
                    "storage_options": {"s3.region": "us-east-1", key: "marker.FileIO"},
                }
            )

        assert "marker.FileIO" not in str(exc_info.value)

    @pytest.mark.parametrize("table_uri", ["orders", "sales.orders"])
    def test_it_refuses_an_iceberg_catalog_identifier(self, table_uri: str) -> None:
        """Ensure a name Polars would look up in a catalog is refused, since a catalog cannot be vetted."""
        with pytest.raises(ValidationError, match="A catalog identifier is not read"):
            IcebergConfig(table_uri=table_uri)

    @pytest.mark.parametrize(
        "table_uri",
        ["s3://lake/events", "warehouse/events", r"C:\lake\events", "/lake/v1.metadata.json"],
    )
    def test_it_accepts_an_iceberg_table_path(self, table_uri: str) -> None:
        """Ensure a path or URI, with either separator, names an Iceberg table."""
        assert IcebergConfig(table_uri=table_uri).table_uri == table_uri


class TestSimilarityThresholds:
    """Validate the text similarity limits a rule can loosen a comparison by."""

    def test_it_accepts_one_similarity_measure_per_rule(self) -> None:
        """Ensure either measure loads on its own, with an integral floor widened."""
        edits = DiffRule.model_validate({"column_names": ["name"], "max_levenshtein_distance": 2})
        similar = DiffRule.model_validate(
            {"column_names": ["name"], "min_jaro_winkler_similarity": 1}
        )

        assert edits.max_levenshtein_distance == 2
        assert edits.min_jaro_winkler_similarity is None
        assert similar.min_jaro_winkler_similarity == 1.0
        assert DiffRule(column_names=["name"]).max_levenshtein_distance is None

    def test_it_rejects_both_measures_on_one_rule(self) -> None:
        """Ensure a rule cannot ask for two verdicts on the same pair of values."""
        with pytest.raises(ValidationError, match="not both"):
            DiffRule(
                column_names=["name"],
                max_levenshtein_distance=1,
                min_jaro_winkler_similarity=0.9,
            )

    @pytest.mark.parametrize(
        ("field", "value", "message"),
        [
            # The edit limit is a whole number of edits, so it reaches SQL as written.
            pytest.param(
                "max_levenshtein_distance", 0, "greater than or equal to 1", id="distance-zero"
            ),
            pytest.param(
                "max_levenshtein_distance", -1, "greater than or equal to 1", id="distance-negative"
            ),
            pytest.param("max_levenshtein_distance", 2.0, "valid integer", id="distance-float"),
            pytest.param("max_levenshtein_distance", "2", "valid integer", id="distance-text"),
            pytest.param("max_levenshtein_distance", True, "valid integer", id="distance-bool"),
            pytest.param("min_jaro_winkler_similarity", 0.0, "greater than 0", id="floor-zero"),
            pytest.param(
                "min_jaro_winkler_similarity", 1.5, "less than or equal to 1", id="floor-above-one"
            ),
            pytest.param(
                "min_jaro_winkler_similarity", float("nan"), "finite number", id="floor-nan"
            ),
            pytest.param(
                "min_jaro_winkler_similarity", float("inf"), "finite number", id="floor-infinity"
            ),
            pytest.param("min_jaro_winkler_similarity", "0.9", "valid number", id="floor-text"),
            pytest.param("min_jaro_winkler_similarity", True, "valid number", id="floor-bool"),
        ],
    )
    def test_it_rejects_an_unusable_limit(self, field: str, value: object, message: str) -> None:
        """Ensure each similarity limit refuses a value it cannot use."""
        with pytest.raises(ValidationError, match=message):
            DiffRule.model_validate({"column_names": ["name"], field: value})


class TestDiffConfigNormalization:
    """Validate the post-initialization normalization logic (lowercase/stripping)."""

    def test_it_standardizes_primary_keys_when_normalization_is_enabled(self) -> None:
        """Ensure primary key headers are trimmed and lowercased automatically."""
        config = DiffConfig(primary_keys=["  User_ID  ", "EMAIL"], normalize_column_names=True)
        assert config.primary_keys == ["user_id", "email"]

    def test_it_standardizes_rule_column_names_when_normalization_is_enabled(self) -> None:
        """Ensure column names within DiffRules are also standardized."""
        config = DiffConfig(
            primary_keys=["id"],
            normalize_column_names=True,
            rules=[DiffRule(column_names=["  ACCOUNT_BAL  "])],
        )
        assert config.rules[0].column_names == ["account_bal"]

    def test_it_standardizes_rename_targets_when_normalization_is_enabled(self) -> None:
        """Ensure a rename lands on the normalized target header rather than beside it.

        Headers are lowercased on both sides, so a `rename_to` left in its
        original case would pair with nothing, and under `intersection` the
        column would silently drop out of the comparison.
        """
        config = DiffConfig(
            primary_keys=["id"],
            normalize_column_names=True,
            rules=[DiffRule(column_names=[" Legacy_Amt "], rename_to=" Amount ")],
        )
        assert config.rules[0].column_names == ["legacy_amt"]
        assert config.rules[0].rename_to == "amount"

    def test_it_leaves_the_callers_rules_untouched(self) -> None:
        """Ensure normalization copies rules instead of rewriting objects the caller holds."""
        rule = DiffRule(column_names=["Amount"], rename_to="Total")

        config = DiffConfig(primary_keys=["id"], normalize_column_names=True, rules=[rule])

        assert rule.column_names == ["Amount"]
        assert rule.rename_to == "Total"
        assert config.rules[0].column_names == ["amount"]

    def test_it_preserves_original_casing_when_normalization_is_disabled(self) -> None:
        """Ensure configuration values remain untouched if normalization is False."""
        config = DiffConfig(primary_keys=["User_ID"], normalize_column_names=False)
        assert config.primary_keys == ["User_ID"]


class TestSourceFormatInference:
    """Validate that a file's suffix names its format when `format` is absent."""

    @pytest.mark.parametrize(
        ("path", "expected"),
        [
            pytest.param("legacy.parquet", "parquet", id="parquet"),
            pytest.param("DATA.PARQUET", "parquet", id="uppercase"),
            pytest.param("s3://bucket/dir/data.parquet?version=3", "parquet", id="query-string"),
            pytest.param("C:\\data\\events.pq", "parquet", id="windows-path"),
            pytest.param("rows.jsonl", "ndjson", id="jsonl"),
            pytest.param("table.feather", "arrow", id="feather"),
            pytest.param("sheet.xlsx", "excel", id="excel"),
        ],
    )
    def test_it_reads_the_format_from_the_suffix(self, path: str, expected: SourceType) -> None:
        """Ensure the suffix decides the format, whatever its case, path, or query string."""
        config = SourceConfig(path=path)

        assert config.format == expected
        assert "format" in config.model_fields_set

    @pytest.mark.parametrize("path", ["notes.txt", "export", "dir.v2/file", ".csv"])
    def test_a_suffix_it_does_not_know_keeps_the_default(self, path: str) -> None:
        """Ensure an unknown or absent suffix reads as CSV, with `format` left unset."""
        config = SourceConfig(path=path)

        assert config.format == "csv"
        assert "format" not in config.model_fields_set

    def test_a_format_the_user_wrote_wins(self) -> None:
        """Ensure an explicit `format` is never second-guessed by the suffix."""
        config = SourceConfig(path="export.parquet", format="csv")

        assert config.format == "csv"

    def test_an_unknown_format_names_the_format_the_suffix_names(self) -> None:
        """Ensure a misspelled format points at the suffix, not at the nearest spelling.

        `parquett` reads as a typo for `parquet`, and an agent fixed it that way
        on a CSV file. The error keeps Pydantic's type and location.
        """
        with pytest.raises(ValidationError) as info:
            SourceConfig(path="modern.csv", format="parquett")  # type: ignore[arg-type]

        [error] = info.value.errors()
        assert error["type"] == "literal_error"
        assert error["loc"] == ("format",)
        assert error["msg"] == (
            "Input should be 'csv', 'parquet', 'json', 'ndjson', 'arrow', 'avro' or 'excel'. "
            "The path's suffix names csv. Set format to csv, or leave format out."
        )

    @pytest.mark.parametrize(
        "data",
        [
            pytest.param({"path": "export.txt", "format": "parquett"}, id="unknown-suffix"),
            pytest.param({"format": "parquett"}, id="no-path"),
        ],
    )
    def test_an_unknown_format_names_no_suffix_when_none_names_a_format(
        self, data: dict[str, str]
    ) -> None:
        """Ensure the error adds nothing when the path gives no format to suggest."""
        with pytest.raises(ValidationError) as info:
            SourceConfig.model_validate(data)

        [message] = [error["msg"] for error in info.value.errors() if error["loc"] == ("format",)]
        assert message == (
            "Input should be 'csv', 'parquet', 'json', 'ndjson', 'arrow', 'avro' or 'excel'"
        )

    def test_it_leaves_an_input_that_is_no_mapping_to_pydantic(self) -> None:
        """Ensure a bare path, with no mapping to fill, fails as Pydantic reports it."""
        with pytest.raises(ValidationError, match="dictionary"):
            SourceConfig.model_validate("legacy.parquet")

    def test_it_names_a_suffix_for_every_format(self) -> None:
        """Ensure the suffix table and `SourceType` cannot drift apart."""
        assert set(_SUFFIX_FORMATS.values()) == set(get_args(SourceType))
        assert all(key == key.lower() and key.startswith(".") for key in _SUFFIX_FORMATS)


class TestConfigFinding:
    """Validate the finding `veridelta validate` reports, and where it points."""

    def test_a_finding_points_nowhere_unless_told(self) -> None:
        """Ensure a finding built from a message alone has no location, and dumps as before."""
        finding = ConfigFinding(severity="error", message="m")

        assert finding.locations == []
        assert finding.model_dump() == {"severity": "error", "message": "m", "locations": []}

    def test_a_location_counts_lines_and_columns_from_one(self) -> None:
        """Ensure a line or column of 0 is refused, since editors and people count from 1."""
        with pytest.raises(ValidationError, match="greater than or equal to 1"):
            FindingLocation(line=0)
        with pytest.raises(ValidationError, match="greater than or equal to 1"):
            FindingLocation(line=1, column=0)

    def test_a_location_refuses_an_unknown_field(self) -> None:
        """Ensure a location holds only a path, a line, a column, and a message."""
        with pytest.raises(ValidationError, match="Extra inputs are not permitted"):
            FindingLocation(where="rules")  # type: ignore[call-arg]

    def test_a_location_dumps_only_what_is_set(self) -> None:
        """Ensure the JSON of a location holds a path or a line, never a null for the other."""
        by_path = FindingLocation(path=["rules", 0, "regex_replace"], message="m")
        by_line = FindingLocation(line=3, column=1)

        assert by_path.model_dump(mode="json", exclude_none=True) == {
            "path": ["rules", 0, "regex_replace"],
            "message": "m",
        }
        assert by_line.model_dump(mode="json", exclude_none=True) == {"line": 3, "column": 1}


class TestModelStrictness:
    """Validate that models strictly adhere to the defined schema and typing boundaries."""

    def test_it_forbids_unrecognized_fields_in_config_initialization(self) -> None:
        """Ensure typos in configuration keys trigger an immediate ValidationError."""
        with pytest.raises(ValidationError, match="Extra inputs are not permitted"):
            DiffConfig(primary_keys=["id"], unsupported_plugin_setting=True)  # type: ignore[call-arg]

    def test_it_rejects_thresholds_outside_the_valid_percentage_range(self) -> None:
        """Ensure threshold values strictly evaluate between 0.0 and 1.0."""
        with pytest.raises(ValidationError, match="Input should be less than or equal to 1"):
            DiffConfig(primary_keys=["id"], threshold=1.5)

        with pytest.raises(ValidationError, match="Input should be greater than or equal to 0"):
            DiffConfig(primary_keys=["id"], threshold=-0.1)

    def test_it_samples_no_pushdown_rows_unless_asked(self) -> None:
        """Ensure no value leaves a warehouse by default, and a sample size is kept."""
        assert DiffConfig(primary_keys=["id"]).pushdown_sample_rows == 0
        assert DiffConfig(primary_keys=["id"], pushdown_sample_rows=25).pushdown_sample_rows == 25

    @pytest.mark.parametrize(
        ("value", "message"),
        [
            pytest.param(-1, "greater than or equal to 0", id="negative"),
            pytest.param(True, "valid integer", id="boolean"),
            pytest.param("5", "valid integer", id="quoted"),
            pytest.param(5.0, "valid integer", id="float"),
        ],
    )
    def test_it_rejects_a_sample_size_that_is_not_a_whole_count(
        self, value: object, message: str
    ) -> None:
        """Ensure a negative, boolean, quoted, or float sample size fails when the file loads.

        The count reaches SQL as a `LIMIT`, so it is checked strictly rather
        than coerced.
        """
        with pytest.raises(ValidationError, match=message):
            DiffConfig(primary_keys=["id"], pushdown_sample_rows=value)  # type: ignore[arg-type]

    def test_it_rejects_invalid_schema_modes_and_source_formats(self) -> None:
        """Ensure Literal types catch typos and unsupported configurations."""
        with pytest.raises(ValidationError, match="Input should be"):
            DiffConfig(primary_keys=["id"], schema_mode="fuzzy_match")  # type: ignore[arg-type]

        with pytest.raises(ValidationError, match="Input should be"):
            SourceConfig(path="data.csv", format="xls")  # type: ignore[arg-type]

    @pytest.mark.parametrize(
        ("model", "fields"),
        [
            pytest.param(
                SnowflakeConfig,
                {
                    "table": "T",
                    "user": "u",
                    "warehouse": "w",
                    "database": "d",
                    "schema_name": "s",
                    "password": _SECRET,
                },
                id="snowflake-password",
            ),
            pytest.param(
                SnowflakeConfig,
                {
                    "table": "T",
                    "user": "u",
                    "warehouse": "w",
                    "database": "d",
                    "schema_name": "s",
                    "private_key_path": "/keys/rsa_key.p8",
                    "private_key_passphrase": _SECRET,
                },
                id="snowflake-passphrase",
            ),
            pytest.param(
                DatabricksConfig,
                {"table": "t", "http_path": "/sql", "access_token": _SECRET},
                id="databricks-token",
            ),
            pytest.param(
                DeltaLakeConfig, {"storage_options": {"AWS_SECRET_ACCESS_KEY": _SECRET}}, id="delta"
            ),
            pytest.param(
                IcebergConfig, {"storage_options": {"AWS_SECRET_ACCESS_KEY": _SECRET}}, id="iceberg"
            ),
            pytest.param(
                SourceConfig,
                {"options": {"storage_options": {"AWS_SECRET_ACCESS_KEY": _SECRET}}},
                id="file-options",
            ),
            pytest.param(
                DatabaseConfig,
                {"uri": f"postgresql://analyst:{_SECRET}@db.internal/sales"},
                id="database-uri",
            ),
            pytest.param(
                DatabaseConfig,
                {"uri": "postgresql://analyst@db.internal/sales", "password": _SECRET},
                id="database-password",
            ),
            pytest.param(
                DuckDBConfig,
                {"database": "md:sales", "motherduck_token": _SECRET},
                id="duckdb-token",
            ),
            pytest.param(
                DuckDBConfig,
                {"database": f"md:sales?motherduck_token={_SECRET}", "table": "orders"},
                id="duckdb-database",
            ),
        ],
    )
    def test_it_keeps_credentials_out_of_validation_errors(
        self, model: type[BaseModel], fields: dict[str, object]
    ) -> None:
        """Ensure a rejected connection never repeats the credentials it was given.

        Pydantic quotes the whole input in its error text, so a config missing
        one required field used to print its password alongside the complaint.
        """
        with pytest.raises(ValidationError) as exc_info:
            model(**fields)

        assert _SECRET not in str(exc_info.value)

    @pytest.mark.parametrize(
        ("config", "field", "value", "replacement"),
        [
            pytest.param(
                SnowflakeConfig(
                    table="T",
                    account="a",
                    user="u",
                    warehouse="w",
                    database="d",
                    schema_name="s",
                    password=_SECRET,
                ),
                "password",
                _SECRET,
                "another-secret",
                id="snowflake-password",
            ),
            pytest.param(
                _snowflake_sign_in(
                    private_key_path="/keys/rsa_key.p8", private_key_passphrase=_SECRET
                ),
                "private_key_passphrase",
                _SECRET,
                "another-secret",
                id="snowflake-passphrase",
            ),
            pytest.param(
                _snowflake_sign_in(private_key_path=_SECRET),
                "private_key_path",
                _SECRET,
                "/keys/another_key.p8",
                id="snowflake-key-path",
            ),
            pytest.param(
                DatabricksConfig(
                    table="t", server_hostname="h", http_path="/sql", access_token=_SECRET
                ),
                "access_token",
                _SECRET,
                "another-secret",
                id="databricks-token",
            ),
            pytest.param(
                DeltaLakeConfig(
                    table_uri="s3://lake/events",
                    storage_options={"AWS_SECRET_ACCESS_KEY": _SECRET},
                ),
                "storage_options",
                {"AWS_SECRET_ACCESS_KEY": _SECRET},
                {"AWS_SECRET_ACCESS_KEY": "another-secret"},
                id="delta-storage-options",
            ),
            pytest.param(
                IcebergConfig(
                    table_uri="s3://lake/iceberg/events",
                    storage_options={"AWS_SECRET_ACCESS_KEY": _SECRET},
                ),
                "storage_options",
                {"AWS_SECRET_ACCESS_KEY": _SECRET},
                {"AWS_SECRET_ACCESS_KEY": "another-secret"},
                id="iceberg-storage-options",
            ),
            pytest.param(
                DatabaseConfig(
                    uri="postgresql://analyst@db.internal/sales", password=_SECRET, table="orders"
                ),
                "password",
                _SECRET,
                "another-secret",
                id="database-password",
            ),
            pytest.param(
                DuckDBConfig(database="md:sales", table="orders", motherduck_token=_SECRET),
                "motherduck_token",
                _SECRET,
                "another-secret",
                id="duckdb-token",
            ),
        ],
    )
    def test_it_keeps_credentials_out_of_printed_configs(
        self, config: BaseModel, field: str, value: object, replacement: object
    ) -> None:
        """Ensure printing or logging a connection never shows its secret.

        The connector still needs the value, so it stays readable as an
        attribute and in `model_dump()`, and still tells two connections apart.
        """
        assert _SECRET not in repr(config)
        assert _SECRET not in str(config)
        assert _SECRET not in f"{config}"
        assert field not in repr(config)
        assert getattr(config, field) == value
        assert config.model_dump()[field] == value
        assert config != config.model_copy(update={field: replacement})

    def test_it_keeps_nested_storage_options_out_of_printed_file_configs(self) -> None:
        """Ensure a reader's object-store credentials are hidden while its settings still show.

        Reader `options` mostly hold settings worth seeing when debugging, so
        only the nested `storage_options` map is left out. The reader still
        receives it, so it stays in the attribute and in `model_dump()`.
        """
        options = {"separator": ";", "storage_options": {"aws_secret_access_key": _SECRET}}
        config = SourceConfig(path="s3://lake/events.csv", options=options)

        assert _SECRET not in repr(config)
        assert _SECRET not in str(config)
        assert _SECRET not in f"{config}"
        # Rich displays are built from the same arguments.
        assert _SECRET not in str(list(config.__repr_args__()))
        assert "storage_options" not in repr(config)
        assert "options={'separator': ';'}" in repr(config)
        assert config.options == options
        assert config.model_dump()["options"] == options
        assert config != config.model_copy(
            update={"options": {**options, "storage_options": {"aws_secret_access_key": "other"}}}
        )

    def test_it_prints_file_options_without_storage_options_unchanged(self) -> None:
        """Ensure a config with no nested credentials prints every reader option."""
        config = SourceConfig(path="data.csv", options={"separator": ";", "has_header": False})

        assert repr(config) == (
            "SourceConfig(type='file', path='data.csv', format='csv', "
            "options={'separator': ';', 'has_header': False})"
        )


class TestDatabaseConfig:
    """Validate the settings a database source reads a table or query with."""

    def test_it_reads_a_table_or_runs_a_query(self) -> None:
        """Ensure either way of naming the rows is accepted on its own."""
        by_table = DatabaseConfig(
            uri="postgresql://analyst@db.internal/sales", table="public.orders"
        )
        by_query = DatabaseConfig(uri="sqlite:///srv/legacy.db", query="SELECT * FROM orders")

        assert by_table.type == "database"
        assert (by_table.table, by_table.query) == ("public.orders", None)
        assert (by_query.table, by_query.query) == (None, "SELECT * FROM orders")

    @pytest.mark.parametrize(
        "fields",
        [
            pytest.param({}, id="neither"),
            pytest.param({"table": "orders", "query": "SELECT 1"}, id="both"),
        ],
    )
    def test_it_requires_exactly_one_of_table_or_query(self, fields: dict[str, str]) -> None:
        """Ensure a source never leaves open which rows it reads."""
        with pytest.raises(ValidationError, match="set exactly one"):
            DatabaseConfig.model_validate({"uri": "sqlite:///srv/legacy.db", **fields})

    def test_it_rejects_an_empty_query(self) -> None:
        """Ensure an empty statement fails at load time rather than in the driver."""
        with pytest.raises(ValidationError, match="at least 1 character"):
            DatabaseConfig(uri="sqlite:///srv/legacy.db", query="")

    @pytest.mark.parametrize(
        "table",
        [
            pytest.param("orders; DROP TABLE orders", id="statement"),
            pytest.param("a.b.c.d", id="four-segments"),
            pytest.param('"orders"', id="quoted"),
        ],
    )
    def test_it_rejects_a_table_outside_the_allowlist(self, table: str) -> None:
        """Ensure a table name can never carry SQL of its own."""
        with pytest.raises(ValidationError, match="should match pattern"):
            DatabaseConfig(uri="sqlite:///srv/legacy.db", table=table)

    def test_it_requires_a_scheme(self) -> None:
        """Ensure a bare path fails with a hint rather than inside the driver."""
        with pytest.raises(ValidationError, match="needs a scheme"):
            DatabaseConfig(uri="/srv/legacy.db", table="orders")

    def test_it_rejects_a_password_in_both_places(self) -> None:
        """Ensure there is never a question which of two passwords is used."""
        with pytest.raises(ValidationError, match="not both"):
            DatabaseConfig(
                uri="postgresql://analyst:first@db.internal/sales", password="second", table="t"
            )

    def test_it_requires_a_user_for_the_password(self) -> None:
        """Ensure a password is never sent without a user to go with it."""
        with pytest.raises(ValidationError, match="needs a user name"):
            DatabaseConfig(uri="postgresql://db.internal/sales", password=_SECRET, table="t")

    @pytest.mark.parametrize(
        "uri",
        [
            pytest.param(f"postgresql://analyst:{_SECRET}@[::1/sales", id="bad-ipv6"),
            # The parser's own error for a character that folds to `/` repeats the password.
            pytest.param(
                f"postgresql://analyst:{_SECRET}\uff0f@db.internal:5432/sales", id="nfkc-solidus"
            ),
        ],
    )
    def test_it_reports_an_unparseable_uri_without_repeating_it(self, uri: str) -> None:
        """Ensure a malformed URI names the problem but never echoes its secret."""
        with pytest.raises(ValidationError, match="'uri' does not parse as a URL") as exc_info:
            DatabaseConfig(uri=uri, table="t")

        assert _SECRET not in str(exc_info.value)

    def test_it_is_frozen_and_forbids_unknown_fields(self) -> None:
        """Ensure a typo fails at load time and a loaded source cannot change."""
        with pytest.raises(ValidationError, match="Extra inputs are not permitted"):
            DatabaseConfig(uri="sqlite:///srv/legacy.db", table="t", tabel="t")  # type: ignore[call-arg]

        config = DatabaseConfig(uri="sqlite:///srv/legacy.db", table="t")
        with pytest.raises(ValidationError, match="frozen"):
            config.table = "other"  # type: ignore[misc]

    def test_it_reads_rows_locally_unless_told_to_push_down(self) -> None:
        """Ensure an existing configuration keeps comparing in Polars."""
        assert DatabaseConfig(uri="postgresql://db.internal/sales", table="t").pushdown is False

    @pytest.mark.parametrize(
        "scheme", ["postgresql", "postgres", "PostgreSQL", "mssql", "MSSQL", "redshift"]
    )
    def test_it_pushes_down_a_table_on_a_database_with_a_dialect(self, scheme: str) -> None:
        """Ensure a Postgres, SQL Server, or Redshift table can opt into comparing in place."""
        config = DatabaseConfig(uri=f"{scheme}://db.internal/sales", table="t", pushdown=True)

        assert config.pushdown is True

    @pytest.mark.parametrize(
        "uri",
        ["mysql://db.internal/sales", "sqlite:///srv/legacy.db", "oracle://db.internal/sales"],
    )
    def test_it_pushes_down_only_where_it_has_a_dialect(self, uri: str) -> None:
        """Ensure a database Veridelta has no pushdown dialect for is refused at load time."""
        with pytest.raises(
            ValidationError, match="postgresql://, mssql://, and redshift:// connections only"
        ):
            DatabaseConfig(uri=uri, table="t", pushdown=True)

    def test_it_pushes_down_a_table_only(self) -> None:
        """Ensure a query, which would have to be wrapped, cannot be pushed down."""
        with pytest.raises(ValidationError, match="set 'table' rather than 'query'"):
            DatabaseConfig(
                uri="postgresql://db.internal/sales", query="SELECT 1 AS id", pushdown=True
            )

    def test_it_reads_a_table_in_one_piece_unless_told_to_split_it(self) -> None:
        """Ensure an existing configuration keeps one read, and a table can opt into several."""
        whole = DatabaseConfig(uri="postgresql://db.internal/sales", table="orders")
        split = DatabaseConfig(
            uri="postgresql://db.internal/sales",
            table="orders",
            partition_on="order_id",
            partitions=4,
        )

        assert (whole.partition_on, whole.partitions) == (None, None)
        assert (split.partition_on, split.partitions) == ("order_id", 4)

    @pytest.mark.parametrize(
        ("fields", "message"),
        [
            pytest.param({"table": "t", "partition_on": "id"}, "together", id="column-alone"),
            pytest.param({"table": "t", "partitions": 4}, "together", id="count-alone"),
            pytest.param(
                {"query": "SELECT 1 AS id", "partition_on": "id", "partitions": 4},
                "split a 'table'",
                id="query",
            ),
            pytest.param(
                {"table": "t", "partition_on": "id", "partitions": 4, "pushdown": True},
                "reads no rows",
                id="pushdown",
            ),
        ],
    )
    def test_it_refuses_a_partitioned_read_it_cannot_run(
        self, fields: dict[str, object], message: str
    ) -> None:
        """Ensure a split read names a column and a count, of a table read locally."""
        with pytest.raises(ValidationError, match=message):
            DatabaseConfig.model_validate({"uri": "postgresql://db.internal/sales", **fields})

    @pytest.mark.parametrize(
        ("partitions", "message"),
        [
            pytest.param(1, "greater than or equal to 2", id="one"),
            pytest.param("4", "valid integer", id="text"),
            pytest.param(4.0, "valid integer", id="float"),
            pytest.param(True, "valid integer", id="boolean"),
        ],
    )
    def test_it_takes_partitions_as_a_whole_number_of_at_least_two(
        self, partitions: object, message: str
    ) -> None:
        """Ensure a quoted or fractional count is refused rather than coerced."""
        with pytest.raises(ValidationError, match=message):
            DatabaseConfig.model_validate(
                {
                    "uri": "postgresql://db.internal/sales",
                    "table": "t",
                    "partition_on": "id",
                    "partitions": partitions,
                }
            )

    @pytest.mark.parametrize(
        "column",
        [
            pytest.param("order id", id="space"),
            pytest.param("orders.id", id="dotted"),
            pytest.param('"id"', id="quoted"),
            pytest.param("id; DROP TABLE t", id="statement"),
        ],
    )
    def test_it_rejects_a_partition_column_outside_the_allowlist(self, column: str) -> None:
        """Ensure the column, which ConnectorX writes into SQL unquoted, carries no SQL."""
        with pytest.raises(ValidationError, match="should match pattern"):
            DatabaseConfig(
                uri="postgresql://db.internal/sales", table="t", partition_on=column, partitions=2
            )

    def test_it_takes_pushdown_as_a_real_boolean(self) -> None:
        """Ensure a quoted `"true"` is not quietly read as a switch."""
        with pytest.raises(ValidationError, match="valid boolean"):
            DatabaseConfig(uri="postgresql://db.internal/sales", table="t", pushdown="true")  # type: ignore[arg-type]

    def test_it_masks_the_password_inside_a_printed_uri(self) -> None:
        """Ensure a password written into the URI is hidden while the rest stays readable.

        The URI is the part worth seeing when a connection fails, so only its
        password is replaced, and its query, which can carry a credential too,
        is left out. The connector still needs the real URI, which stays in
        the attribute and in `model_dump()`.
        """
        uri = f"postgresql://analyst:{_SECRET}@db.internal:5432/sales?sslmode=require"
        config = DatabaseConfig(uri=uri, table="orders")
        masked = "postgresql://analyst:***@db.internal:5432/sales"

        assert config.redacted_uri == masked
        assert _SECRET not in repr(config)
        assert _SECRET not in str(config)
        # Rich displays are built from the same arguments.
        assert _SECRET not in str(list(config.__repr_args__()))
        assert f"uri='{masked}'" in repr(config)
        assert config.uri == uri
        assert config.model_dump()["uri"] == uri

    @pytest.mark.parametrize("mark", ["/", "?", "#"])
    def test_it_refuses_a_password_that_ends_the_host_part_early(self, mark: str) -> None:
        """Ensure a password the URI parser cannot see is refused, not printed.

        An unencoded `/`, `?`, or `#` ends the host part before the `@`, so
        nothing could mask the password in a log line, an error, or `repr()`.
        """
        secret = f"hunter2{mark}do-not-print"
        uri = f"postgresql://analyst:{secret}@db.internal:5432/sales"

        with pytest.raises(ValidationError, match="Set the password in 'password'") as exc_info:
            DatabaseConfig(uri=uri, table="orders")

        assert secret not in str(exc_info.value)
        assert "hunter2" not in str(exc_info.value)

    @pytest.mark.parametrize(
        "uri",
        [
            pytest.param("mssql://analyst@corp:hunter2@db.internal/sales", id="at-in-user"),
            pytest.param("postgresql://analyst:hunter2%2F@db.internal/sales", id="encoded"),
        ],
    )
    def test_it_accepts_every_at_sign_inside_the_host_part(self, uri: str) -> None:
        """Ensure a login such as `analyst@corp` and an encoded password still load and mask."""
        config = DatabaseConfig(uri=uri, table="orders")

        assert "hunter2" not in config.redacted_uri

    @pytest.mark.parametrize(
        "uri",
        [
            pytest.param("postgresql://analyst@db.internal/sales", id="user-only"),
            pytest.param("sqlite:///srv/legacy.db", id="sqlite"),
        ],
    )
    def test_it_prints_a_uri_without_a_password_unchanged(self, uri: str) -> None:
        """Ensure masking only ever replaces a password that is there."""
        config = DatabaseConfig(uri=uri, table="orders")

        assert config.redacted_uri == uri
        assert f"uri='{uri}'" in repr(config)

    @pytest.mark.parametrize(
        ("uri", "printed"),
        [
            pytest.param(
                f"postgresql://analyst@db.internal/sales?password={_SECRET}",
                "postgresql://analyst@db.internal/sales",
                id="password-parameter",
            ),
            pytest.param(
                f"sqlite:///srv/legacy.db?token={_SECRET}", "sqlite:///srv/legacy.db", id="sqlite"
            ),
        ],
    )
    def test_it_leaves_the_query_out_of_a_printed_uri(self, uri: str, printed: str) -> None:
        """Ensure a credential passed as a URI parameter, such as `?password=`, is never printed."""
        config = DatabaseConfig(uri=uri, table="orders")

        assert config.redacted_uri == printed
        assert _SECRET not in repr(config)


class TestRedactedLocation:
    """Validate how a file or table location is printed without its secrets."""

    @pytest.mark.parametrize("mark", ["/", "?", "#"])
    def test_it_prints_nothing_of_a_password_that_ends_the_host_part_early(self, mark: str) -> None:
        """Ensure a password the URL parser cannot see is never printed, not even in part."""
        location = f"https://user:hunter2{mark}do-not-print@files.example.com/orders.csv"

        assert redacted_location(location) is None

    def test_it_prints_nothing_of_a_hidden_password_behind_a_one_letter_scheme(self) -> None:
        """Ensure only a one-letter scheme with no host part passes as a Windows drive."""
        assert redacted_location("x://user:hunter2/do-not-print@files.example.com/a") is None

    @pytest.mark.parametrize(
        ("location", "printed"),
        [
            pytest.param(
                "https://user:hunter2@files.example.com/orders.csv",
                "https://files.example.com/orders.csv",
                id="user-part",
            ),
            pytest.param("C:\\me@corp\\orders.csv", "C:\\me@corp\\orders.csv", id="windows-path"),
        ],
    )
    def test_it_prints_a_location_whose_at_sign_is_unambiguous(
        self, location: str, printed: str
    ) -> None:
        """Ensure an `@` in a user part or in a Windows path still prints as before."""
        assert redacted_location(location) == printed


class TestDuckDBConfig:
    """Validate the settings a DuckDB or MotherDuck source reads a table or query with."""

    def test_it_reads_a_table_or_runs_a_query(self) -> None:
        """Ensure either way of naming the rows is accepted on its own."""
        by_table = DuckDBConfig(database="warehouse.duckdb", table="main.orders")
        by_query = DuckDBConfig(database="md:sales", query="SELECT * FROM orders")

        assert by_table.type == "duckdb"
        assert (by_table.table, by_table.query) == ("main.orders", None)
        assert (by_query.table, by_query.query) == (None, "SELECT * FROM orders")

    @pytest.mark.parametrize(
        "fields",
        [
            pytest.param({}, id="neither"),
            pytest.param({"table": "orders", "query": "SELECT 1"}, id="both"),
        ],
    )
    def test_it_requires_exactly_one_of_table_or_query(self, fields: dict[str, str]) -> None:
        """Ensure a source never leaves open which rows it reads."""
        with pytest.raises(ValidationError, match="set exactly one"):
            DuckDBConfig.model_validate({"database": "warehouse.duckdb", **fields})

    @pytest.mark.parametrize(
        ("database", "motherduck"),
        [
            pytest.param("md:sales", True, id="md"),
            pytest.param("MD:sales", True, id="md-uppercase"),
            pytest.param("motherduck:sales", True, id="motherduck"),
            pytest.param("md:", True, id="default-database"),
            pytest.param("warehouse.duckdb", False, id="file"),
            pytest.param("data/md.duckdb", False, id="file-named-md"),
            pytest.param("motherduc\u212a:sales", False, id="kelvin-sign"),
        ],
    )
    def test_it_tells_motherduck_from_a_file(self, database: str, motherduck: bool) -> None:
        """Ensure only the `md:` and `motherduck:` prefixes name a MotherDuck database."""
        assert DuckDBConfig(database=database, table="t").is_motherduck is motherduck

    @pytest.mark.parametrize(
        "database",
        [
            pytest.param("sqlite:warehouse.db", id="sqlite"),
            pytest.param("SQLITE:warehouse.db", id="sqlite-uppercase"),
            pytest.param("sqlite:/elsewhere/warehouse.db", id="sqlite-absolute"),
            pytest.param("sqlite:../warehouse.db", id="sqlite-relative"),
            pytest.param("sqlite_scanner:warehouse.db", id="extension-name"),
            pytest.param("postgres:host=db.internal port=5432", id="postgres"),
            pytest.param("postgres_scanner:host=db.internal", id="postgres-extension-name"),
            pytest.param("mysql:host=db.internal user=u", id="mysql"),
            pytest.param("ducklake:metadata.ducklake", id="ducklake"),
            pytest.param("duckdb:warehouse.duckdb", id="duckdb"),
            pytest.param("1ab:x", id="digit-first"),
            pytest.param("data:warehouse.duckdb", id="folder-with-a-colon"),
            pytest.param("postgres:", id="prefix-alone"),
        ],
    )
    def test_it_refuses_a_database_duckdb_opens_through_an_extension(self, database: str) -> None:
        """Ensure a `database` that would make DuckDB load an extension is refused, value unsaid.

        DuckDB reads two or more ASCII letters, digits, or underscores before a
        colon as the extension that opens the database, and loads it before
        any setting of the connection applies.
        """
        with pytest.raises(ValidationError, match="open it through an extension") as refused:
            DuckDBConfig(database=database, table="t")

        assert database not in str(refused.value)

    @pytest.mark.parametrize(
        "database",
        [
            pytest.param("file://host/data/warehouse.duckdb", id="host"),
            pytest.param("file://LOCALHOST/data/warehouse.duckdb", id="localhost-uppercase"),
            pytest.param("file://localhost/data/warehouse.duckdb", id="localhost"),
            pytest.param("file://host:22/data/warehouse.duckdb", id="host-and-port"),
            pytest.param("file://%2e%2e/data/warehouse.duckdb", id="escaped-host"),
            pytest.param("file:///data/warehouse.duckdb", id="empty-host"),
            pytest.param("file:////host/data/warehouse.duckdb", id="four-slashes"),
            pytest.param("file:///data/%2e%2e/warehouse.duckdb", id="escape"),
            pytest.param("file:///data/warehouse.duckdb#/../x.duckdb", id="fragment"),
            pytest.param("file:/data/warehouse.duckdb", id="one-slash"),
            pytest.param("file:warehouse.duckdb", id="no-slash"),
            pytest.param("FILE:///data/warehouse.duckdb", id="uppercase"),
        ],
    )
    def test_it_refuses_a_file_uri(self, database: str) -> None:
        """Ensure a `file:` URI is refused, value unsaid, since DuckDB reads it as no parser does.

        DuckDB opens `file://host/x` as `/host/x` and keeps a `%` escape, a
        `?`, or a `#` in the name, so a check of the URI's path reads another file.
        """
        with pytest.raises(ValidationError, match="is a file: URI") as refused:
            DuckDBConfig(database=database, table="t")

        assert database not in str(refused.value)

    @pytest.mark.parametrize(
        "database",
        [
            pytest.param("warehouse.duckdb", id="relative"),
            pytest.param("./data:2026/warehouse.duckdb", id="colon-after-a-dot"),
            pytest.param("C:/data/warehouse.duckdb", id="drive-letter"),
            pytest.param("C:\\data\\warehouse.duckdb", id="drive-letter-backslash"),
            pytest.param("s3://bucket/warehouse.duckdb", id="url"),
            pytest.param("motherduc\u212a:x", id="kelvin-sign"),
            pytest.param("a-b:x", id="hyphen"),
            pytest.param("md:sales", id="motherduck"),
            pytest.param("~/warehouse.duckdb", id="home"),
            pytest.param(f"~{os.sep}warehouse.duckdb", id="home-and-separator"),
            pytest.param("~", id="home-alone"),
            pytest.param("data/~name/warehouse.duckdb", id="tilde-inside"),
        ],
    )
    def test_it_takes_a_database_duckdb_opens_without_an_extension(self, database: str) -> None:
        """Ensure a path, a drive letter, or a MotherDuck database is no extension prefix."""
        assert DuckDBConfig(database=database, table="t").database == database

    @pytest.mark.parametrize(
        "database",
        [
            pytest.param("~daemon/warehouse.duckdb", id="user"),
            pytest.param("~postgres/../../data/warehouse.duckdb", id="user-and-parent"),
            pytest.param("~_name/warehouse.duckdb", id="underscore"),
            pytest.param("~~/warehouse.duckdb", id="two-tildes"),
            pytest.param("~.duckdb", id="file-name"),
        ],
    )
    def test_it_refuses_a_user_home_in_a_database(self, database: str) -> None:
        """Ensure `~name` is refused, value unsaid, since DuckDB and Python read it apart.

        DuckDB adds the text after `~` to the home folder, so `~daemon/x` opens
        `<home>daemon/x`, while Python and the MCP server's check read daemon's home.
        """
        with pytest.raises(ValidationError, match="starts with ~ and a name") as refused:
            DuckDBConfig(database=database, table="t")

        assert database not in str(refused.value)

    @pytest.mark.skipif(sys.platform == "win32", reason="a backslash separates folders on Windows")
    def test_it_refuses_a_tilde_and_a_backslash_on_posix(self) -> None:
        """Ensure a backslash after `~` is refused where it is part of a name, as in a user's name."""
        with pytest.raises(ValidationError, match="starts with ~ and a name"):
            DuckDBConfig(database="~\\warehouse.duckdb", table="t")

    def test_it_takes_a_token_for_motherduck_only(self) -> None:
        """Ensure a token set on a file is refused rather than silently unused."""
        with pytest.raises(ValidationError, match="for an md: database"):
            DuckDBConfig(database="warehouse.duckdb", table="t", motherduck_token=_SECRET)

    @pytest.mark.parametrize(
        "database",
        [
            pytest.param("md:sales?motherduck_token=abc123", id="motherduck-token"),
            pytest.param("md:sales?token=abc123", id="token"),
            pytest.param("MotherDuck:sales?MotherDuck_Token=abc123", id="mixed-case"),
        ],
    )
    def test_it_refuses_a_token_inside_the_database_string(self, database: str) -> None:
        """Ensure a token never sits in `database`, which is printed and logged, nor in the error."""
        with pytest.raises(ValidationError, match="rather than in 'database'") as exc_info:
            DuckDBConfig(database=database, table="t")

        assert "abc123" not in str(exc_info.value)

    def test_it_accepts_a_file_whose_name_mentions_a_token(self) -> None:
        """Ensure the token check reads a MotherDuck string's parameters, not every path."""
        assert DuckDBConfig(database="data/tokens.duckdb", table="t").database == (
            "data/tokens.duckdb"
        )

    @pytest.mark.parametrize("database", [":memory:", ":memory:scratch", ":MEMORY:"])
    def test_it_refuses_an_in_memory_database(self, database: str) -> None:
        """Ensure a new, empty database is not mistaken for one that holds the rows."""
        with pytest.raises(ValidationError, match="new, empty database"):
            DuckDBConfig(database=database, query="SELECT 1 AS id")

    @pytest.mark.parametrize(
        "table",
        [
            pytest.param("orders; DROP TABLE orders", id="statement"),
            pytest.param("a.b.c.d", id="four-segments"),
            pytest.param('"orders"', id="quoted"),
        ],
    )
    def test_it_rejects_a_table_outside_the_allowlist(self, table: str) -> None:
        """Ensure a table name can never carry SQL of its own."""
        with pytest.raises(ValidationError, match="should match pattern"):
            DuckDBConfig(database="warehouse.duckdb", table=table)

    def test_it_reads_rows_locally_unless_told_to_push_down(self) -> None:
        """Ensure a DuckDB source compares in Polars until it opts in, on a table only."""
        assert DuckDBConfig(database="warehouse.duckdb", table="t").pushdown is False
        assert DuckDBConfig(database="md:sales", table="t", pushdown=True).pushdown is True
        with pytest.raises(ValidationError, match="set 'table' rather than 'query'"):
            DuckDBConfig(database="warehouse.duckdb", query="SELECT 1 AS id", pushdown=True)

    def test_it_takes_pushdown_as_a_real_boolean(self) -> None:
        """Ensure a quoted `"true"` is not quietly read as a switch."""
        with pytest.raises(ValidationError, match="valid boolean"):
            DuckDBConfig(database="warehouse.duckdb", table="t", pushdown="true")  # type: ignore[arg-type]

    def test_it_is_frozen_and_forbids_unknown_fields(self) -> None:
        """Ensure a typo fails at load time and a loaded source cannot change."""
        with pytest.raises(ValidationError, match="Extra inputs are not permitted"):
            DuckDBConfig(database="warehouse.duckdb", table="t", tabel="t")  # type: ignore[call-arg]

        config = DuckDBConfig(database="warehouse.duckdb", table="t")
        with pytest.raises(ValidationError, match="frozen"):
            config.table = "other"  # type: ignore[misc]


class TestDiffSummaryCalculations:
    """Validate the computed properties and report generation in the execution summary."""

    def test_it_calculates_aggregated_match_metrics_accurately(self) -> None:
        """Ensure math logic for mismatch ratios and match percentages is correct."""
        summary = DiffSummary(
            total_rows_source=100,
            total_rows_target=110,
            added_count=10,
            removed_count=5,
            changed_count=5,
            is_match=False,
        )

        assert summary.total_mismatches == 20  # 10 + 5 + 5
        assert summary.mismatch_ratio == 0.2  # 20 / 100
        assert summary.match_rate_percentage == 80.0  # (1 - 0.2) * 100
        assert summary.volume_shift == 10  # 110 - 100

    def test_the_match_rate_stays_at_zero_when_mismatches_outnumber_source_rows(self) -> None:
        """Ensure keys that never meet read 0%, not -100%, while the ratio keeps its value."""
        summary = DiffSummary(
            total_rows_source=2,
            total_rows_target=2,
            added_count=2,
            removed_count=2,
            changed_count=0,
            is_match=False,
        )

        assert summary.mismatch_ratio == 2.0
        assert summary.match_rate_percentage == 0.0
        assert "Match Rate:    0.0% (4 issues over 2 source rows)\n" in summary.report_summary

    def test_the_match_rate_says_what_it_divides(self) -> None:
        """Ensure a rate of 0% beside a matching row reads as issues over source rows."""
        summary = DiffSummary(
            total_rows_source=3,
            total_rows_target=3,
            added_count=1,
            removed_count=1,
            changed_count=1,
            is_match=False,
        )

        assert "Match Rate:    0.0% (3 issues over 3 source rows)\n" in summary.report_summary

    def test_the_match_rate_never_rounds_to_all_while_a_row_differs(self) -> None:
        """Ensure one changed row in ten million cannot print 100.0% beside FAILED."""
        summary = DiffSummary(
            total_rows_source=10_000_000,
            total_rows_target=10_000_000,
            added_count=0,
            removed_count=0,
            changed_count=1,
            is_match=False,
        )

        assert summary.match_rate_percentage == 99.99
        assert "Status:        FAILED\n" in summary.report_summary
        assert (
            "Match Rate:    99.99% (1 issue over 10,000,000 source rows)\n"
            in summary.report_summary
        )

    def test_it_generates_a_valid_markdown_report_summary(self) -> None:
        """Ensure the report_summary property produces the expected formatted string."""
        summary = DiffSummary(
            total_rows_source=10,
            total_rows_target=10,
            added_count=0,
            removed_count=0,
            changed_count=0,
            is_match=True,
            compared_columns=["amount", "status"],
        )

        assert summary.is_complete_match is True
        assert summary.report_summary == (
            "Veridelta Execution Summary\n"
            "===========================\n"
            "Status:        PASSED (Perfect Match)\n"
            "Match Rate:    100.0% (0 issues over 10 source rows)\n"
            "Source Rows:   10\n"
            "Target Rows:   10\n"
            "Volume Shift:  +0 rows\n"
            "\n"
            "Row-Level Discrepancies:\n"
            "---------------------------\n"
            "Added:         0\n"
            "Removed:       0\n"
            "Changed:       0\n"
            "Total Issues:  0\n"
            "\n"
            "Columns:\n"
            "---------------------------\n"
            "Compared:      2 (amount, status)\n"
            "Ignored:       0\n"
            "Source Only:   0\n"
            "Target Only:   0\n"
        )

    @pytest.mark.parametrize(
        ("scope", "status"),
        [
            pytest.param({"accepted_count": 4}, "PASSED (4 rows of drift accepted)", id="accepted"),
            pytest.param(
                {"accepted_count": 1}, "PASSED (1 row of drift accepted)", id="one-accepted"
            ),
            pytest.param(
                {"ignored_columns": ["updated_at"]}, "PASSED (1 column not compared)", id="ignored"
            ),
            pytest.param(
                {"source_only_columns": ["a"], "target_only_columns": ["b"]},
                "PASSED (2 columns not compared)",
                id="one-sided",
            ),
            pytest.param(
                {"accepted_count": 4, "ignored_columns": ["a"], "source_only_columns": ["b"]},
                "PASSED (4 rows of drift accepted, 2 columns not compared)",
                id="both",
            ),
        ],
    )
    def test_perfect_match_is_claimed_only_when_nothing_was_set_aside(
        self, scope: dict[str, Any], status: str
    ) -> None:
        """Ensure accepted drift and columns left out replace `(Perfect Match)` in the status."""
        summary = DiffSummary(
            total_rows_source=5,
            total_rows_target=5,
            added_count=0,
            removed_count=0,
            changed_count=0,
            is_match=True,
            **scope,
        )

        assert summary.is_perfect_match is True
        assert summary.is_complete_match is False
        assert f"Status:        {status}\n" in summary.report_summary
        assert "Perfect Match" not in summary.report_summary

    def test_a_run_with_drift_keeps_its_plain_status_whatever_was_left_out(self) -> None:
        """Ensure the status of a run with drift is the verdict alone, with the scope below it."""
        summary = DiffSummary(
            total_rows_source=5,
            total_rows_target=5,
            added_count=0,
            removed_count=0,
            changed_count=1,
            is_match=True,
            threshold=0.5,
            ignored_columns=["updated_at"],
            source_only_columns=["legacy"],
            target_only_columns=["loaded_at", "batch"],
        )

        report = summary.report_summary

        assert "Status:        PASSED\n" in report
        assert "Ignored:       1 (updated_at)\n" in report
        assert "Source Only:   1 (legacy)\n" in report
        assert "Target Only:   2 (loaded_at, batch)\n" in report
        assert summary.columns_not_compared == 4

    def test_it_counts_the_columns_past_the_first_ten_it_names(self) -> None:
        """Ensure a wide table's scope stays a line long, with the rest counted."""
        summary = DiffSummary(
            total_rows_source=1,
            total_rows_target=1,
            added_count=0,
            removed_count=0,
            changed_count=0,
            is_match=True,
            compared_columns=[f"c{number}" for number in range(1_012)],
        )

        assert (
            "Compared:      1,012 (c0, c1, c2, c3, c4, c5, c6, c7, c8, c9, and 1,002 more)\n"
            in summary.report_summary
        )

    def test_it_quotes_a_scope_column_a_terminal_would_act_on(self) -> None:
        """Ensure a header from the data cannot color the scope lines or start a command."""
        summary = DiffSummary(
            total_rows_source=1,
            total_rows_target=1,
            added_count=0,
            removed_count=0,
            changed_count=0,
            is_match=True,
            source_only_columns=["amt\n::error title=Forged::x \x1b[31mred"],
        )

        report = summary.report_summary

        assert "Source Only:   1 ('amt\\n::error title=Forged::x \\x1b[31mred')\n" in report
        assert "\x1b" not in report
        assert not any(line.lstrip().startswith("::") for line in report.splitlines())

    def test_it_omits_column_drifts_from_the_report_when_limit_is_zero(self) -> None:
        """Ensure setting report_limit to 0 safely truncates the markdown output."""
        summary = DiffSummary(
            total_rows_source=100,
            total_rows_target=100,
            added_count=0,
            removed_count=0,
            changed_count=5,
            column_mismatches={"status": 5, "amount": 2},
            is_match=True,
            report_limit=0,
            compared_columns=["status", "amount"],
            ignored_columns=["updated_at"],
        )

        # The base report should exist, but the column breakdown should be completely absent
        assert "Veridelta Execution Summary" in summary.report_summary
        assert "Top Column-Level Drifts" not in summary.report_summary
        assert "status" not in summary.report_summary
        # The scope keeps its counts, and names no column either.
        assert "Compared:      2\n" in summary.report_summary
        assert "Ignored:       1\n" in summary.report_summary
        assert "updated_at" not in summary.report_summary

    def test_it_includes_and_sorts_column_drifts_up_to_the_report_limit(self) -> None:
        """Ensure the summary correctly formats, sorts, and truncates column mismatches."""
        summary = DiffSummary(
            total_rows_source=1000,
            total_rows_target=1000,
            added_count=0,
            removed_count=0,
            changed_count=100,
            is_match=False,
            report_limit=2,  # Restrict to only the top 2
            column_mismatches={
                "minor_drift": 5,
                "massive_drift": 80,
                "moderate_drift": 15,
                "tiny_drift": 1,
            },
        )

        report = summary.report_summary

        assert "Top Column-Level Drifts:" in report

        assert "- massive_drift: 80 mismatches" in report
        assert "- moderate_drift: 15 mismatches" in report

        assert "minor_drift" not in report
        assert "tiny_drift" not in report

        assert report.find("massive_drift") < report.find("moderate_drift")

    @pytest.mark.parametrize(
        ("count", "shift", "drift_line", "shift_line"),
        [
            pytest.param(1, 1, "- status: 1 mismatch\n", "Volume Shift:  +1 row\n", id="one"),
            pytest.param(
                1, -1, "- status: 1 mismatch\n", "Volume Shift:  -1 row\n", id="minus-one"
            ),
            pytest.param(2, 0, "- status: 2 mismatches\n", "Volume Shift:  +0 rows\n", id="other"),
        ],
    )
    def test_it_counts_one_in_the_singular(
        self, count: int, shift: int, drift_line: str, shift_line: str
    ) -> None:
        """Ensure the report reads "1 mismatch" and "+1 row", as a reader would write them."""
        summary = DiffSummary(
            total_rows_source=10,
            total_rows_target=10 + shift,
            added_count=max(shift, 0),
            removed_count=max(-shift, 0),
            changed_count=count,
            is_match=False,
            column_mismatches={"status": count},
        )

        assert drift_line in summary.report_summary
        assert shift_line in summary.report_summary

    @pytest.mark.parametrize(
        ("name", "written"),
        [
            pytest.param(
                "amt\n::error title=Forged::x \x1b[31mred",
                "'amt\\n::error title=Forged::x \\x1b[31mred'",
                id="line-break-and-escape",
            ),
            pytest.param("::error title=Forged::x", "'::error title=Forged::x'", id="workflow"),
            pytest.param("amt ##[add-mask]x", "'amt ##\\x5badd-mask]x'", id="legacy-command"),
        ],
    )
    def test_it_quotes_a_column_name_a_terminal_would_act_on(self, name: str, written: str) -> None:
        """Ensure a header from the data cannot start a line, color it, or hold `##[`."""
        summary = DiffSummary(
            total_rows_source=2,
            total_rows_target=2,
            added_count=0,
            removed_count=0,
            changed_count=1,
            is_match=False,
            column_mismatches={name: 1},
        )

        report = summary.report_summary

        assert f"- {written}: 1 mismatch\n" in report
        assert "\x1b" not in report
        assert "##[" not in report
        assert not any(line.lstrip().startswith("::") for line in report.splitlines())


class TestDiffResultRowAccess:
    """Validate row-level access to the discrepancies behind the summary."""

    @staticmethod
    def _run() -> DiffResult:
        """Run a two-column comparison with drift in each column.

        Returns:
            DiffResult: Result carrying the changed rows.
        """
        src = pl.DataFrame({"id": [1, 2, 3], "status": ["A", "B", "C"], "amount": [10, 20, 30]})
        tgt = pl.DataFrame({"id": [1, 2, 3], "status": ["A", "X", "C"], "amount": [10, 20, 99]})
        return DiffEngine(DiffConfig(primary_keys=["id"]), src.lazy(), tgt.lazy()).run()

    def test_it_exposes_the_frames_behind_the_counts(self) -> None:
        """Ensure the rows the engine already materialized are reachable."""
        src = pl.DataFrame({"id": [1, 2], "val": ["A", "B"]})
        tgt = pl.DataFrame({"id": [2, 3], "val": ["CHANGED", "C"]})

        result = DiffEngine(DiffConfig(primary_keys=["id"]), src.lazy(), tgt.lazy()).run()

        assert result.added.height == result.summary.added_count == 1
        assert result.removed.height == result.summary.removed_count == 1
        assert result.changed.height == result.summary.changed_count == 1
        assert result.primary_keys == ("id",)
        assert result.keys_only is False

    def test_it_isolates_the_rows_where_one_column_drifted(self) -> None:
        """Ensure get_mismatches narrows to a single column's disagreements."""
        mismatches = self._run().get_mismatches("amount")

        assert mismatches.columns == ["id", "amount_source", "amount_target"]
        assert mismatches.to_dicts() == [{"id": 3, "amount_source": 30, "amount_target": 99}]

    def test_it_excludes_rows_that_drifted_only_in_another_column(self) -> None:
        """Ensure a row changed elsewhere does not appear under this column.

        The changed frame holds every row with any drift, so filtering on the
        wrong flag would report row 3 as a status mismatch.
        """
        mismatches = self._run().get_mismatches("status")

        assert mismatches.to_dicts() == [{"id": 2, "status_source": "B", "status_target": "X"}]

    def test_it_rejects_a_column_that_was_not_compared(self) -> None:
        """Ensure a mistyped or excluded column fails loudly."""
        with pytest.raises(ConfigError, match="was not compared"):
            self._run().get_mismatches("amont")

    def test_it_rejects_an_ignored_column(self) -> None:
        """Ensure an ignored column is reported as uncompared, not as clean."""
        src = pl.DataFrame({"id": [1], "val": ["A"], "audit": ["x"]})
        tgt = pl.DataFrame({"id": [1], "val": ["A"], "audit": ["y"]})
        config = DiffConfig(
            primary_keys=["id"], rules=[DiffRule(column_names=["audit"], ignore=True)]
        )

        result = DiffEngine(config, src.lazy(), tgt.lazy()).run()

        assert result.compared_columns == ("val",)
        with pytest.raises(ConfigError, match="was not compared"):
            result.get_mismatches("audit")

    def test_it_names_the_column_by_its_target_name_after_a_rename(self) -> None:
        """Ensure a renamed column is addressed the way the target spells it."""
        src = pl.DataFrame({"legacy_id": [1], "val": ["A"]})
        tgt = pl.DataFrame({"user_id": [1], "val": ["B"]})
        config = DiffConfig(
            primary_keys=["user_id"],
            rules=[DiffRule(column_names=["legacy_id"], rename_to="user_id")],
        )

        result = DiffEngine(config, src.lazy(), tgt.lazy()).run()

        assert result.compared_columns == ("val",)
        assert result.get_mismatches("val").height == 1

    def test_it_returns_an_empty_frame_for_a_clean_column(self) -> None:
        """Ensure a compared column with no drift yields zero rows, not an error."""
        src = pl.DataFrame({"id": [1, 2], "val": ["A", "B"], "note": ["x", "CHANGED"]})
        tgt = pl.DataFrame({"id": [1, 2], "val": ["A", "B"], "note": ["x", "y"]})

        result = DiffEngine(DiffConfig(primary_keys=["id"]), src.lazy(), tgt.lazy()).run()

        assert result.get_mismatches("val").height == 0
        assert result.get_mismatches("note").height == 1

    def test_it_converts_the_changed_rows_to_pandas(self) -> None:
        """Ensure notebook users can reach the drift without exporting artifacts."""
        pytest.importorskip("pandas")

        frame = self._run().to_pandas()

        assert list(frame.columns)[:1] == ["id"]
        assert len(frame) == 2

    def test_it_explains_a_missing_pandas_install(self, mocker: MockerFixture) -> None:
        """Ensure the optional dependency surfaces as a Veridelta error.

        Polars raises a bare `ModuleNotFoundError` here, which reaches a CLI or
        notebook user as an unhandled traceback rather than as guidance.
        """
        mocker.patch.object(pl.DataFrame, "to_pandas", side_effect=ImportError("no pandas"))

        with pytest.raises(ConfigError, match="requires pandas and pyarrow"):
            self._run().to_pandas()


class TestValueMapProposalModels:
    """Validate the evidence and rules a value_map proposal carries."""

    def test_it_reports_confidence_as_the_share_of_rows_that_agree(self) -> None:
        """Ensure 999 agreeing rows out of 1,000 read as 99.9%, in Python and in JSON."""
        entry = ValueMapEntry(source_value="M", target_value="Male", rows=1000, agreeing_rows=999)

        assert entry.confidence == 0.999
        assert entry.model_dump(mode="json")["confidence"] == 0.999

    def test_it_is_frozen(self) -> None:
        """Ensure evidence cannot be edited after the engine reports it."""
        entry = ValueMapEntry(source_value="M", target_value="Male", rows=5, agreeing_rows=5)

        with pytest.raises(ValidationError, match="frozen"):
            entry.rows = 6  # type: ignore[misc]

    @pytest.mark.parametrize(
        ("rows", "agreeing_rows", "message"),
        [
            pytest.param(0, 1, "greater than or equal to 1", id="no-rows"),
            pytest.param(5, 0, "greater than or equal to 1", id="nothing-agrees"),
            pytest.param(5, 6, "cannot exceed", id="more-agree-than-exist"),
        ],
    )
    def test_it_rejects_counts_that_cannot_happen(
        self, rows: int, agreeing_rows: int, message: str
    ) -> None:
        """Ensure a share above one or an empty entry cannot be constructed."""
        with pytest.raises(ValidationError, match=message):
            ValueMapEntry(
                source_value="M", target_value="Male", rows=rows, agreeing_rows=agreeing_rows
            )

    def test_it_renders_a_standalone_rule_for_the_column(self) -> None:
        """Ensure the proposed map becomes a rule a configuration can hold as written."""
        proposal = ValueMapProposal(
            column="gender",
            value_map={"F": "Female", "M": "Male"},
            entries=(
                ValueMapEntry(source_value="M", target_value="Male", rows=5, agreeing_rows=5),
            ),
            governing_rule_index=0,
        )

        rule = proposal.to_rule()

        assert rule.model_dump(exclude_none=True, exclude_defaults=True) == {
            "column_names": ["gender"],
            "value_map": {"F": "Female", "M": "Male"},
        }


class TestDiffSummaryThreshold:
    """Validate the threshold a summary carries beside its verdict."""

    def _summary(self, **overrides: object) -> DiffSummary:
        """Build a clean summary of one row, overridable per field."""
        fields: dict[str, object] = {
            "total_rows_source": 1,
            "total_rows_target": 1,
            "added_count": 0,
            "removed_count": 0,
            "changed_count": 0,
            "is_match": True,
        }
        fields.update(overrides)
        return DiffSummary.model_validate(fields)

    def test_it_defaults_to_zero_and_prints_with_the_counts(self) -> None:
        """Ensure a summary built without a threshold reads as the strictest, and the JSON names it."""
        summary = self._summary()

        assert summary.threshold == 0.0
        assert summary.model_dump(mode="json")["threshold"] == 0.0

    @pytest.mark.parametrize("threshold", [-0.1, 1.5])
    def test_it_stays_between_zero_and_one(self, threshold: float) -> None:
        """Ensure a threshold outside the configuration's range is refused, as the configuration refuses it."""
        with pytest.raises(ValidationError, match="threshold"):
            self._summary(threshold=threshold)

    def test_a_run_carries_the_threshold_its_verdict_was_held_to(self) -> None:
        """Ensure the summary names the configuration's threshold, so a report can say what passed."""
        config = DiffConfig(primary_keys=["id"], threshold=0.5)
        source = pl.LazyFrame({"id": [1, 2, 3, 4]})
        target = pl.LazyFrame({"id": [1, 2, 3, 5]})

        summary = DiffEngine(config, source, target).run().summary

        assert summary.threshold == 0.5
        assert summary.mismatch_ratio == 0.5
        assert summary.is_match
