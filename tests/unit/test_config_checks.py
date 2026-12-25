# Copyright 2026 The Veridelta Contributors
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for `DiffEngine.check_configs`, the offline half of `veridelta validate`.

`DiffEngine.read_schema` reads one side's columns the way the live half of the
check does, so its tests sit here too.
"""

from pathlib import Path
from typing import Any, get_args
from unittest.mock import MagicMock, call

import polars as pl
import pytest
from pytest_mock import MockerFixture

from veridelta._checks import _EXTRA_PROBES
from veridelta.connectors.sql import (
    SQLDialect,
    SQLPushdownCompiler,
    compile_postgres_columns_query,
)
from veridelta.engine import DiffEngine
from veridelta.exceptions import ConfigError, ConnectorError
from veridelta.models import (
    ConfigFinding,
    DatabaseConfig,
    DatabricksConfig,
    DeltaLakeConfig,
    DiffConfig,
    DiffRule,
    DuckDBConfig,
    IcebergConfig,
    SnowflakeConfig,
    SourceConfig,
    SourceRef,
)

pytestmark = [pytest.mark.unit, pytest.mark.fast]


def _snowflake(table: str, **overrides: Any) -> SnowflakeConfig:
    """Build a Snowflake side on one shared connection."""
    fields: dict[str, Any] = {
        "account": "xy12345",
        "user": "analyst",
        "warehouse": "COMPUTE_WH",
        "database": "ANALYTICS",
        "schema_name": "PUBLIC",
        "table": table,
        **overrides,
    }
    return SnowflakeConfig(**fields)


def _databricks(table: str) -> DatabricksConfig:
    """Build a Databricks side."""
    return DatabricksConfig(
        server_hostname="adb.azuredatabricks.net",
        http_path="/sql/1.0/warehouses/abc",
        catalog="main",
        schema_name="default",
        table=table,
    )


_CSV = SourceConfig(path="a.csv")
_PARQUET = SourceConfig(path="b.parquet", format="parquet")


def _check(
    source: SourceRef,
    target: SourceRef,
    *,
    schemas: bool = False,
    quote_data: bool = True,
    **diff: Any,
) -> list[tuple[str, str]]:
    """Run the checks and flatten each finding to (severity, message)."""
    config = DiffConfig(**{"primary_keys": ["id"], **diff})
    return [
        (finding.severity, finding.message)
        for finding in DiffEngine.check_configs(
            config, source, target, schemas=schemas, quote_data=quote_data
        )
    ]


@pytest.fixture
def drivers(mocker: MockerFixture) -> None:
    """Install stand-ins for every optional driver, so only the check under test fires."""
    mocker.patch("veridelta.connectors.warehouse.snowflake_connector", object())
    mocker.patch("veridelta.connectors.warehouse.databricks_sql", object())
    mocker.patch("veridelta.connectors.database.connectorx", object())
    mocker.patch("veridelta._reading.fastexcel", object())
    mocker.patch("veridelta._matching.rapidfuzz_distance", object())
    mocker.patch("veridelta._checks.find_spec", return_value=object())


@pytest.mark.usefixtures("drivers")
class TestConfigChecks:
    """Validate what `check_configs` reports, and that it never connects."""

    def test_it_finds_nothing_wrong_with_a_plain_file_pair(self) -> None:
        """Ensure a configuration that will run reports no findings."""
        assert _check(_CSV, _PARQUET) == []

    def test_it_reports_a_pair_no_engine_can_compare(self, mocker: MockerFixture) -> None:
        """Ensure pairing errors surface as findings, before any connector is built."""
        connector = mocker.patch("veridelta._warehouses.SnowflakeConnector")

        findings = _check(_snowflake("SRC"), _CSV)

        assert findings == [
            ("error", "Mixed file/lakehouse/database and warehouse backends are unsupported.")
        ]
        connector.assert_not_called()

    def test_it_reports_a_table_compared_with_itself(self) -> None:
        """Ensure the same-table refusal reads the same as it does in a run."""
        [(severity, message)] = _check(_snowflake("SRC"), _snowflake("SRC"))

        assert severity == "error"
        assert "both name the same table 'SRC'" in message

    @pytest.mark.parametrize(
        ("source", "patched", "extra"),
        [
            pytest.param(
                SourceConfig(path="a.xlsx", format="excel"),
                "veridelta._reading.fastexcel",
                "excel",
                id="excel",
            ),
            pytest.param(
                DatabaseConfig(uri="sqlite:///legacy.db", table="orders"),
                "veridelta.connectors.database.connectorx",
                "database",
                id="database",
            ),
            pytest.param(
                DuckDBConfig(database="warehouse.duckdb", table="orders"),
                "veridelta.connectors.duckdb.duckdb",
                "duckdb",
                id="duckdb",
            ),
        ],
    )
    def test_it_reports_a_missing_extra(
        self, mocker: MockerFixture, source: SourceRef, patched: str, extra: str
    ) -> None:
        """Ensure a side whose reader is not installed fails here instead of mid-run."""
        mocker.patch(patched, None)

        assert _check(source, _CSV) == [
            (
                "error",
                f"Reading the source needs the optional '{extra}' extra, which is not "
                f"installed. Install it with: pip install 'veridelta[{extra}]', or with uv: "
                f"uv add 'veridelta[{extra}]'",
            )
        ]

    def test_it_knows_the_extra_of_every_connection_type(self) -> None:
        """Ensure each source type but a file names its extra, so a new one cannot fail mid-check."""
        union, _ = get_args(SourceRef)

        assert set(_EXTRA_PROBES) == set(get_args(union)) - {SourceConfig}

    @pytest.mark.parametrize(
        ("source", "module", "extra"),
        [
            pytest.param(
                DeltaLakeConfig(table_uri="s3://lake/a"), "deltalake", "delta", id="delta"
            ),
            pytest.param(
                IcebergConfig(table_uri="s3://lake/a/metadata.json"),
                "pyiceberg",
                "iceberg",
                id="iceberg",
            ),
        ],
    )
    def test_it_looks_up_lakehouse_extras_without_importing_them(
        self, mocker: MockerFixture, source: SourceRef, module: str, extra: str
    ) -> None:
        """Ensure a lakehouse reader is found by name, so checking never imports it."""
        find_spec = mocker.patch("veridelta._checks.find_spec", return_value=None)

        [(severity, message)] = _check(source, _CSV)

        assert severity == "error"
        assert f"'veridelta[{extra}]'" in message
        find_spec.assert_called_once_with(module)

    @pytest.mark.parametrize(
        ("source", "target", "patched", "extra"),
        [
            pytest.param(
                _snowflake("SRC"),
                _snowflake("TGT"),
                "veridelta.connectors.warehouse.snowflake_connector",
                "snowflake",
                id="snowflake",
            ),
            pytest.param(
                _databricks("main.default.src"),
                _databricks("main.default.tgt"),
                "veridelta.connectors.warehouse.databricks_sql",
                "databricks",
                id="databricks",
            ),
        ],
    )
    def test_it_reports_a_missing_warehouse_extra_once(
        self,
        mocker: MockerFixture,
        source: SourceRef,
        target: SourceRef,
        patched: str,
        extra: str,
    ) -> None:
        """Ensure both sides needing one extra make one finding that names both."""
        mocker.patch(patched, None)

        assert _check(source, target) == [
            (
                "error",
                f"Reading the source and target needs the optional '{extra}' extra, which "
                f"is not installed. Install it with: pip install 'veridelta[{extra}]', or with "
                f"uv: uv add 'veridelta[{extra}]'",
            )
        ]

    def test_it_reports_a_similarity_rule_without_the_fuzzy_extra(
        self, mocker: MockerFixture
    ) -> None:
        """Ensure a local run's scorer is checked for each rule that needs it."""
        mocker.patch("veridelta._matching.rapidfuzz_distance", None)
        rules = [
            DiffRule(column_names=["amount"], absolute_tolerance=0.1),
            DiffRule(column_names=["name"], max_levenshtein_distance=1),
            DiffRule(column_names=["city"], min_jaro_winkler_similarity=0.9),
        ]

        findings = _check(_CSV, _PARQUET, rules=rules)

        assert [severity for severity, _ in findings] == ["error", "error"]
        assert findings[0][1].startswith("rules[1], whose similarity limit a local run scores,")
        assert findings[1][1].startswith("rules[2], whose similarity limit a local run scores,")
        assert "uv add 'veridelta[fuzzy]'" in findings[0][1]

    def test_it_needs_no_scorer_where_the_warehouse_computes_edit_distance(
        self, mocker: MockerFixture
    ) -> None:
        """Ensure a pushdown run's Levenshtein limit, which compiles to SQL, needs no extra."""
        mocker.patch("veridelta._matching.rapidfuzz_distance", None)
        rules = [DiffRule(column_names=["NAME"], max_levenshtein_distance=1)]

        assert _check(_snowflake("SRC"), _snowflake("TGT"), rules=rules) == []

    def test_it_reports_a_regex_polars_cannot_compile_on_a_local_run(self) -> None:
        """Ensure a pattern Python accepts but Polars rejects fails here, not mid-run."""
        rules = [DiffRule(column_names=["name"], regex_replace={"(?<=Mr)\\.": "", "-": ""})]

        [(severity, message)] = _check(_CSV, _PARQUET, rules=rules)

        assert severity == "error"
        assert message.startswith("rules[0] regex_replace pattern '(?<=Mr)\\\\.' does not")
        assert "look-around" in message

    def test_it_warns_about_that_regex_on_a_warehouse_run(self) -> None:
        """Ensure pushdown only warns: the warehouse's own regex engine may accept it."""
        rules = [DiffRule(column_names=["NAME"], regex_replace={"(?<=Mr)\\.": ""})]

        [(severity, message)] = _check(_databricks("a"), _databricks("b"), rules=rules)

        assert severity == "warning"
        assert "warehouse's own regular expression engine" in message

    def test_it_warns_about_a_replacement_a_warehouse_cannot_write(self) -> None:
        """Ensure a group named in a replacement is flagged before a warehouse run refuses it."""
        rules = [DiffRule(column_names=["NAME"], regex_replace={"(?P<first>[A-Z])": "$first"})]

        [(severity, message)] = _check(_snowflake("SRC"), _snowflake("TGT"), rules=rules)

        assert severity == "warning"
        assert message.startswith("rules[0] regex_replace has no Snowflake spelling")
        assert "'$first'" in message

    def test_it_warns_about_settings_a_warehouse_refuses_by_column_type(self) -> None:
        """Ensure refusals that depend on stored names and types are warnings, in order."""
        rules = [
            DiffRule(column_names=["NAME"], min_jaro_winkler_similarity=0.9),
            DiffRule(column_names=["SEEN_AT"], datetime_format="%d %b %Y"),
            DiffRule(column_names=["BORN_ON"], datetime_format="%Y-%m-%d"),
        ]

        findings = _check(
            _snowflake("SRC"), _snowflake("TGT"), rules=rules, normalize_column_names=True
        )

        assert [severity for severity, _ in findings] == ["warning"] * 3
        assert findings[0][1].startswith("normalize_column_names is on.")
        assert findings[1][1].startswith("rules[0] sets min_jaro_winkler_similarity")
        assert findings[2][1].startswith("rules[1] datetime_format")
        assert "%b" in findings[2][1]
        assert "Snowflake" in findings[2][1]

    def test_it_warns_about_rules_postgres_cannot_push_down(self) -> None:
        """Ensure a Postgres pair hears about the settings its run would refuse."""
        uri = "postgresql://analyst@db.internal/sales"
        source = DatabaseConfig(uri=uri, table="src", pushdown=True)
        target = DatabaseConfig(uri=uri, table="tgt", pushdown=True)
        rules = [
            DiffRule(column_names=["seen_at"], datetime_format="%Y-%m-%d"),
            DiffRule(column_names=["name"], max_levenshtein_distance=1),
        ]

        findings = _check(source, target, rules=rules)

        assert [severity for severity, _ in findings] == ["warning", "warning"]
        assert findings[0][1].startswith("rules[0] datetime_format has no Postgres spelling")
        assert findings[1][1].startswith(
            "rules[1] max_levenshtein_distance has no Postgres spelling"
        )
        assert "pushdown: false" in findings[1][1]

    def test_it_warns_about_rules_sql_server_cannot_push_down(self) -> None:
        """Ensure a SQL Server pair hears about every setting its run would refuse."""
        uri = "mssql://analyst@db.internal/sales"
        source = DatabaseConfig(uri=uri, table="dbo.src", pushdown=True)
        target = DatabaseConfig(uri=uri, table="dbo.tgt", pushdown=True)
        rules = [
            DiffRule(column_names=["code"], regex_replace={"-": ""}),
            DiffRule(column_names=["seen_at"], datetime_format="%Y-%m-%d"),
            DiffRule(column_names=["name"], max_levenshtein_distance=1),
            DiffRule(column_names=["zip"], pad_zeros=5),
            DiffRule(column_names=["ratio"], cast_to="String"),
            DiffRule(column_names=["count"], cast_to="Int64"),
        ]

        findings = _check(source, target, rules=rules)

        assert [message.split(",")[0] for _, message in findings] == [
            "rules[0] regex_replace has no SQL Server spelling",
            "rules[1] datetime_format has no SQL Server spelling",
            "rules[2] max_levenshtein_distance has no SQL Server spelling",
            "rules[3] pad_zeros writes a column as text",
            "rules[4] cast_to writes a column as text",
        ]
        assert {severity for severity, _ in findings} == {"warning"}
        assert "six significant digits" in findings[3][1]

    def test_it_warns_about_rules_redshift_cannot_push_down(self) -> None:
        """Ensure a Redshift pair hears about a group reference and a float written as text."""
        uri = "redshift://analyst@cluster.internal:5439/dev"
        source = DatabaseConfig(uri=uri, table="public.src", pushdown=True)
        target = DatabaseConfig(uri=uri, table="public.tgt", pushdown=True)
        rules = [
            DiffRule(column_names=["code"], regex_replace={"(a)": "$1"}),
            DiffRule(column_names=["sku"], regex_replace={"-": ""}),
            DiffRule(column_names=["ratio"], cast_to="String"),
        ]

        findings = _check(source, target, rules=rules)

        assert [message.split(",")[0] for _, message in findings] == [
            "rules[0] regex_replace has no Redshift spelling",
            "rules[2] cast_to writes a column as text",
        ]
        assert "15 significant digits" in findings[1][1]

    def test_it_lets_other_backends_write_floats_as_text(self) -> None:
        """Ensure a backend that writes floats as Polars does hears nothing about it."""
        uri = "postgresql://analyst@db.internal/sales"
        source = DatabaseConfig(uri=uri, table="src", pushdown=True)
        target = DatabaseConfig(uri=uri, table="tgt", pushdown=True)
        rules = [
            DiffRule(column_names=["zip"], pad_zeros=5),
            DiffRule(column_names=["ratio"], cast_to="String"),
        ]

        assert _check(source, target, rules=rules) == []

    def test_it_warns_about_edit_distances_duckdb_cannot_push_down(self) -> None:
        """Ensure a DuckDB pair hears that its run would refuse an edit distance, and why."""
        source = DuckDBConfig(database="warehouse.duckdb", table="src", pushdown=True)
        target = DuckDBConfig(database="warehouse.duckdb", table="tgt", pushdown=True)
        rules = [DiffRule(column_names=["name"], max_levenshtein_distance=1)]

        [(severity, message)] = _check(source, target, rules=rules)

        assert severity == "warning"
        assert message.startswith("rules[0] max_levenshtein_distance has no DuckDB spelling")
        assert "counts UTF-8 bytes" in message

    @pytest.mark.parametrize(
        ("source", "target"),
        [
            pytest.param(
                DatabaseConfig(uri="postgresql://db.internal/sales", table="src", pushdown=True),
                DatabaseConfig(uri="postgresql://db.internal/sales", table="tgt"),
                id="database",
            ),
            pytest.param(
                DuckDBConfig(database="warehouse.duckdb", table="src"),
                DuckDBConfig(database="warehouse.duckdb", table="tgt", pushdown=True),
                id="duckdb",
            ),
        ],
    )
    def test_it_reports_a_pair_that_half_opts_into_pushdown(
        self, source: SourceRef, target: SourceRef
    ) -> None:
        """Ensure a pair with pushdown on one side only fails here, not at run time."""
        [(severity, message)] = _check(source, target)

        assert severity == "error"
        assert "Set pushdown on both sides" in message

    def test_it_reports_a_database_table_it_cannot_quote(self) -> None:
        """Ensure an unknown scheme with `table` fails here, and `query` is left alone."""
        findings = _check(
            DatabaseConfig(uri="exasol://analyst@db.internal/sales", table="orders"),
            DatabaseConfig(uri="exasol://analyst@db.internal/sales", query="SELECT 1"),
        )

        [(severity, message)] = findings
        assert severity == "error"
        assert message.startswith("source: 'table' needs a URI scheme")
        assert "'exasol'" in message

    def test_it_places_each_finding_at_its_setting(self, mocker: MockerFixture) -> None:
        """Ensure a finding about one setting names its path, and one about the pair names none."""
        mocker.patch("veridelta._matching.rapidfuzz_distance", None)
        rules = [
            DiffRule(column_names=["name"], regex_replace={"(?<=Mr)\\.": ""}),
            DiffRule(column_names=["city"], max_levenshtein_distance=1),
        ]
        local = DiffEngine.check_configs(
            DiffConfig(primary_keys=["id"], rules=rules), _CSV, _PARQUET
        )
        database = DiffEngine.check_configs(
            DiffConfig(primary_keys=["id"]),
            DatabaseConfig(uri="exasol://analyst@db.internal/sales", table="orders"),
            _CSV,
        )
        warehouse = DiffEngine.check_configs(
            DiffConfig(
                primary_keys=["ID"],
                normalize_column_names=True,
                rules=[
                    DiffRule(column_names=["NAME"], min_jaro_winkler_similarity=0.9),
                    DiffRule(column_names=["SEEN_AT"], datetime_format="%d %b %Y"),
                ],
            ),
            _snowflake("SRC"),
            _snowflake("TGT"),
        )
        mixed = DiffEngine.check_configs(DiffConfig(primary_keys=["id"]), _snowflake("SRC"), _CSV)

        assert [[place.path for place in finding.locations] for finding in local] == [
            [["rules", 0, "regex_replace"]],
            [["rules", 1]],
        ]
        assert [[place.path for place in finding.locations] for finding in database] == [
            [["source", "table"]]
        ]
        assert [[place.path for place in finding.locations] for finding in warehouse] == [
            [["normalize_column_names"]],
            [["rules", 0, "min_jaro_winkler_similarity"]],
            [["rules", 1, "datetime_format"]],
        ]
        assert [finding.locations for finding in mixed] == [[]]
        assert all(
            place.line is None and place.column is None and place.message is None
            for findings in (local, database, warehouse)
            for finding in findings
            for place in finding.locations
        )

    def test_it_returns_findings_as_models(self) -> None:
        """Ensure the Python API hands back the public model, ready to serialize."""
        [finding] = DiffEngine.check_configs(
            DiffConfig(primary_keys=["id"]), _snowflake("SRC"), _CSV
        )

        assert isinstance(finding, ConfigFinding)
        assert finding.model_dump() == {
            "severity": "error",
            "message": "Mixed file/lakehouse/database and warehouse backends are unsupported.",
            "locations": [],
        }


def _parquet_pair(
    tmp_path: Path, target: pl.DataFrame | None = None
) -> tuple[SourceRef, SourceRef]:
    """Write a source and target Parquet file, returning their configs."""
    source_frame = pl.DataFrame({"id": [1, 2], "amount": [10, 20], "name": ["a", "b"]})
    source_frame.write_parquet(tmp_path / "source.parquet")
    (source_frame if target is None else target).write_parquet(tmp_path / "target.parquet")
    return (
        SourceConfig(path=str(tmp_path / "source.parquet"), format="parquet"),
        SourceConfig(path=str(tmp_path / "target.parquet"), format="parquet"),
    )


_CANARY = "CANARY-123-45-6789"
"""A cell value that a check run without `quote_data` never returns."""

_WAREHOUSE_SCHEMA = {"ID": pl.Int64(), "NAME": pl.String(), "SEEN_AT": pl.String()}


def _warehouse_session(mocker: MockerFixture) -> MagicMock:
    """Patch the Snowflake connector with a session that answers schema probes only."""
    connector_cls = mocker.patch("veridelta._warehouses.SnowflakeConnector")
    session: MagicMock = connector_cls.return_value
    session.compiler = SQLPushdownCompiler(SQLDialect.SNOWFLAKE)
    session.execute_pushdown.return_value = pl.LazyFrame(schema=_WAREHOUSE_SCHEMA)
    return session


@pytest.mark.usefixtures("drivers")
class TestLiveSchemaChecks:
    """Validate `check_configs(..., schemas=True)`, which reads schemas but never rows."""

    def test_it_passes_rules_that_fit_the_files(self, tmp_path: Path) -> None:
        """Ensure a sound pair still reports nothing once its columns are read."""
        source, target = _parquet_pair(tmp_path)

        assert _check(source, target, schemas=True) == []

    def test_it_warns_about_a_rule_naming_a_column_neither_side_has(self, tmp_path: Path) -> None:
        """Ensure a misspelled rule name is reported, since that rule would forgive nothing."""
        source, target = _parquet_pair(tmp_path)
        rules = [
            DiffRule(column_names=["amout", "amount"], absolute_tolerance=1),
            DiffRule(column_names=["nmae"], ignore=True),
        ]

        assert _check(source, target, schemas=True, rules=rules) == [
            (
                "warning",
                "Neither side has a column named 'amout' and 'nmae', so the rules that name "
                "them do nothing. Check the spelling.",
            )
        ]

    def test_it_reads_rule_names_as_normalize_column_names_does(self, tmp_path: Path) -> None:
        """Ensure a rule matching a header only once both are normalized draws no warning."""
        source_frame = pl.DataFrame({" ID ": [1], "Amount": [10]})
        source_frame.write_parquet(tmp_path / "source.parquet")
        source_frame.write_parquet(tmp_path / "target.parquet")
        source = SourceConfig(path=str(tmp_path / "source.parquet"))
        target = SourceConfig(path=str(tmp_path / "target.parquet"))
        rules = [DiffRule(column_names=["AMOUNT"], absolute_tolerance=1)]

        findings = _check(source, target, schemas=True, rules=rules, normalize_column_names=True)

        assert findings == []

    def test_it_checks_rules_against_the_stored_types(self, tmp_path: Path) -> None:
        """Ensure a rule the stored type cannot honor fails, as it would in a run."""
        source, target = _parquet_pair(tmp_path)
        rules = [DiffRule(column_names=["amount"], null_values=["N/A"])]

        [(severity, message)] = _check(source, target, schemas=True, rules=rules)

        assert severity == "error"
        assert "Column 'amount' has type Int64, which cannot hold" in message

    def test_it_enforces_the_schema_contract(self, tmp_path: Path) -> None:
        """Ensure `schema_mode` is checked against the real columns."""
        drifted = pl.DataFrame({"id": [1], "amount": [10], "name": ["a"], "extra": [1]})
        source, target = _parquet_pair(tmp_path, drifted)

        [(severity, message)] = _check(source, target, schemas=True)

        assert severity == "error"
        assert message.startswith(
            "EXACT schema match failed: only the target has 'extra'. To leave a column out, "
            "give it a rule with ignore: true. To compare only the columns both sides have, set "
            "schema_mode to intersection or allow_additions in the configuration"
        )

    def test_it_names_columns_that_differ_only_in_case(self, tmp_path: Path) -> None:
        """Ensure the check says which headers would pair, and the setting that pairs them."""
        drifted = pl.DataFrame({"id": [1], "Amount": [10], "name": ["a"]})
        source, target = _parquet_pair(tmp_path, drifted)

        [(severity, message)] = _check(source, target, schemas=True)

        assert severity == "error"
        assert (
            "These would pair if case and spacing were ignored: 'amount' with 'Amount'. "
            "Set normalize_column_names: true to compare them"
        ) in message

    def test_it_reports_a_run_that_would_compare_nothing(self, tmp_path: Path) -> None:
        """Ensure a looser mode cannot pass the check on two sides that share only their key."""
        source, target = _parquet_pair(tmp_path, pl.DataFrame({"id": [1], "total": [10]}))

        [(severity, message)] = _check(source, target, schemas=True, schema_mode="intersection")

        assert severity == "error"
        assert message.startswith(
            "No column would be compared: besides the primary keys, no column is left to "
            "compare, since only the source has 'amount' and 'name'; only the target has 'total'."
        )

    def test_it_names_what_a_side_read_when_a_key_is_missing(self, tmp_path: Path) -> None:
        """Ensure the schema check names a file and its format, as a run does."""
        source, _ = _parquet_pair(tmp_path)
        unnamed = tmp_path / "target.data"
        pl.DataFrame({"id": [1, 2], "amount": [10, 20]}).write_csv(unnamed, separator=";")
        target = SourceConfig(path=str(unnamed))

        [(severity, message)] = _check(source, target, schemas=True)

        assert severity == "error"
        assert message.startswith(
            f"The primary key 'id' is not among the columns of the target, "
            f"`{unnamed}` read as csv since `format` is not set."
        )

    def test_it_reports_a_file_it_cannot_open(self, tmp_path: Path) -> None:
        """Ensure a missing file is one finding rather than a crash."""
        source, _ = _parquet_pair(tmp_path)
        missing = SourceConfig(path=str(tmp_path / "missing.parquet"), format="parquet")

        [(severity, message)] = _check(source, missing, schemas=True)

        assert severity == "error"
        assert message.startswith("Could not read the schemas:")

    def test_it_leaves_out_a_reader_message_that_can_quote_the_data(
        self, tmp_path: Path, mocker: MockerFixture
    ) -> None:
        """Ensure a JSON value the reader quotes stays out of a finding unless asked for.

        A JSON file is parsed whole to learn its schema, so the reader's error
        can quote any value in it. The failures Veridelta knows are worded
        without the value, so the reader is stood in for here.
        """
        (tmp_path / "a.json").write_text('[{"id": 1}]')
        (tmp_path / "b.json").write_text('[{"id": 1}]')
        source = SourceConfig(path=str(tmp_path / "a.json"), format="json")
        target = SourceConfig(path=str(tmp_path / "b.json"), format="json")
        mocker.patch.object(
            pl,
            "read_json",
            side_effect=pl.exceptions.ComputeError(f"a reader stopped at the value {_CANARY}"),
        )

        [(_, withheld)] = _check(source, target, schemas=True, quote_data=False)
        [(_, quoted)] = _check(source, target, schemas=True)

        assert withheld == (
            "Could not read the schemas: ConnectorError: its message is left out, since it can "
            "quote values from the data. Run veridelta validate --schemas on the file to read it."
        )
        assert _CANARY in quoted

    def test_a_json_field_of_two_kinds_is_named_without_its_value(self, tmp_path: Path) -> None:
        """Ensure a JSON field that holds text and an object fails in words that hold no value."""
        rows = ",".join(f'{{"id": {i}, "v": "x"}}' for i in range(200))
        (tmp_path / "a.json").write_text(f'[{rows}, {{"id": 999, "v": {{"ssn": "{_CANARY}"}}}}]')
        (tmp_path / "b.json").write_text(f"[{rows}]")
        source = SourceConfig(path=str(tmp_path / "a.json"), format="json")
        target = SourceConfig(path=str(tmp_path / "b.json"), format="json")

        [(_, withheld)] = _check(source, target, schemas=True, quote_data=False)
        [(_, quoted)] = _check(source, target, schemas=True)

        assert withheld == quoted
        assert withheld.startswith(
            f"Could not read the schemas: A record of the json file '{tmp_path / 'a.json'}' "
            "holds a value of another kind than the same field holds in other records"
        )
        assert _CANARY not in quoted

    def test_it_keeps_a_message_in_its_own_words_without_quoting_data(
        self, tmp_path: Path, mocker: MockerFixture
    ) -> None:
        """Ensure a schema read that fails in Veridelta's words keeps them."""
        source, target = _parquet_pair(tmp_path)
        mocker.patch(
            "veridelta.engine.schema_frame", side_effect=ConnectorError("Pushdown needs a table.")
        )

        [(_, message)] = _check(source, target, schemas=True, quote_data=False)

        assert message == "Could not read the schemas: Pushdown needs a table."

    def test_it_skips_the_live_check_after_an_offline_error(self, mocker: MockerFixture) -> None:
        """Ensure nothing is opened for a configuration that cannot run anyway."""
        connector = mocker.patch("veridelta._warehouses.SnowflakeConnector")

        findings = _check(_snowflake("SRC"), SourceConfig(path="missing.csv"), schemas=True)

        assert [severity for severity, _ in findings] == ["error", "warning"]
        assert findings[1][1] == "Schemas were not checked, because of the errors above."
        connector.assert_not_called()

    def test_it_probes_a_database_table_for_its_columns_only(self, mocker: MockerFixture) -> None:
        """Ensure a database side is read with the zero-row probe, and its types used."""
        read = mocker.patch(
            "veridelta.connectors.database.pl.read_database_uri",
            return_value=pl.DataFrame(schema={"id": pl.Int64, "amount": pl.Int64}),
        )
        uri = "postgresql://analyst@db.internal/sales"
        source = DatabaseConfig(uri=uri, table="orders")
        rules = [DiffRule(column_names=["amount"], null_values=["N/A"])]

        [(severity, message)] = _check(source, source, schemas=True, rules=rules)

        assert severity == "error"
        assert "cannot hold" in message
        # Each side looks up its numeric columns, then reads no rows.
        probe = 'SELECT * FROM "orders" WHERE 1 = 0'
        catalog = compile_postgres_columns_query("orders")
        assert read.call_args_list == [call(catalog, uri), call(probe, uri)] * 2

    def test_it_does_not_run_a_database_query(self, mocker: MockerFixture) -> None:
        """Ensure a query side is skipped with a warning, never executed."""
        read = mocker.patch("veridelta.connectors.database.pl.read_database_uri")
        query = DatabaseConfig(uri="sqlite:///srv/x.db", query="SELECT * FROM t")

        assert _check(query, _CSV, schemas=True) == [
            (
                "warning",
                "The source reads a query, which validate does not run, so the rules were "
                "not checked against stored columns.",
            )
        ]
        read.assert_not_called()

    def test_it_warns_about_a_rule_naming_a_column_neither_table_has(
        self, mocker: MockerFixture
    ) -> None:
        """Ensure a warehouse pair checks rule names against the probed columns too."""
        _warehouse_session(mocker)
        rules = [DiffRule(column_names=["NAME", "SEEN"], ignore=True)]

        findings = _check(
            _snowflake("SRC"), _snowflake("TGT"), schemas=True, primary_keys=["ID"], rules=rules
        )

        assert findings == [
            (
                "warning",
                "Neither side has a column named 'SEEN', so the rules that name it do nothing. "
                "Check the spelling.",
            )
        ]

    @pytest.mark.parametrize(("rows", "compiled"), [(0, 0), (5, 1)])
    def test_it_compiles_an_asked_for_row_sample_without_running_it(
        self, mocker: MockerFixture, rows: int, compiled: int
    ) -> None:
        """Ensure the sample statement is checked like the rest, and reads no rows."""
        session = _warehouse_session(mocker)
        compile_sample = mocker.spy(session.compiler, "compile_changed_sample_query")

        findings = _check(
            _snowflake("SRC"),
            _snowflake("TGT"),
            schemas=True,
            primary_keys=["ID"],
            pushdown_sample_rows=rows,
        )

        assert findings == []
        assert compile_sample.call_count == compiled
        assert [call.kwargs["query_type"] for call in session.execute_pushdown.call_args_list] == [
            "schema",
            "schema",
        ]

    def test_it_probes_a_warehouse_pair_and_compiles_without_executing(
        self, mocker: MockerFixture
    ) -> None:
        """Ensure only schema probes run, and the session is closed."""
        session = _warehouse_session(mocker)
        rules = [DiffRule(column_names=["SEEN_AT"], datetime_format="%Y-%m-%d")]

        findings = _check(
            _snowflake("SRC"), _snowflake("TGT"), schemas=True, primary_keys=["ID"], rules=rules
        )

        assert findings == []
        assert [call.kwargs["query_type"] for call in session.execute_pushdown.call_args_list] == [
            "schema",
            "schema",
        ]
        session.close.assert_called_once()

    @pytest.mark.parametrize(
        ("rule", "expected"),
        [
            pytest.param(
                DiffRule(column_names=["SEEN_AT"], datetime_format="%d %b %Y"),
                "%b",
                id="datetime-format",
            ),
            pytest.param(
                DiffRule(column_names=["NAME"], min_jaro_winkler_similarity=0.9),
                "Column 'NAME' sets min_jaro_winkler_similarity",
                id="jaro-winkler",
            ),
        ],
    )
    def test_it_turns_a_warehouse_warning_into_an_error_once_types_are_known(
        self, mocker: MockerFixture, rule: DiffRule, expected: str
    ) -> None:
        """Ensure a refusal that depends on stored types is certain after the probes."""
        _warehouse_session(mocker)

        [(severity, message)] = _check(
            _snowflake("SRC"), _snowflake("TGT"), schemas=True, primary_keys=["ID"], rules=[rule]
        )

        assert severity == "error"
        assert expected in message

    def test_it_leaves_out_a_driver_message_that_can_quote_the_data(
        self, mocker: MockerFixture
    ) -> None:
        """Ensure a probe's driver error stays out of a finding unless asked for."""
        session = _warehouse_session(mocker)
        session.execute_pushdown.side_effect = ConnectorError(
            f"Warehouse statement failed: {_CANARY}", quotes_data=True
        )

        [(severity, message)] = _check(
            _snowflake("SRC"),
            _snowflake("TGT"),
            schemas=True,
            primary_keys=["ID"],
            quote_data=False,
        )

        assert severity == "error"
        assert message.startswith("ConnectorError: its message is left out")
        assert _CANARY not in message

    def test_it_refuses_a_key_of_two_types_once_types_are_known(
        self, mocker: MockerFixture
    ) -> None:
        """Ensure `validate --schemas` reports the key a pushdown run would refuse."""
        session = _warehouse_session(mocker)
        session.execute_pushdown.side_effect = [
            pl.LazyFrame(schema=_WAREHOUSE_SCHEMA),
            pl.LazyFrame(schema={**_WAREHOUSE_SCHEMA, "ID": pl.String()}),
        ]

        [(severity, message)] = _check(
            _snowflake("SRC"), _snowflake("TGT"), schemas=True, primary_keys=["ID"]
        )

        assert severity == "error"
        assert "'ID' (Int64 in the source, String in the target)" in message


@pytest.mark.usefixtures("drivers")
class TestReadSchema:
    """Validate `DiffEngine.read_schema`, which reads one side's columns and none of its rows."""

    def test_it_reads_a_files_columns_in_their_stored_order(self, tmp_path: Path) -> None:
        """Ensure a file side returns its columns and types as its loader reads them."""
        source, _ = _parquet_pair(tmp_path)

        assert DiffEngine.read_schema(source) == pl.Schema(
            {"id": pl.Int64(), "amount": pl.Int64(), "name": pl.String()}
        )

    def test_it_probes_a_warehouse_table_in_a_session_of_its_own(
        self, mocker: MockerFixture
    ) -> None:
        """Ensure a warehouse side gets the probe a run starts with, and its session closes."""
        session = _warehouse_session(mocker)

        schema = DiffEngine.read_schema(_snowflake("SRC"))

        assert schema == pl.Schema(_WAREHOUSE_SCHEMA)
        session.connect.assert_called_once()
        session.execute_pushdown.assert_called_once_with(
            session.compiler.compile_schema_probe_query("SRC"), query_type="schema"
        )
        session.close.assert_called_once()

    def test_it_closes_the_session_when_the_probe_fails(self, mocker: MockerFixture) -> None:
        """Ensure a probe that fails still closes the warehouse session."""
        session = _warehouse_session(mocker)
        session.execute_pushdown.side_effect = ConnectorError("probe failed")

        with pytest.raises(ConnectorError, match="probe failed"):
            DiffEngine.read_schema(_snowflake("SRC"))

        session.close.assert_called_once()

    def test_it_never_runs_a_database_query(self, mocker: MockerFixture) -> None:
        """Ensure a query side is refused, since only running it in full would name its columns."""
        read = mocker.patch("veridelta.connectors.database.pl.read_database_uri")

        with pytest.raises(ConfigError, match="A schema probe reads a 'table'"):
            DiffEngine.read_schema(
                DatabaseConfig(uri="sqlite:///srv/x.db", query="SELECT * FROM t")
            )

        read.assert_not_called()
