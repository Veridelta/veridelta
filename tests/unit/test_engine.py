# Copyright 2026 The Veridelta Contributors
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for the core DiffEngine and the loaders."""

import logging
import os
import re
import stat
from collections.abc import Callable, Sequence
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from functools import partial
from pathlib import Path
from typing import Final, get_args
from unittest.mock import call

import polars as pl
import pytest
from pydantic import ValidationError
from pytest_mock import MockerFixture

from veridelta._matching import _score_differing_pairs, pairable, similarity_test
from veridelta._pushdown import (
    _column_mismatches_from_frame,
    refuse_mixed_pushdown_types,
    resolve_pushdown_keys,
    resolve_pushdown_rules,
    type_drift_columns,
    wide_integer_columns,
)
from veridelta._reading import _describe_source, checking_file_names
from veridelta._resolution import (
    CAST_TARGETS,
    UNCASTABLE,
    alignment_maps,
    cast_expr,
    fold_rule_defaults,
    match_rule,
    normalized_dtype,
    polars_datetime_format,
)
from veridelta._results import _ARTIFACT_WRITERS, export_artifacts
from veridelta.connectors.base import optional_module
from veridelta.engine import DiffEngine, LoaderFactory
from veridelta.exceptions import ConfigError, ConnectorError, DataIntegrityError
from veridelta.models import (
    ArtifactFormat,
    CastTarget,
    DatabaseConfig,
    DeltaLakeConfig,
    DiffConfig,
    DiffRule,
    DuckDBConfig,
    IcebergConfig,
    SchemaMode,
    SnowflakeConfig,
    SourceConfig,
    SourceRef,
    SourceType,
    ValueMapProposal,
)

pytestmark = [pytest.mark.unit, pytest.mark.fast]


_RENAME: Final = (
    " If a source column holds a target column's data under another name, give it a rule "
    "with rename_to."
)
"""What a schema refusal says of columns on both sides that share no spelling."""

_PROCEED: Final = (
    " To leave a column out, give it a rule with ignore: true. To compare only the columns "
    "both sides have, set schema_mode to {modes} in the configuration, or pass --schema-mode "
    "with two files. Either way the report names each column left out."
)
"""How a schema refusal ends: the ways to proceed, with the modes that admit the columns."""


class TestLoaders:
    """Validate the loader factory and what each loader hands the engine."""

    def test_it_logs_each_file_it_opens(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Ensure a file read logs its path, format, and width, as a connector's read does."""
        path = tmp_path / "orders.parquet"
        pl.DataFrame({"id": [1], "amount": [2]}).write_parquet(path)

        with caplog.at_level(logging.INFO, logger="veridelta.engine"):
            LoaderFactory.load(SourceConfig(path=str(path), format="parquet"))

        assert caplog.messages == [f"Opened the parquet file '{path}' (2 columns)"]

    def test_it_checks_a_files_names_as_it_loads_inside_the_block(self, tmp_path: Path) -> None:
        """Ensure each file side loaded inside `checking_file_names` passes through the check.

        The check gets the side's configuration and the frame a caller is about
        to read, and a load outside the block runs none.
        """
        path = tmp_path / "orders.csv"
        path.write_text("id,amount\n1,2\n")
        side = SourceConfig(path=str(path))
        seen: list[tuple[SourceConfig, list[str]]] = []

        def check(config: SourceConfig, frame: pl.LazyFrame) -> None:
            seen.append((config, frame.collect_schema().names()))

        with checking_file_names(check):
            LoaderFactory.load(side)
        LoaderFactory.load(side)

        assert seen == [(side, ["id", "amount"])]

    def test_it_refuses_a_file_whose_names_the_check_refuses(self, tmp_path: Path) -> None:
        """Ensure a refusal from the check stops the load, in its own words.

        A reader's failure inside the check is wrapped as any other read that
        fails, since its text can quote the file.
        """
        path = tmp_path / "orders.csv"
        path.write_text("id,amount\n1,2\n")
        side = SourceConfig(path=str(path))

        def refuse(config: SourceConfig, frame: pl.LazyFrame) -> None:
            raise ConfigError("These names may be a row.")

        def fail(config: SourceConfig, frame: pl.LazyFrame) -> None:
            raise pl.exceptions.ComputeError("could not parse `x` as dtype `i64`")

        with checking_file_names(refuse), pytest.raises(ConfigError, match="may be a row"):
            LoaderFactory.load(side)
        with checking_file_names(fail), pytest.raises(ConnectorError, match="failed") as wrapped:
            LoaderFactory.load(side)

        assert wrapped.value.quotes_data is True

    def test_it_raises_config_error_for_unsupported_source_types(self) -> None:
        """Ensure an unloadable format fails as configuration, naming what works."""
        with pytest.raises(ConfigError, match="arrow, avro, csv, excel"):
            LoaderFactory.get_loader("netcdf")

    def test_it_implements_a_loader_for_every_declared_source_type(self) -> None:
        """Ensure the config surface and the loader registry cannot drift apart.

        `SourceType` used to advertise formats nobody had written, so a config
        naming one validated cleanly and then failed mid-run.
        """
        assert set(get_args(SourceType)) == set(LoaderFactory._loaders)

    def test_it_implements_a_writer_for_every_declared_artifact_format(self) -> None:
        """Ensure the same binding holds on the export side."""
        assert set(get_args(ArtifactFormat)) == set(_ARTIFACT_WRITERS)

    @pytest.mark.parametrize(
        ("fmt", "write"),
        [
            ("csv", lambda frame, path: frame.write_csv(path)),
            ("parquet", lambda frame, path: frame.write_parquet(path)),
            ("json", lambda frame, path: frame.write_json(path)),
            ("ndjson", lambda frame, path: frame.write_ndjson(path)),
            ("arrow", lambda frame, path: frame.write_ipc(path)),
        ],
    )
    def test_it_round_trips_every_file_format(
        self,
        tmp_path: Path,
        fmt: str,
        write: Callable[[pl.DataFrame, Path], None],
    ) -> None:
        """Ensure each loader reads back what its matching writer produced."""
        frame = pl.DataFrame({"id": [1, 2], "val": ["A", "B"]})
        path = tmp_path / f"data.{fmt}"
        write(frame, path)

        loaded = LoaderFactory.load(SourceConfig(path=str(path), format=fmt))  # type: ignore[arg-type]

        assert loaded.collect().equals(frame)

    @pytest.mark.parametrize("fmt", ["csv", "parquet", "json", "ndjson", "arrow", "avro", "excel"])
    def test_it_names_a_missing_file_before_the_comparison_starts(
        self, tmp_path: Path, fmt: str
    ) -> None:
        """Ensure a missing file fails as a `ConnectorError` that names it.

        A scan reads nothing until it runs, so a missing file used to surface
        during the comparison, where the CLI called it a bug in Veridelta.
        """
        path = tmp_path / f"missing.{fmt}"

        with pytest.raises(
            ConnectorError, match=re.escape(f"The {fmt} file '{path}' does not exist")
        ):
            LoaderFactory.load(SourceConfig(path=str(path), format=fmt))  # type: ignore[arg-type]

    def test_it_names_the_data_files_beside_a_missing_file(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Ensure a missing file's error lists the data files in its folder, by name.

        An agent has no tool that lists a folder, so the error is how it finds
        the file the configuration meant. A file whose suffix names no format,
        or whose name starts with a dot, is left out.
        """
        for name in ("modern.csv", "legacy.csv", "notes.txt", ".legacy.csv"):
            (tmp_path / name).write_text("id\n1\n")
        monkeypatch.chdir(tmp_path)

        with pytest.raises(ConnectorError) as info:
            LoaderFactory.load(SourceConfig(path="legacy_old.csv"))

        assert str(info.value) == (
            "The csv file 'legacy_old.csv' does not exist. "
            "Its folder holds 'legacy.csv' and 'modern.csv'."
        )

    def test_it_says_when_a_missing_file_has_no_data_file_beside_it(self, tmp_path: Path) -> None:
        """Ensure an empty folder is named as empty, so nobody looks for a near match."""
        (tmp_path / "notes.txt").write_text("nothing to compare")
        path = tmp_path / "orders.parquet"

        with pytest.raises(ConnectorError) as info:
            LoaderFactory.load(SourceConfig(path=str(path)))

        assert str(info.value) == (
            f"The parquet file '{path}' does not exist. "
            "Its folder holds no file whose suffix names a format."
        )

    def test_it_names_ten_data_files_beside_a_missing_file_and_counts_the_rest(
        self, tmp_path: Path
    ) -> None:
        """Ensure a crowded folder adds ten names and a count, not every name."""
        for index in range(12):
            (tmp_path / f"part_{index:02}.csv").write_text("id\n1\n")
        path = tmp_path / "part.csv"

        with pytest.raises(ConnectorError) as info:
            LoaderFactory.load(SourceConfig(path=str(path)))

        shown = ", ".join(f"'part_{index:02}.csv'" for index in range(10))
        assert str(info.value) == (
            f"The csv file '{path}' does not exist. Its folder holds {shown}, and 2 more."
        )

    def test_it_lists_no_folder_that_does_not_exist(self, tmp_path: Path) -> None:
        """Ensure a missing file in a missing folder says only that the file is missing."""
        path = tmp_path / "exports" / "orders.csv"

        with pytest.raises(ConnectorError) as info:
            LoaderFactory.load(SourceConfig(path=str(path)))

        assert str(info.value) == f"The csv file '{path}' does not exist."

    def test_it_lists_no_folder_for_a_cloud_path(self, mocker: MockerFixture) -> None:
        """Ensure a missing object in a bucket names no local folder.

        A bucket is never listed: the reader's credentials may reach far more
        than the configuration names, and a local folder of the same name is
        unrelated.
        """
        scandir = mocker.patch("veridelta._reading.os.scandir")
        mocker.patch.object(
            LoaderFactory.get_loader("parquet"), "load", side_effect=FileNotFoundError("gone")
        )

        with pytest.raises(ConnectorError) as info:
            LoaderFactory.load(SourceConfig(path="s3://lake/orders.parquet"))

        assert str(info.value) == "The parquet file 's3://lake/orders.parquet' does not exist."
        scandir.assert_not_called()

    def test_it_names_a_pattern_that_matches_no_file(self, tmp_path: Path) -> None:
        """Ensure a glob that finds nothing fails before the comparison, naming the pattern."""
        pattern = tmp_path / "*.parquet"

        with pytest.raises(
            ConnectorError, match=re.escape(f"Reading the parquet file '{pattern}' failed")
        ):
            LoaderFactory.load(SourceConfig(path=str(pattern), format="parquet"))

    @pytest.mark.parametrize(
        ("path", "added"),
        [
            pytest.param(
                "orders.csv",
                " The path's suffix names csv. Set format to csv, or leave format out.",
                id="suffix-names-another-format",
            ),
            pytest.param("orders.parquet", "", id="suffix-names-the-same-format"),
            pytest.param("orders.txt", "", id="suffix-names-no-format"),
        ],
    )
    def test_a_failed_read_names_the_format_the_suffix_names(
        self, mocker: MockerFixture, path: str, added: str
    ) -> None:
        """Ensure a read that fails under one format names the format the suffix names.

        The reader's own words, such as a missing Parquet footer, do not say what
        to change, and the nearest spelling of a misspelled format can be wrong.
        """
        mocker.patch.object(
            LoaderFactory.get_loader("parquet"), "load", side_effect=OSError("cannot open it.")
        )

        with pytest.raises(ConnectorError) as info:
            LoaderFactory.load(SourceConfig(path=path, format="parquet"))

        assert str(info.value) == (
            f"Reading the parquet file '{path}' failed: cannot open it.{added}"
        )

    def test_a_csv_file_read_as_parquet_says_to_set_csv(self, tmp_path: Path) -> None:
        """Ensure the reader's own message, which ends without a period, still reads as a sentence."""
        path = tmp_path / "modern.csv"
        path.write_text("id,value\n1,a\n")

        with pytest.raises(ConnectorError) as info:
            LoaderFactory.load(SourceConfig(path=str(path), format="parquet"))

        message = str(info.value)
        assert message.startswith(f"Reading the parquet file '{path}' failed: ")
        assert message.endswith(
            ". The path's suffix names csv. Set format to csv, or leave format out."
        )
        assert ".." not in message

    def test_it_leaves_a_scan_lazy_once_its_file_opens(
        self, tmp_path: Path, mocker: MockerFixture
    ) -> None:
        """Ensure checking a file that carries its schema reads that only, never its rows."""
        path = tmp_path / "data.parquet"
        pl.DataFrame({"id": [1, 2]}).write_parquet(path)
        collect = mocker.spy(pl.LazyFrame, "collect")

        LoaderFactory.load(SourceConfig(path=str(path)))

        collect.assert_not_called()

    def test_it_returns_a_scan_of_a_csv_file_once_its_types_are_decided(
        self, tmp_path: Path
    ) -> None:
        """Ensure a CSV file is still scanned by the comparison, with every type named.

        Deciding the types reads the file once. The frame returned is a scan
        that infers nothing, so each later read parses the file and no more.
        """
        path = tmp_path / "data.csv"
        pl.DataFrame({"id": [1, 2], "code": ["a", "b"]}).write_csv(path)

        loaded = LoaderFactory.load(SourceConfig(path=str(path)))

        assert "Csv SCAN" in loaded.explain()
        assert loaded.collect_schema() == {"id": pl.Int64, "code": pl.String}

    def test_it_reads_an_excel_workbook(self, tmp_path: Path) -> None:
        """Ensure the Excel loader materializes a sheet through the optional extra."""
        xlsxwriter = pytest.importorskip("xlsxwriter")
        _ = xlsxwriter

        frame = pl.DataFrame({"id": [1, 2], "val": ["A", "B"]})
        path = tmp_path / "data.xlsx"
        frame.write_excel(path)

        loaded = LoaderFactory.load(SourceConfig(path=str(path), format="excel"))

        assert loaded.collect().equals(frame)

    def test_it_explains_a_missing_excel_extra(self, mocker: MockerFixture, tmp_path: Path) -> None:
        """Ensure a missing optional dependency reads as an install hint."""
        mocker.patch("veridelta._reading.fastexcel", None)

        with pytest.raises(ConfigError, match=r"veridelta\[excel\]"):
            LoaderFactory.load(SourceConfig(path=str(tmp_path / "x.xlsx"), format="excel"))

    def test_it_rejects_an_excel_source_naming_several_sheets(
        self, mocker: MockerFixture, tmp_path: Path
    ) -> None:
        """Ensure a multi-sheet read fails rather than reaching the engine as a dict.

        `pl.read_excel` returns a mapping when the options select more than one
        worksheet, which is not something the comparison pipeline can consume.
        """
        mocker.patch("veridelta._reading.pl.read_excel", return_value={"a": pl.DataFrame()})

        with pytest.raises(ConfigError, match="multiple worksheets"):
            LoaderFactory.load(SourceConfig(path=str(tmp_path / "x.xlsx"), format="excel"))

    def test_it_treats_a_missing_optional_module_as_absent(self) -> None:
        """Ensure an extra's probe degrades to None instead of raising, and finds what is there."""
        assert optional_module("veridelta_no_such_optional_module") is None
        assert optional_module("json") is not None

    def test_it_treats_an_optional_module_that_fails_to_import_as_absent(
        self, mocker: MockerFixture, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Ensure a broken extra counts as absent, with a warning, instead of breaking the import.

        The Snowflake connector's vendored urllib3 reads `ssl.PROTOCOL_TLSv1` at
        import, which some Python 3.14 builds lack, so it raised `AttributeError`
        and `import veridelta` failed for everyone, Snowflake user or not.
        """
        mocker.patch(
            "veridelta.connectors.base.importlib.import_module",
            side_effect=AttributeError("module 'ssl' has no attribute 'PROTOCOL_TLSv1'"),
        )

        with caplog.at_level(logging.WARNING, logger="veridelta.connectors.base"):
            assert optional_module("snowflake.connector") is None

        assert "snowflake.connector is installed but does not import" in caplog.text
        assert "PROTOCOL_TLSv1" in caplog.text


class TestStructuralAlignment:
    """Validate the structural alignment and schema validation heuristics."""

    def test_it_maps_legacy_names_to_the_authoritative_target_schema_before_validation(
        self,
    ) -> None:
        """Ensure structural alignment occurs first to prevent ConfigError on asymmetric schemas."""
        src = pl.DataFrame({"id": [1, 2], "val": ["A", "B"]})
        tgt = pl.DataFrame({"user_id": [1, 2], "val": ["A", "B"]})

        config = DiffConfig(
            primary_keys=["user_id"],
            rules=[DiffRule(column_names=["id"], rename_to="user_id")],
        )
        summary = DiffEngine(config, src.lazy(), tgt.lazy()).run().summary

        assert summary.is_match is True
        assert summary.total_mismatches == 0

    @pytest.mark.parametrize("held_by", ["both", "source", "target"])
    def test_it_refuses_a_column_named_as_the_columns_it_adds(self, held_by: str) -> None:
        """Ensure a stored column that ends in the engine's own suffix is never left out silently.

        The comparison skips every column of that name, so `5` against `6`
        there would pass with the column in no list of the summary.
        """
        odd = "b__veridelta_original"
        src = pl.LazyFrame({"id": [1], "a": ["x"], **({odd: [5]} if held_by != "target" else {})})
        tgt = pl.LazyFrame({"id": [1], "a": ["x"], **({odd: [6]} if held_by != "source" else {})})
        config = DiffConfig(primary_keys=["id"], schema_mode="intersection")

        with pytest.raises(ConfigError) as caught:
            DiffEngine(config, src, tgt).run()

        assert str(caught.value) == (
            f"Column '{odd}' ends in '__veridelta_original', which names the columns the "
            "comparison adds for itself, so it would not be compared. Rename it where it is "
            "stored, or leave it out with a rule that sets ignore: true."
        )

    def test_it_names_such_a_column_as_ignored_under_a_rule(self) -> None:
        """Ensure the rule the refusal names runs the comparison, and the summary lists the column."""
        odd = "b__veridelta_original"
        src = pl.LazyFrame({"id": [1], "a": ["x"], odd: [5]})
        tgt = pl.LazyFrame({"id": [1], "a": ["x"], odd: [6]})
        config = DiffConfig(primary_keys=["id"], rules=[DiffRule(column_names=[odd], ignore=True)])

        summary = DiffEngine(config, src, tgt).run().summary

        assert summary.is_match is True
        assert summary.ignored_columns == [odd]

    def test_it_drops_columns_flagged_with_ignore_from_both_datasets(self) -> None:
        """Ensure PII or irrelevant columns are excluded from the comparison."""
        src = pl.DataFrame({"id": [1], "secret_hash": ["abc"], "val": [10]})
        tgt = pl.DataFrame({"id": [1], "secret_hash": ["xyz"], "val": [10]})

        config = DiffConfig(
            primary_keys=["id"], rules=[DiffRule(column_names=["secret_hash"], ignore=True)]
        )
        summary = DiffEngine(config, src.lazy(), tgt.lazy()).run().summary

        assert summary.is_match is True
        assert summary.total_mismatches == 0

    def test_it_drops_pattern_ignored_columns_from_both_sides_under_exact_schema(self) -> None:
        """Ensure a pattern ignore rule strips the target side too, so exact mode holds.

        The target lookup used to consult only `column_names` and `rename_to`,
        so a pattern rule removed the matched columns from the source alone and
        `schema_mode="exact"` then reported drift that was never there.
        """
        src = pl.DataFrame(
            {
                "id": [1, 2],
                "amount": [10.0, 20.0],
                "_etl_batch": [1, 1],
                "_etl_loaded_at": ["a", "a"],
            }
        )
        tgt = pl.DataFrame(
            {
                "id": [1, 2],
                "amount": [10.0, 20.0],
                "_etl_batch": [7, 7],
                "_etl_loaded_at": ["b", "b"],
            }
        )
        config = DiffConfig(
            primary_keys=["id"],
            schema_mode="exact",
            rules=[DiffRule(pattern=r"^_etl_", ignore=True)],
        )

        DiffEngine.validate_schemas(config, src.lazy(), tgt.lazy())
        result = DiffEngine(config, src.lazy(), tgt.lazy()).run()

        assert result.compared_columns == ("amount",)
        assert result.summary.is_match is True
        assert "_etl_batch" not in result.changed.columns

    def test_it_aborts_with_config_error_when_primary_keys_are_completely_missing(self) -> None:
        """Ensure validation catches unmapped schemas lacking the required primary key in the source."""
        src = pl.DataFrame({"legacy_id": [1]})
        tgt = pl.DataFrame({"modern_id": [1]})
        config = DiffConfig(primary_keys=["modern_id"])

        with pytest.raises(
            ConfigError,
            match=re.escape(
                "The primary key 'modern_id' is not among the columns of the source. "
                "The columns read are: 'legacy_id'."
            ),
        ):
            DiffEngine(config, src.lazy(), tgt.lazy()).run()

    def test_it_aborts_with_config_error_when_target_is_missing_primary_keys(self) -> None:
        """Ensure validation catches schemas where the target dataset lacks the required primary key."""
        src = pl.DataFrame({"id": [1]})
        tgt = pl.DataFrame({"wrong_id": [1]})
        config = DiffConfig(primary_keys=["id"])

        with pytest.raises(
            ConfigError,
            match=re.escape(
                "The primary key 'id' is not among the columns of the target. "
                "The columns read are: 'wrong_id'."
            ),
        ):
            DiffEngine(config, src.lazy(), tgt.lazy()).run()

    def test_it_names_what_a_side_read_when_a_primary_key_is_missing(self, tmp_path: Path) -> None:
        """Ensure a file under a suffix that names no format fails naming the cause.

        With no `format` and no suffix to read one from, the file is scanned as CSV
        with a comma between fields, and the key is not among the columns. The message names the file, the
        format, that it is the default, and what was read instead, so the user
        sets `format` and not the key.
        """
        legacy, modern = tmp_path / "legacy.data", tmp_path / "modern.data"
        pl.DataFrame({"id": [1], "status": ["open"]}).write_csv(legacy, separator=";")
        pl.DataFrame({"id": [1], "status": ["open"]}).write_csv(modern, separator=";")

        with pytest.raises(ConfigError) as caught:
            DiffEngine.run_from_configs(
                DiffConfig(primary_keys=["id"]),
                SourceConfig(path=str(legacy)),
                SourceConfig(path=str(modern)),
            )

        assert str(caught.value).startswith(
            f"The primary key 'id' is not among the columns of the source, `{legacy}` read as "
            "csv since `format` is not set. The columns read are: 'id;status'."
        )

    def test_it_names_the_format_when_a_file_read_as_csv_is_not_text(self, tmp_path: Path) -> None:
        """Ensure a Parquet file under a suffix that names no format fails naming `format`.

        The file is read as CSV, and its bytes are no UTF-8 text. The message
        says what the file was read as and why, before it names `encoding`.
        """
        legacy = tmp_path / "legacy.data"
        pl.DataFrame({"id": [1], "status": ["open"]}).write_parquet(legacy)

        with pytest.raises(ConnectorError) as caught:
            LoaderFactory.load(SourceConfig(path=str(legacy)))

        assert str(caught.value).startswith(
            f"The file `{legacy}` was read as csv since `format` is not set, and it is not "
            "UTF-8 text, which a CSV file is read as. If it is no CSV file, set format to the format it "
            "holds. For a CSV file in another encoding, set encoding"
        )

    def test_it_names_the_target_and_a_format_the_user_set(self, tmp_path: Path) -> None:
        """Ensure the target is named too, and a `format` the user wrote is not called a default."""
        source, target = tmp_path / "source.csv", tmp_path / "target.csv"
        pl.DataFrame({"id": [1], "amount": [1]}).write_csv(source)
        pl.DataFrame({"key": [1], "amount": [1]}).write_csv(target)

        with pytest.raises(
            ConfigError,
            match=re.escape(
                f"The primary key 'id' is not among the columns of the target, `{target}` read "
                "as csv. The columns read are: 'key', 'amount'."
            ),
        ):
            DiffEngine.run_from_configs(
                DiffConfig(primary_keys=["id"]),
                SourceConfig(path=str(source), format="csv"),
                SourceConfig(path=str(target), format="csv"),
            )

    def test_it_lists_every_missing_key_and_caps_the_columns_it_shows(self) -> None:
        """Ensure two missing keys are both named, and a wide frame is summarized."""
        wide = pl.DataFrame({f"c{index}": [1] for index in range(12)}).lazy()

        with pytest.raises(
            ConfigError,
            match=re.escape(
                "The primary keys 'a' and 'b' are not among the columns of the source. The "
                "columns read are: 'c0', 'c1', 'c2', 'c3', 'c4', 'c5', 'c6', 'c7', 'c8', 'c9', "
                "and 2 more."
            ),
        ):
            DiffEngine(DiffConfig(primary_keys=["a", "b"]), wide, wide).run()

    def test_it_says_when_a_side_has_no_columns(self) -> None:
        """Ensure an empty frame is reported as empty rather than as a blank list."""
        empty = pl.LazyFrame()

        with pytest.raises(
            ConfigError,
            match=re.escape(
                "The primary keys 'a', 'b', and 'c' are not among the columns of the source. "
                "No column was read."
            ),
        ):
            DiffEngine(DiffConfig(primary_keys=["a", "b", "c"]), empty, empty).run()

    @pytest.mark.parametrize(
        ("config", "described"),
        [
            (SourceConfig(path="a.parquet"), "`a.parquet` read as parquet"),
            (SourceConfig(path="a.data"), "`a.data` read as csv since `format` is not set"),
            (SourceConfig(path="a.parquet", format="parquet"), "`a.parquet` read as parquet"),
            (SourceConfig(path="a.txt", format="csv"), "`a.txt` read as csv"),
            (
                DeltaLakeConfig(table_uri="s3://lake/orders"),
                "the `delta` source `s3://lake/orders`",
            ),
            (
                IcebergConfig(table_uri="s3://lake/orders"),
                "the `iceberg` source `s3://lake/orders`",
            ),
            (
                DatabaseConfig(uri="postgresql://user:secret@host/db", table="orders"),
                "the `database` table `orders`",
            ),
            (DuckDBConfig(database="local.duckdb", query="select 1"), "the `duckdb` query"),
        ],
        ids=[
            "inferred-parquet",
            "default-format",
            "parquet",
            "explicit-csv",
            "delta",
            "iceberg",
            "table",
            "query",
        ],
    )
    def test_it_describes_a_side_as_the_user_wrote_it(
        self, config: SourceRef, described: str
    ) -> None:
        """Ensure a side is named by its own settings, and never by a credential."""
        assert _describe_source(config) == described

    def test_schema_mode_exact_fails_when_target_has_unmapped_columns(self) -> None:
        """Ensure 'exact' schema mode prevents comparisons when schemas deviate at all."""
        src = pl.DataFrame({"id": [1]})
        tgt = pl.DataFrame({"id": [1], "extra_col": ["A"]})
        config = DiffConfig(primary_keys=["id"], schema_mode="exact")

        with pytest.raises(ConfigError, match="EXACT schema match failed"):
            DiffEngine(config, src.lazy(), tgt.lazy()).run()

    @pytest.mark.parametrize(
        ("mode", "message"),
        [
            pytest.param(
                "exact",
                "EXACT schema match failed: only the source has 'alpha', 'mid', and 'zeta'; "
                "only the target has 'extra'.",
                id="exact",
            ),
            pytest.param(
                "allow_additions",
                "Target is missing required source columns: 'alpha', 'mid', and 'zeta'.",
                id="allow-additions",
            ),
            pytest.param(
                "allow_removals",
                "Target contains unauthorized additional columns: 'extra'.",
                id="allow-removals",
            ),
        ],
    )
    def test_it_lists_the_columns_a_schema_mode_refuses_in_a_fixed_order(
        self, mode: SchemaMode, message: str
    ) -> None:
        """Ensure the columns read sorted and quoted, never as a set in hash order."""
        src = pl.DataFrame({"id": [1], "zeta": [1], "mid": [1], "alpha": [1]})
        tgt = pl.DataFrame({"id": [1], "extra": [1]})
        config = DiffConfig(primary_keys=["id"], schema_mode=mode)

        with pytest.raises(ConfigError) as info:
            DiffEngine(config, src.lazy(), tgt.lazy()).run()

        assert str(info.value) == message + _RENAME + _PROCEED.format(modes="intersection")

    @pytest.mark.parametrize(
        ("source", "target", "message", "modes"),
        [
            pytest.param(
                ["id", "legacy"],
                ["id"],
                "only the source has 'legacy'",
                "intersection or allow_removals",
                id="source",
            ),
            pytest.param(
                ["id"],
                ["id", "extra"],
                "only the target has 'extra'",
                "intersection or allow_additions",
                id="target",
            ),
        ],
    )
    def test_it_names_only_the_side_that_breaks_an_exact_match(
        self, source: list[str], target: list[str], message: str, modes: str
    ) -> None:
        """Ensure an exact match broken by one side names that side, and the modes that admit it."""
        src = pl.DataFrame({name: [1] for name in source})
        tgt = pl.DataFrame({name: [1] for name in target})
        config = DiffConfig(primary_keys=["id"], schema_mode="exact")

        with pytest.raises(ConfigError) as info:
            DiffEngine(config, src.lazy(), tgt.lazy()).run()

        assert str(info.value) == (
            f"EXACT schema match failed: {message}." + _PROCEED.format(modes=modes)
        )

    def test_the_default_schema_mode_stops_a_run_on_a_column_one_side_lacks(self) -> None:
        """Ensure a target that lost a column cannot pass with no word about it."""
        src = pl.DataFrame({"id": [1], "amount": [5], "tax_code": ["A"]})
        tgt = pl.DataFrame({"id": [1], "amount": [5]})

        assert DiffConfig(primary_keys=["id"]).schema_mode == "exact"
        with pytest.raises(ConfigError, match="only the source has 'tax_code'"):
            DiffEngine(DiffConfig(primary_keys=["id"]), src.lazy(), tgt.lazy()).run()

    def test_it_names_the_columns_that_differ_only_in_case_or_spacing(self) -> None:
        """Ensure headers that differ in case point at `normalize_column_names`, not at a pass."""
        src = pl.DataFrame({"id": [1], "Amount": [5], " Status": ["a"], "legacy": [1]})
        tgt = pl.DataFrame({"id": [1], "AMOUNT": [500], "status": ["b"]})

        with pytest.raises(ConfigError) as info:
            DiffEngine(DiffConfig(primary_keys=["id"]), src.lazy(), tgt.lazy()).run()

        assert str(info.value) == (
            "EXACT schema match failed: only the source has ' Status', 'Amount', and 'legacy'; "
            "only the target has 'AMOUNT' and 'status'. These would pair if case and spacing "
            "were ignored: ' Status' with 'status', 'Amount' with 'AMOUNT'. Set "
            "normalize_column_names: true to compare them, or give each of these source "
            "columns a rule with rename_to." + _PROCEED.format(modes="intersection")
        )

    def test_headers_that_differ_only_in_case_compare_once_names_are_normalized(self) -> None:
        """Ensure the setting the refusal names compares the columns it paired."""
        src = pl.DataFrame({"id": [1, 2], "amount": [5, 6]})
        tgt = pl.DataFrame({"id": [1, 2], "Amount": [500, 600]})
        config = DiffConfig(primary_keys=["id"], normalize_column_names=True)

        summary = DiffEngine(config, src.lazy(), tgt.lazy()).run().summary

        assert summary.is_match is False
        assert summary.compared_columns == ["amount"]
        assert summary.column_mismatches == {"amount": 2}

    def test_it_names_what_each_side_read_when_a_schema_mode_refuses(self, tmp_path: Path) -> None:
        """Ensure a run from configurations says which files the columns came from."""
        pl.DataFrame({"id": [1], "legacy": [1]}).write_csv(tmp_path / "a.csv")
        pl.DataFrame({"id": [1]}).write_csv(tmp_path / "b.csv")
        config = DiffConfig(primary_keys=["id"], schema_mode="allow_additions")

        with pytest.raises(ConfigError) as info:
            DiffEngine.run_from_configs(
                config,
                SourceConfig(path=str(tmp_path / "a.csv")),
                SourceConfig(path=str(tmp_path / "b.csv")),
            )

        assert str(info.value).endswith(
            f"The source is `{tmp_path / 'a.csv'}` read as csv, "
            f"and the target is `{tmp_path / 'b.csv'}` read as csv."
        )

    def test_it_validates_schemas_from_zero_row_frames_without_comparing(self) -> None:
        """Ensure validate_schemas enforces SchemaMode on metadata-only frames."""
        src = pl.DataFrame(schema={"id": pl.Int64, "amount": pl.Float64}).lazy()
        drifted = pl.DataFrame(schema={"id": pl.Int64, "surcharge": pl.Float64}).lazy()
        config = DiffConfig(primary_keys=["id"], schema_mode="exact")

        DiffEngine.validate_schemas(config, src, src)

        with pytest.raises(ConfigError, match="EXACT schema match failed"):
            DiffEngine.validate_schemas(config, src, drifted)

    def test_schema_mode_allow_additions_passes_when_target_has_new_columns(self) -> None:
        """Ensure 'allow_additions' permits structural drift where target has extra columns."""
        src = pl.DataFrame({"id": [1], "shared": ["A"]})
        tgt = pl.DataFrame({"id": [1], "shared": ["A"], "new_modern_col": ["A"]})
        config = DiffConfig(primary_keys=["id"], schema_mode="allow_additions")

        summary = DiffEngine(config, src.lazy(), tgt.lazy()).run().summary
        assert summary.is_match is True
        assert summary.target_only_columns == ["new_modern_col"]

    def test_schema_mode_allow_additions_fails_when_target_is_missing_source_columns(self) -> None:
        """Ensure 'allow_additions' fails if the target drops any baseline source columns."""
        src = pl.DataFrame({"id": [1], "legacy_col": ["A"]})
        tgt = pl.DataFrame({"id": [1]})
        config = DiffConfig(primary_keys=["id"], schema_mode="allow_additions")

        with pytest.raises(ConfigError, match="Target is missing required source columns"):
            DiffEngine(config, src.lazy(), tgt.lazy()).run()

    def test_schema_mode_allow_removals_passes_when_target_drops_legacy_columns(self) -> None:
        """Ensure 'allow_removals' permits structural drift where legacy columns are deprecated."""
        src = pl.DataFrame({"id": [1], "shared": ["A"], "legacy_col": ["A"]})
        tgt = pl.DataFrame({"id": [1], "shared": ["A"]})
        config = DiffConfig(primary_keys=["id"], schema_mode="allow_removals")

        summary = DiffEngine(config, src.lazy(), tgt.lazy()).run().summary
        assert summary.is_match is True
        assert summary.source_only_columns == ["legacy_col"]

    def test_schema_mode_allow_removals_fails_when_target_adds_unauthorized_columns(self) -> None:
        """Ensure 'allow_removals' fails if the target introduces net-new columns."""
        src = pl.DataFrame({"id": [1]})
        tgt = pl.DataFrame({"id": [1], "new_modern_col": ["A"]})
        config = DiffConfig(primary_keys=["id"], schema_mode="allow_removals")

        with pytest.raises(ConfigError, match="Target contains unauthorized additional columns"):
            DiffEngine(config, src.lazy(), tgt.lazy()).run()

    def test_schema_mode_intersection_safely_ignores_asymmetric_columns_on_both_sides(self) -> None:
        """Ensure 'intersection' (default) cleanly compares only shared columns without throwing errors."""
        src = pl.DataFrame({"id": [1], "shared": ["A"], "only_source": [1]})
        tgt = pl.DataFrame({"id": [1], "shared": ["A"], "only_target": [2]})
        config = DiffConfig(primary_keys=["id"], schema_mode="intersection")

        summary = DiffEngine(config, src.lazy(), tgt.lazy()).run().summary

        assert summary.is_match is True
        assert summary.total_mismatches == 0

    def test_the_summary_names_what_the_verdict_covers(self) -> None:
        """Ensure each column is compared, or named with the reason it was not, in file order."""
        src = pl.DataFrame(
            {"id": [1], "amt": [5.0], "zip": ["1"], "old_b": [1], "note": ["x"], "old_a": [1]}
        )
        tgt = pl.DataFrame(
            {"id": [1], "new": [2], "zip": ["1"], "amount": [5.0], "loaded_at": ["y"], "note": [0]}
        )
        config = DiffConfig(
            primary_keys=["id"],
            schema_mode="intersection",
            rules=[
                DiffRule(column_names=["amt"], rename_to="amount"),
                DiffRule(column_names=["note", "loaded_at"], ignore=True),
            ],
        )

        summary = DiffEngine(config, src.lazy(), tgt.lazy()).run().summary

        assert summary.compared_columns == ["amount", "zip"]
        assert summary.ignored_columns == ["note", "loaded_at"]
        assert summary.source_only_columns == ["old_b", "old_a"]
        assert summary.target_only_columns == ["new"]
        assert summary.is_perfect_match is True
        assert summary.is_complete_match is False

    def test_an_ignored_column_renamed_from_the_source_is_named_once(self) -> None:
        """Ensure a rule that renames and ignores a column lists it under its target name."""
        src = pl.DataFrame({"id": [1], "upd": [1], "a": [1]})
        tgt = pl.DataFrame({"id": [1], "updated_at": [2], "a": [1]})
        config = DiffConfig(
            primary_keys=["id"],
            rules=[DiffRule(column_names=["upd"], rename_to="updated_at", ignore=True)],
        )

        summary = DiffEngine(config, src.lazy(), tgt.lazy()).run().summary

        assert summary.ignored_columns == ["updated_at"]
        assert summary.compared_columns == ["a"]

    def test_a_run_with_every_column_compared_is_a_complete_match(self) -> None:
        """Ensure a match with nothing left out says so, and names what it compared."""
        frame = pl.DataFrame({"id": [1, 2], "amount": [5, 6], "status": ["a", "b"]})

        summary = DiffEngine(DiffConfig(primary_keys=["id"]), frame.lazy(), frame.lazy()).run()

        assert summary.summary.is_complete_match is True
        assert summary.summary.compared_columns == ["amount", "status"]
        assert summary.summary.columns_not_compared == 0

    @pytest.mark.parametrize("mode", ["intersection", "allow_additions", "allow_removals"])
    def test_it_refuses_a_run_that_would_compare_nothing(self, mode: SchemaMode) -> None:
        """Ensure two files with no value column in common never reach a verdict."""
        columns = {
            "intersection": (["id", "NAME", "AMOUNT"], ["id", "name", "amount"]),
            "allow_additions": (["id"], ["id", "name"]),
            "allow_removals": (["id", "NAME"], ["id"]),
        }
        source, target = columns[mode]
        src = pl.DataFrame({name: [1] for name in source})
        tgt = pl.DataFrame({name: [1] for name in target})
        config = DiffConfig(primary_keys=["id"], schema_mode=mode)

        with pytest.raises(ConfigError, match="No column would be compared"):
            DiffEngine(config, src.lazy(), tgt.lazy()).run()
        with pytest.raises(ConfigError, match="No column would be compared"):
            DiffEngine.validate_rules(config, src.lazy(), tgt.lazy())

    def test_a_run_that_would_compare_nothing_says_how_to_pair_the_columns(
        self, tmp_path: Path
    ) -> None:
        """Ensure the refusal names each side's columns, the near pairs, and both ways on."""
        pl.DataFrame({"id": [1], "NAME": ["a"], "old": [1]}).write_csv(tmp_path / "a.csv")
        pl.DataFrame({"id": [1], "name": ["b"]}).write_csv(tmp_path / "b.csv")
        config = DiffConfig(primary_keys=["id"], schema_mode="intersection")

        with pytest.raises(ConfigError) as info:
            DiffEngine.run_from_configs(
                config,
                SourceConfig(path=str(tmp_path / "a.csv")),
                SourceConfig(path=str(tmp_path / "b.csv")),
            )

        assert str(info.value) == (
            "No column would be compared: besides the primary keys, no column is left to "
            "compare, since only the source has 'NAME' and 'old'; only the target has 'name'. "
            "These would pair if case and spacing were ignored: 'NAME' with 'name'. Set "
            "normalize_column_names: true to compare them, or give each of these source "
            "columns a rule with rename_to. To compare the primary keys alone, give each of "
            "these columns a rule with ignore: true. "
            f"The source is `{tmp_path / 'a.csv'}` read as csv, "
            f"and the target is `{tmp_path / 'b.csv'}` read as csv."
        )

    def test_a_run_that_would_compare_nothing_names_a_rename_for_unlike_names(self) -> None:
        """Ensure columns on both sides that share no spelling point at `rename_to`."""
        src = pl.DataFrame({"id": [1], "temp": [1.0]})
        tgt = pl.DataFrame({"id": [1], "temperature_c": [1.0]})
        config = DiffConfig(primary_keys=["id"], schema_mode="intersection")

        with pytest.raises(ConfigError) as info:
            DiffEngine(config, src.lazy(), tgt.lazy()).run()

        assert str(info.value) == (
            "No column would be compared: besides the primary keys, no column is left to "
            "compare, since only the source has 'temp'; only the target has 'temperature_c'. "
            "If a source column holds a target column's data under another name, give it a "
            "rule with rename_to. To compare the primary keys alone, give each of these "
            "columns a rule with ignore: true."
        )

    def test_tables_that_hold_their_keys_alone_still_compare(self) -> None:
        """Ensure a comparison of keys is legal when no column is left out as one-sided."""
        src = pl.DataFrame({"id": [1, 2]})
        tgt = pl.DataFrame({"id": [2, 3]})

        summary = DiffEngine(DiffConfig(primary_keys=["id"]), src.lazy(), tgt.lazy()).run().summary

        assert (summary.added_count, summary.removed_count) == (1, 1)
        assert summary.compared_columns == []

    def test_keys_compare_alone_once_every_other_column_is_ignored(self) -> None:
        """Ensure an `ignore` rule for each one-sided column is the stated way to compare keys."""
        src = pl.DataFrame({"id": [1], "NAME": ["a"]})
        tgt = pl.DataFrame({"id": [1], "name": ["b"]})
        config = DiffConfig(
            primary_keys=["id"], rules=[DiffRule(column_names=["NAME", "name"], ignore=True)]
        )

        summary = DiffEngine(config, src.lazy(), tgt.lazy()).run().summary

        assert summary.is_match is True
        assert summary.ignored_columns == ["NAME", "name"]
        assert summary.is_complete_match is False


class TestHeaderNormalization:
    """Validate that `normalize_column_names` holds on every entry point."""

    def test_it_normalizes_headers_on_a_direct_run(self) -> None:
        """Ensure `DiffEngine(...).run()` honors the flag, not only the YAML path.

        The config's keys and rule names were lowercased while the frames kept
        their headers, so a direct run failed to find its own primary key.
        """
        src = pl.DataFrame({" ID ": [1, 2], "Legacy_Amt": [10.0, 20.0]})
        tgt = pl.DataFrame({"id": [1, 2], "AMOUNT": [10.0, 20.04]})
        config = DiffConfig(
            primary_keys=["ID"],
            normalize_column_names=True,
            rules=[
                DiffRule(column_names=["Legacy_Amt"], rename_to="Amount", absolute_tolerance=0.05)
            ],
        )

        result = DiffEngine(config, src.lazy(), tgt.lazy()).run()

        assert result.compared_columns == ("amount",)
        assert result.summary.is_perfect_match is True

    def test_it_normalizes_headers_before_validating_schemas(self) -> None:
        """Ensure a schema dry run sees the same headers a real run would."""
        src = pl.DataFrame(schema={"ID": pl.Int64, "Amount": pl.Float64})
        tgt = pl.DataFrame(schema={"id": pl.Int64, "amount": pl.Float64})
        config = DiffConfig(primary_keys=["id"], schema_mode="exact", normalize_column_names=True)

        DiffEngine.validate_schemas(config, src.lazy(), tgt.lazy())

    def test_it_rejects_headers_that_collide_once_normalized(self) -> None:
        """Ensure two headers that normalize to one name fail as a configuration error."""
        frame = pl.DataFrame({"id": [1], "Amount": [1.0], "amount ": [2.0]})
        config = DiffConfig(primary_keys=["id"], normalize_column_names=True)

        with pytest.raises(ConfigError, match="normalize_column_names"):
            DiffEngine(config, frame.lazy(), frame.lazy()).run()


class TestSemanticNormalization:
    """Validate complex data transformations, strings, and numeric tolerances."""

    @pytest.mark.parametrize(
        ("src", "tgt", "rule", "expected"),
        [
            pytest.param(
                pl.DataFrame({"id": [1], "amt_usd": [10.5], "amt_eur": [20.0]}),
                pl.DataFrame({"id": [1], "amt_usd": [10.51], "amt_eur": [20.02]}),
                DiffRule(pattern=r"^amt_.*", absolute_tolerance=0.05),
                {"is_match": True},
                id="pattern-over-several-columns",
            ),
            pytest.param(
                pl.DataFrame({"id": [1], "name": ["   John Doe  "]}),
                pl.DataFrame({"id": [1], "name": ["john doe"]}),
                DiffRule(column_names=["name"], whitespace_mode="both", case_insensitive=True),
                {"is_match": True},
                id="casing-and-whitespace",
            ),
            pytest.param(
                pl.DataFrame({"id": [1, 2], "cost": ["$100", "€50"]}),
                pl.DataFrame({"id": [1, 2], "cost": ["100", "50"]}),
                DiffRule(column_names=["cost"], regex_replace={r"\$|€": ""}),
                {"is_match": True},
                id="regex-replace",
            ),
            pytest.param(
                pl.DataFrame({"id": [1, 2], "status": ["N/A", "Active"]}),
                pl.DataFrame({"id": [1, 2], "status": [None, "Active"]}),
                DiffRule(column_names=["status"], null_values=["N/A"], treat_null_as_equal=True),
                {"is_match": True},
                id="null-sentinel",
            ),
            pytest.param(
                pl.DataFrame({"id": [1], "noise": [100]}),
                pl.DataFrame({"id": [1], "noise": [999]}),
                DiffRule(column_names=["noise"], ignore=True),
                {"is_match": True, "changed_count": 0},
                id="ignored-column",
            ),
        ],
    )
    def test_it_matches_once_a_rule_covers_the_difference(
        self, src: pl.DataFrame, tgt: pl.DataFrame, rule: DiffRule, expected: dict[str, object]
    ) -> None:
        """Ensure each rule settles the difference it targets before the rows are compared."""
        config = DiffConfig(primary_keys=["id"], rules=[rule])
        summary = DiffEngine(config, src.lazy(), tgt.lazy()).run().summary

        assert {key: getattr(summary, key) for key in expected} == expected

    def test_it_chains_regex_type_casting_and_tolerances_successfully_on_a_single_column(
        self,
    ) -> None:
        """Ensure the semantic pipeline safely executes multi-step transformations."""
        src = pl.DataFrame(
            {
                "invoice_id": ["INV-001", "INV-002", "INV-003"],
                "total_billed": ["$10.00", "$99.99", "$50.00"],  # Requires Regex + Cast
                "category": ["Enterprise", "Premium", "Standard"],
            }
        )
        tgt = pl.DataFrame(
            {
                "invoice_id": ["INV-001", "INV-002", "INV-003"],
                "total_billed": [10.00, 99.98, 50.00],  # Float64, minus 1-cent tax bug on INV-002
                "category": ["ENT", "PRM", "STD"],  # Requires Value Map
            }
        )

        config = DiffConfig(
            primary_keys=["invoice_id"],
            rules=[
                DiffRule(
                    column_names=["total_billed"],
                    regex_replace={"\\$": ""},
                    cast_to="Float64",
                    absolute_tolerance=0.05,
                ),
                DiffRule(
                    column_names=["category"],
                    value_map={"Enterprise": "ENT", "Premium": "PRM", "Standard": "STD"},
                ),
            ],
        )
        summary = DiffEngine(config, src.lazy(), tgt.lazy()).run().summary

        assert summary.is_match is True
        assert summary.changed_count == 0

    def test_it_rejects_a_cast_target_outside_the_closed_set(self) -> None:
        """Ensure an unknown cast name fails at load time, not by skipping the cast."""
        with pytest.raises(ValidationError, match="cast_to"):
            DiffRule(column_names=["n"], cast_to="Int128")  # type: ignore[arg-type]

    def test_it_maps_every_cast_target_to_a_polars_dtype(self) -> None:
        """Ensure `CAST_TARGETS` cannot drift from the closed `CastTarget` set."""
        assert set(get_args(CastTarget)) == set(CAST_TARGETS)

    def test_it_evaluates_numeric_differences_using_relative_tolerance_percentage(self) -> None:
        """Ensure proportional differences within a calculated relative tolerance pass validation."""
        src = pl.DataFrame({"id": [1, 2], "metric": [100.0, 100.0]})
        # Row 1 is exactly a 5% difference (passes with 0.05), Row 2 is 6% difference (fails)
        tgt = pl.DataFrame({"id": [1, 2], "metric": [105.0, 106.0]})

        config = DiffConfig(
            primary_keys=["id"], rules=[DiffRule(column_names=["metric"], relative_tolerance=0.05)]
        )
        summary = DiffEngine(config, src.lazy(), tgt.lazy()).run().summary

        assert summary.is_match is False
        assert summary.changed_count == 1
        assert summary.column_mismatches["metric"] == 1


class TestEvaluationStrictness:
    """Validate how the engine handles typing mismatches and null evaluations."""

    @pytest.mark.parametrize(
        ("strict_types", "matches"),
        [pytest.param(True, False, id="strict"), pytest.param(False, True, id="by-value")],
    )
    def test_it_matches_mixed_types_by_value_unless_strict_types_is_on(
        self, strict_types: bool, matches: bool
    ) -> None:
        """Ensure a float and an integer holding the same number match unless `strict_types` is on."""
        src = pl.DataFrame({"id": [1], "val": [10.0]})
        tgt = pl.DataFrame({"id": [1], "val": [10]})

        config = DiffConfig(primary_keys=["id"], strict_types=strict_types)
        summary = DiffEngine(config, src.lazy(), tgt.lazy()).run().summary

        assert summary.is_match is matches

    @pytest.mark.parametrize(
        ("source", "target"),
        [
            pytest.param(pl.Series([10]), pl.Series([10.7]), id="int-vs-float"),
            pytest.param(pl.Series([10.7]), pl.Series([10]), id="float-vs-int"),
            pytest.param(pl.Series([10]), pl.Series([Decimal("10.50")]), id="int-vs-decimal"),
            pytest.param(pl.Series([Decimal("10.70")]), pl.Series([10.704]), id="decimal-vs-float"),
            pytest.param(
                pl.Series([0.5], dtype=pl.Float32),
                pl.Series([0.5000000001]),
                id="float32-vs-float64",
            ),
            pytest.param(
                pl.Series([Decimal("10.50")], dtype=pl.Decimal(10, 2)),
                pl.Series([Decimal("10.5049")], dtype=pl.Decimal(12, 4)),
                id="decimal-scales",
            ),
        ],
    )
    def test_it_compares_mixed_numeric_types_by_value(
        self, source: pl.Series, target: pl.Series
    ) -> None:
        """Ensure a difference survives when the two sides store numbers differently.

        Casting the target to the source's type used to truncate a Float64
        `10.7` to an Int64 `10`, so the pair matched locally while a warehouse,
        which promotes both sides, reported the difference.
        """
        src = pl.DataFrame({"id": [1], "val": source})
        tgt = pl.DataFrame({"id": [1], "val": target})

        summary = DiffEngine(DiffConfig(primary_keys=["id"]), src.lazy(), tgt.lazy()).run().summary

        assert summary.changed_count == 1

    @pytest.mark.parametrize(
        ("source_dtype", "target_dtype"),
        [
            pytest.param(pl.Int32, pl.Int64, id="int-widths"),
            pytest.param(pl.UInt8, pl.Int8, id="unsigned-vs-signed"),
            pytest.param(pl.Decimal(10, 2), pl.Int64, id="decimal-vs-int"),
            pytest.param(pl.Float32, pl.Float64, id="float-widths"),
            pytest.param(pl.Int64, pl.Float64, id="int-vs-float"),
        ],
    )
    def test_it_matches_equal_values_stored_as_different_numeric_types(
        self, source_dtype: pl.DataType, target_dtype: pl.DataType
    ) -> None:
        """Ensure comparing by value still matches the same number across types."""
        src = pl.DataFrame({"id": [1], "val": pl.Series([5], dtype=source_dtype)})
        tgt = pl.DataFrame({"id": [1], "val": pl.Series([5], dtype=target_dtype)})

        summary = DiffEngine(DiffConfig(primary_keys=["id"]), src.lazy(), tgt.lazy()).run().summary

        assert summary.is_perfect_match is True

    @pytest.mark.parametrize(
        ("source", "target", "expected_changed"),
        [
            pytest.param(pl.Series([float("nan")]), pl.Series([1_000_000.0]), 1, id="nan-source"),
            pytest.param(pl.Series([float("inf")]), pl.Series([1e308]), 1, id="infinite-source"),
            pytest.param(pl.Series([float("nan")]), pl.Series([float("nan")]), 0, id="nan-pair"),
            pytest.param(
                pl.Series([Decimal("10.00")]),
                pl.Series([Decimal("10.40")]),
                0,
                id="decimal-within",
            ),
        ],
    )
    def test_it_never_forgives_a_non_finite_source_under_a_tolerance(
        self, source: pl.Series, target: pl.Series, expected_changed: int
    ) -> None:
        """Ensure NaN matches only NaN, and an infinity only itself, whatever the tolerance.

        The allowance is `abs + rel * |src|`, and `0 * inf` is NaN. Polars sorts
        NaN above every number, so `|diff| <= NaN` used to accept any target.
        """
        src = pl.DataFrame({"id": [1], "val": source})
        tgt = pl.DataFrame({"id": [1], "val": target})
        config = DiffConfig(primary_keys=["id"], default_absolute_tolerance=0.5)

        summary = DiffEngine(config, src.lazy(), tgt.lazy()).run().summary

        assert summary.changed_count == expected_changed

    @pytest.mark.parametrize(
        ("source", "target", "tolerance", "expected_changed"),
        [
            pytest.param(1.00, 1.01, 0.01, 0, id="one-cent"),
            pytest.param(0.29, 0.30, 0.01, 0, id="one-cent-below-one"),
            pytest.param(100.00, 100.01, 0.01, 0, id="one-cent-on-hundreds"),
            pytest.param(1_000_000.00, 1_000_000.01, 0.01, 0, id="one-cent-on-millions"),
            pytest.param(1.01, 1.00, 0.01, 0, id="one-cent-down"),
            pytest.param(1.00, 1.0101, 0.01, 1, id="past-the-cent"),
            pytest.param(1.00, 1.1, 0.1, 0, id="one-tenth"),
            pytest.param(1.00, 1.1000001, 0.1, 1, id="past-the-tenth"),
        ],
    )
    def test_it_forgives_a_float_difference_written_at_the_tolerance(
        self, source: float, target: float, tolerance: float, expected_changed: int
    ) -> None:
        """Ensure a tolerance is the largest difference that still matches, as the docs say.

        Floats hold `0.01`, `1.01`, and `1.00` only to the nearest binary
        fraction, so `1.01 - 1.00` is `0.010000000000000009`, and a one-cent
        tolerance used to call a one-cent change a mismatch.
        """
        src = pl.DataFrame({"id": [1], "val": [source]})
        tgt = pl.DataFrame({"id": [1], "val": [target]})
        config = DiffConfig(
            primary_keys=["id"],
            rules=[DiffRule(column_names=["val"], absolute_tolerance=tolerance)],
        )

        summary = DiffEngine(config, src.lazy(), tgt.lazy()).run().summary

        assert summary.changed_count == expected_changed

    def test_it_adds_no_rounding_slack_to_integers(self) -> None:
        """Ensure integers still subtract exactly, however large."""
        src = pl.DataFrame({"id": [1], "val": [10**17]})
        tgt = pl.DataFrame({"id": [1], "val": [10**17 + 2]})
        config = DiffConfig(
            primary_keys=["id"],
            rules=[DiffRule(column_names=["val"], absolute_tolerance=1.0)],
        )

        summary = DiffEngine(config, src.lazy(), tgt.lazy()).run().summary

        assert summary.changed_count == 1

    @pytest.mark.parametrize(
        ("source", "target", "expected_changed"),
        [
            pytest.param(
                pl.Series([7], dtype=pl.UInt64),
                pl.Series([5], dtype=pl.UInt64),
                0,
                id="target-below-source",
            ),
            pytest.param(
                pl.Series([5], dtype=pl.UInt64),
                pl.Series([7], dtype=pl.UInt64),
                0,
                id="target-above-source",
            ),
            pytest.param(
                pl.Series([10], dtype=pl.UInt64),
                pl.Series([5], dtype=pl.UInt64),
                1,
                id="outside-the-tolerance",
            ),
            pytest.param(
                pl.Series([255], dtype=pl.UInt8),
                pl.Series([0], dtype=pl.UInt8),
                1,
                id="full-range",
            ),
            pytest.param(
                pl.Series([7], dtype=pl.UInt64),
                pl.Series([5], dtype=pl.Int64),
                0,
                id="unsigned-vs-signed",
            ),
        ],
    )
    def test_it_measures_unsigned_differences_without_wrapping(
        self, source: pl.Series, target: pl.Series, expected_changed: int
    ) -> None:
        """Ensure a tolerance judges unsigned columns by their true distance.

        `tgt - src` on two unsigned values wraps around below zero, so `5 - 7`
        measured 18446744073709551614 and the verdict depended on which side
        held the larger number.
        """
        src = pl.DataFrame({"id": [1], "val": source})
        tgt = pl.DataFrame({"id": [1], "val": target})
        config = DiffConfig(primary_keys=["id"], default_absolute_tolerance=3.0)

        summary = DiffEngine(config, src.lazy(), tgt.lazy()).run().summary

        assert summary.changed_count == expected_changed

    def test_it_still_soft_casts_text_to_a_numeric_source(self) -> None:
        """Ensure a text target keeps being cast to the source type rather than compared as text."""
        src = pl.DataFrame({"id": [1, 2], "val": [10, 10]})
        tgt = pl.DataFrame({"id": [1, 2], "val": ["10", "10.7"]})

        summary = DiffEngine(DiffConfig(primary_keys=["id"]), src.lazy(), tgt.lazy()).run().summary

        assert summary.changed_count == 1

    def test_it_evaluates_nulls_as_mismatches_when_treat_null_as_equal_is_disabled(self) -> None:
        """Ensure identical null records flag as failures when strict null matching is explicitly turned off."""
        src = pl.DataFrame({"id": [1], "val": [None]}, schema={"id": pl.Int64, "val": pl.Utf8})
        tgt = pl.DataFrame({"id": [1], "val": [None]}, schema={"id": pl.Int64, "val": pl.Utf8})

        config = DiffConfig(primary_keys=["id"], default_treat_null_as_equal=False)
        summary = DiffEngine(config, src.lazy(), tgt.lazy()).run().summary

        assert summary.is_match is False
        assert summary.changed_count == 1


class TestDataIntegrityAndSetDifferences:
    """Validate set-difference logic, uniqueness constraints, and artifact generation."""

    def test_it_returns_rows_in_the_order_their_side_holds_them(self) -> None:
        """Ensure changed and removed rows keep the source's order, and added rows the target's.

        Polars 2.0 keeps a join's left order only when asked, so the engine
        asks. The report, the discrepancy files, and the MCP server's rows all
        show that order, and the tutorials print it.
        """
        source_ids = [7, 3, 11, 1, 9, 5, 12, 2, 10, 4, 8, 6]
        target_ids = [14, 6, 1, 10, 12, 2, 13, 8, 4, 7, 11, 5]
        changed = {7, 1, 12, 4, 6}
        src = pl.DataFrame({"id": source_ids, "val": source_ids})
        tgt = pl.DataFrame(
            {"id": target_ids, "val": [i + 100 if i in changed else i for i in target_ids]}
        )

        result = DiffEngine(DiffConfig(primary_keys=["id"]), src.lazy(), tgt.lazy()).run()

        assert result.changed["id"].to_list() == [7, 1, 12, 4, 6]
        assert result.removed["id"].to_list() == [3, 9]
        assert result.added["id"].to_list() == [14, 13]

    def test_it_aborts_execution_when_primary_keys_contain_duplicates(self) -> None:
        """Ensure validation catches duplicate keys in the source to prevent Cartesian join explosions."""
        src = pl.DataFrame({"id": [1, 1, 2], "val": ["A", "B", "C"]})
        tgt = pl.DataFrame({"id": [1, 2], "val": ["A", "C"]})
        config = DiffConfig(primary_keys=["id"])

        with pytest.raises(DataIntegrityError, match="not unique in SOURCE dataset"):
            DiffEngine(config, src.lazy(), tgt.lazy()).run()

    def test_it_aborts_execution_when_target_primary_keys_contain_duplicates(self) -> None:
        """Ensure validation catches duplicate keys natively inside the target dataset."""
        src = pl.DataFrame({"id": [1, 2], "val": ["A", "B"]})
        tgt = pl.DataFrame({"id": [1, 1, 2], "val": ["A", "A", "B"]})
        config = DiffConfig(primary_keys=["id"])

        with pytest.raises(DataIntegrityError, match="not unique in TARGET dataset"):
            DiffEngine(config, src.lazy(), tgt.lazy()).run()

    def test_it_counts_rows_whose_first_key_is_null(self) -> None:
        """Ensure the totals count rows, not non-null key values."""
        frame = pl.DataFrame({"id": [1, None], "val": ["A", "B"]})

        summary = DiffEngine(DiffConfig(primary_keys=["id"]), frame.lazy(), frame.lazy()).run()

        assert summary.summary.total_rows_source == 2
        assert summary.summary.total_rows_target == 2

    def test_it_correctly_isolates_added_and_removed_records(self) -> None:
        """Ensure anti-joins accurately route missing records to the correct summary tallies."""
        src = pl.DataFrame({"id": [1, 2], "val": ["A", "B"]})
        tgt = pl.DataFrame({"id": [2, 3], "val": ["B", "C"]})
        config = DiffConfig(primary_keys=["id"])

        summary = DiffEngine(config, src.lazy(), tgt.lazy()).run().summary

        assert summary.removed_count == 1
        assert summary.added_count == 1
        assert summary.changed_count == 0

    def test_it_gracefully_handles_completely_empty_dataframes(self) -> None:
        """Ensure edge-case comparisons of empty datasets return a clean pass."""
        src = pl.DataFrame({"id": [], "val": []}, schema={"id": pl.Int64, "val": pl.Utf8})
        tgt = pl.DataFrame({"id": [], "val": []}, schema={"id": pl.Int64, "val": pl.Utf8})
        config = DiffConfig(primary_keys=["id"])

        summary = DiffEngine(config, src.lazy(), tgt.lazy()).run().summary

        assert summary.is_match is True

    def test_it_exports_discrepancy_artifacts_when_output_path_is_provided(
        self, tmp_path: Path
    ) -> None:
        """Ensure the engine writes 'Added', 'Removed', and 'Changed' datasets to disk."""
        src = pl.DataFrame({"id": [1, 2], "val": ["A", "B"]})
        tgt = pl.DataFrame({"id": [2, 3], "val": ["CHANGED", "C"]})

        config = DiffConfig(primary_keys=["id"], output_path=str(tmp_path), output_format="parquet")
        summary = DiffEngine(config, src.lazy(), tgt.lazy()).run().summary

        assert (tmp_path / "added_rows.parquet").exists()
        assert (tmp_path / "removed_rows.parquet").exists()
        assert (tmp_path / "changed_rows.parquet").exists()
        assert summary.artifacts_written is True

    def test_it_skips_artifact_export_when_dataset_is_completely_empty(
        self, tmp_path: Path
    ) -> None:
        """Ensure entirely matching datasets do not generate empty zero-byte discrepancy files on disk."""
        src = pl.DataFrame({"id": [1], "val": ["A"]})
        tgt = pl.DataFrame({"id": [1], "val": ["A"]})

        config = DiffConfig(primary_keys=["id"], output_path=str(tmp_path), output_format="parquet")
        summary = DiffEngine(config, src.lazy(), tgt.lazy()).run().summary

        assert not (tmp_path / "added_rows.parquet").exists()
        assert not (tmp_path / "removed_rows.parquet").exists()
        assert not (tmp_path / "changed_rows.parquet").exists()
        assert summary.artifacts_written is False

    @pytest.mark.parametrize("output_format", ["csv", "json", "ndjson", "parquet", "arrow"])
    def test_it_writes_a_binary_column_in_every_format(
        self, tmp_path: Path, output_format: ArtifactFormat
    ) -> None:
        """Ensure bytes, such as a MySQL `BIT` column, reach every format.

        CSV and JSON have no type for bytes, so they hold hexadecimal text;
        Polars refuses bytes in CSV and panics on them in JSON. Parquet and
        Arrow keep the bytes.
        """
        src = pl.DataFrame({"id": [1, 2], "flags": [b"\x00\xff", b"\x01"]})
        tgt = pl.DataFrame({"id": [1, 3], "flags": [b"\x00\xfe", b"\x02"]})
        config = DiffConfig(
            primary_keys=["id"], output_path=str(tmp_path), output_format=output_format
        )

        DiffEngine(config, src.lazy(), tgt.lazy()).run()

        readers: dict[str, Callable[[Path], pl.DataFrame]] = {
            "csv": partial(pl.read_csv, infer_schema=False),
            "json": pl.read_json,
            "ndjson": pl.read_ndjson,
            "parquet": pl.read_parquet,
            "arrow": pl.read_ipc,
        }
        written = readers[output_format](tmp_path / f"removed_rows.{output_format}")
        expected = "01" if output_format in {"csv", "json", "ndjson"} else b"\x01"
        assert written["flags"].to_list() == [expected]

    @pytest.mark.parametrize("output_format", ["csv", "json", "ndjson"])
    @pytest.mark.parametrize(
        "parts",
        [
            pytest.param([b"\x01"], id="list"),
            pytest.param({"bits": b"\x01"}, id="struct"),
        ],
    )
    def test_it_refuses_nested_bytes_in_a_text_format(
        self, tmp_path: Path, output_format: ArtifactFormat, parts: object
    ) -> None:
        """Ensure bytes in a list or a struct fail with the setting to change, not a panic."""
        src = pl.DataFrame({"id": [1], "parts": [parts]})
        tgt = pl.DataFrame({"id": [2], "parts": [parts]})
        config = DiffConfig(
            primary_keys=["id"], output_path=str(tmp_path), output_format=output_format
        )

        with pytest.raises(ConfigError, match="Column 'parts' nests binary values"):
            DiffEngine(config, src.lazy(), tgt.lazy()).run()

    def test_it_rejects_an_unwritable_export_format_at_load_time(self, tmp_path: Path) -> None:
        """Ensure an unwritable artifact format fails before any comparison runs.

        Excel is readable through the optional extra but not writable, so it is
        valid as a source format and invalid as an output one.
        """
        with pytest.raises(ValidationError, match="output_format"):
            DiffConfig(
                primary_keys=["id"],
                output_path=str(tmp_path),
                output_format="excel",  # type: ignore[arg-type]
            )

    def test_it_rejects_an_unsupported_export_format_even_without_drift(
        self, tmp_path: Path
    ) -> None:
        """Ensure the runtime guard holds when validation is bypassed, drift or not.

        The check sits above the write loop rather than inside it, so a clean
        comparison surfaces a bad format instead of passing silently.
        """
        frame = pl.DataFrame({"id": [1, 2], "val": ["A", "B"]})
        config = DiffConfig.model_construct(
            primary_keys=["id"],
            rules=[],
            output_path=str(tmp_path),
            # Deliberately off the Literal: the point is the runtime guard.
            output_format="netcdf",  # type: ignore[arg-type]
        )

        with pytest.raises(ConfigError, match="arrow, csv, json"):
            DiffEngine(config, frame.lazy(), frame.lazy()).run()

    @pytest.mark.parametrize("link", ["symbolic", "hard"])
    def test_it_replaces_a_link_at_an_artifact_name_instead_of_writing_through_it(
        self, tmp_path: Path, link: str
    ) -> None:
        """Ensure a link planted in the output folder cannot lead a write outside it.

        A writer that opens `added_rows.csv` writes to whatever a link there
        points at, a file outside every root of the MCP server.
        """
        outside = tmp_path / "outside.txt"
        outside.write_text("ORIGINAL")
        out_dir = tmp_path / "out"
        out_dir.mkdir()
        artifact = out_dir / "added_rows.csv"
        if link == "symbolic":
            artifact.symlink_to(outside)
        else:
            artifact.hardlink_to(outside)
        src = pl.DataFrame({"id": [1], "val": ["A"]})
        tgt = pl.DataFrame({"id": [1, 2], "val": ["A", "B"]})
        config = DiffConfig(primary_keys=["id"], output_path=str(out_dir), output_format="csv")

        DiffEngine(config, src.lazy(), tgt.lazy()).run()

        assert outside.read_text() == "ORIGINAL"
        assert not artifact.is_symlink()
        assert artifact.stat().st_nlink == 1
        assert artifact.read_text() == "id,val\n2,B\n"
        assert [path.name for path in out_dir.iterdir()] == ["added_rows.csv"]

    def test_it_leaves_no_partial_file_when_a_writer_fails(self, tmp_path: Path) -> None:
        """Ensure a writer that fails removes its new file and keeps the old artifact.

        CSV holds no list, so Polars refuses the frame partway through the write.
        """
        artifact = tmp_path / "added_rows.csv"
        artifact.write_text("id\n1\n")

        with pytest.raises(pl.exceptions.ComputeError):
            export_artifacts({"added_rows": pl.DataFrame({"id": [[1]]})}, str(tmp_path), "csv")

        assert [path.name for path in tmp_path.iterdir()] == ["added_rows.csv"]
        assert artifact.read_text() == "id\n1\n"

    @pytest.mark.skipif(os.name == "nt", reason="Windows files carry no POSIX mode bits.")
    def test_it_writes_an_artifact_with_the_mode_a_plain_write_gives(self, tmp_path: Path) -> None:
        """Ensure an artifact takes 0o666 less the umask, not a temporary file's 0o600."""
        previous = os.umask(0o027)
        try:
            export_artifacts({"added_rows": pl.DataFrame({"id": [1]})}, str(tmp_path), "csv")
        finally:
            os.umask(previous)

        assert stat.S_IMODE((tmp_path / "added_rows.csv").stat().st_mode) == 0o640


def _normalized(config: DiffConfig, frame: pl.DataFrame) -> pl.DataFrame:
    """Run one frame through the source-side normalizer and materialize it."""
    engine = DiffEngine(config, frame.lazy(), frame.lazy())
    return engine._normalize_frame(  # pyright: ignore[reportPrivateUsage]
        frame.lazy(), frame.schema, is_source=True
    ).collect()


class TestCanonicalTransformPipeline:
    """Validate the single normalization pass shared by keys and compared columns."""

    def test_it_applies_regex_replace_exactly_once(self) -> None:
        """Ensure a non-idempotent pattern is not applied twice across two code paths."""
        config = DiffConfig(
            primary_keys=["id"],
            rules=[DiffRule(column_names=["code"], regex_replace={"a": "aa"})],
        )
        result = _normalized(config, pl.DataFrame({"id": [1], "code": ["a"]}))

        assert result["code"][0] == "aa"

    def test_it_normalizes_primary_keys_so_they_join_after_cleaning(self) -> None:
        """Ensure whitespace and casing rules now reach key columns before the join."""
        src = pl.DataFrame({"id": ["  A  "], "val": [1]})
        tgt = pl.DataFrame({"id": ["a"], "val": [1]})

        config = DiffConfig(
            primary_keys=["id"],
            rules=[DiffRule(column_names=["id"], whitespace_mode="both", case_insensitive=True)],
        )
        summary = DiffEngine(config, src.lazy(), tgt.lazy()).run().summary

        assert summary.added_count == 0
        assert summary.removed_count == 0
        assert summary.is_match is True

    def test_it_detects_duplicate_keys_created_by_normalization(self) -> None:
        """Ensure uniqueness is asserted on normalized keys, not the raw ones."""
        frame = pl.DataFrame({"id": ["A", "a"], "val": [1, 2]})
        config = DiffConfig(
            primary_keys=["id"], rules=[DiffRule(column_names=["id"], case_insensitive=True)]
        )

        with pytest.raises(DataIntegrityError, match="not unique in SOURCE dataset"):
            DiffEngine(config, frame.lazy(), frame.lazy()).run()

    def test_it_skips_string_sentinels_on_numeric_columns(self) -> None:
        """Ensure a global null_values list cannot fail a run containing numbers."""
        src = pl.DataFrame({"id": [1], "amount": [10.0], "status": ["N/A"]})
        tgt = pl.DataFrame({"id": [1], "amount": [10.0], "status": [None]})

        config = DiffConfig(primary_keys=["id"], default_null_values=["N/A"])
        summary = DiffEngine(config, src.lazy(), tgt.lazy()).run().summary

        assert summary.is_match is True

    def test_it_applies_each_sentinel_only_to_columns_of_a_matching_type(self) -> None:
        """Ensure one mixed list nulls the right value in every column type."""
        frame = pl.DataFrame(
            {
                "text": ["N/A", "keep"],
                "whole": [-999, 7],
                "ratio": [0.0, 1.5],
                "flag": [False, True],
            }
        )
        config = DiffConfig(primary_keys=["text"], default_null_values=["N/A", -999, 0, False])

        result = _normalized(config, frame)

        assert result["text"].to_list() == [None, "keep"]
        assert result["whole"].to_list() == [None, 7]
        # 0 is an int sentinel, but numeric sentinels span the whole family.
        assert result["ratio"].to_list() == [None, 1.5]
        assert result["flag"].to_list() == [None, True]

    def test_it_compares_a_numeric_sentinel_by_value_across_number_types(self) -> None:
        """Ensure a sentinel meets the number it names in any numeric column, and no other.

        Polars 2.0 refuses `is_in` across numeric types, so the engine compares
        numbers as floats, as Polars did before. A `7.0` sentinel nulls an
        integer 7, a `0.5` sentinel leaves an integer 0 alone, and `-999` nulls
        a decimal -999.
        """
        frame = pl.DataFrame(
            {
                "id": [1, 2, 3],
                "whole": [7, 0, 8],
                "exact": pl.Series([Decimal("-999"), Decimal("1.50"), Decimal("2.25")]),
            }
        )
        config = DiffConfig(primary_keys=["id"], default_null_values=[7.0, 0.5, -999])

        result = _normalized(config, frame)

        assert result["whole"].to_list() == [None, 0, 8]
        assert result["exact"].to_list() == [None, Decimal("1.50"), Decimal("2.25")]

    def test_it_keeps_quoted_and_unquoted_sentinels_distinct(self) -> None:
        """Ensure '-999' targets text while -999 targets numbers."""
        frame = pl.DataFrame({"code": ["-999", "x"], "amount": [-999, 1]})
        config = DiffConfig(primary_keys=["code"], default_null_values=["-999"])

        result = _normalized(config, frame)

        assert result["code"].to_list() == [None, "x"]
        assert result["amount"].to_list() == [-999, 1]

    def test_it_nulls_sentinels_on_categorical_columns(self) -> None:
        """Ensure dictionary-encoded text, as Snowflake returns, is covered."""
        frame = pl.DataFrame(
            {"id": [1, 2], "status": ["N/A", "OPEN"]},
            schema={"id": pl.Int64, "status": pl.Categorical},
        )
        config = DiffConfig(primary_keys=["id"], default_null_values=["N/A"])

        result = _normalized(config, frame)

        assert result["status"].to_list() == [None, "OPEN"]

    def test_it_rejects_an_explicit_rule_no_sentinel_can_ever_match(self) -> None:
        """Ensure a named column with unusable sentinels fails loudly."""
        frame = pl.DataFrame({"id": [1], "amount": [10]})
        config = DiffConfig(
            primary_keys=["id"], rules=[DiffRule(column_names=["amount"], null_values=["N/A"])]
        )

        with pytest.raises(ConfigError, match="cannot hold any of the null_values"):
            _normalized(config, frame)

    @pytest.mark.parametrize("text_side", ["source", "target"])
    def test_it_takes_an_explicit_sentinel_that_fits_one_side_of_the_column(
        self, text_side: str
    ) -> None:
        """Ensure a text placeholder is declared null where the other side holds dates.

        A `datetime_format` stops on a value it does not fit, and `null_values`
        is the way past a placeholder, so the side of real dates must not refuse it.
        """
        text = pl.LazyFrame({"id": [1, 2], "day": ["05/01/2026", "N/A"]})
        dates = pl.LazyFrame({"id": [1, 2], "day": [date(2026, 1, 5), None]})
        config = DiffConfig(
            primary_keys=["id"],
            rules=[DiffRule(column_names=["day"], datetime_format="%d/%m/%Y", null_values=["N/A"])],
        )
        source, target = (text, dates) if text_side == "source" else (dates, text)

        summary = DiffEngine(config, source, target).run().summary

        assert summary.is_perfect_match

    def test_it_pads_both_sides_so_numeric_and_text_codes_converge(self) -> None:
        """Ensure pad_zeros stringifies first, letting 123 match '00123'."""
        src = pl.DataFrame({"id": [1], "code": [123]})
        tgt = pl.DataFrame({"id": [1], "code": ["00123"]})

        config = DiffConfig(
            primary_keys=["id"], rules=[DiffRule(column_names=["code"], pad_zeros=5)]
        )
        summary = DiffEngine(config, src.lazy(), tgt.lazy()).run().summary

        assert summary.is_match is True
        assert summary.changed_count == 0

    def test_it_parses_strings_into_datetimes_so_they_compare_as_timestamps(self) -> None:
        """Ensure datetime_format crosses the dtype branch instead of comparing text."""
        src = pl.DataFrame({"id": [1], "ts": ["2024-01-05 10:00:00"]})
        tgt = pl.DataFrame({"id": [1], "ts": [datetime(2024, 1, 5, 10, 0, 0)]})

        config = DiffConfig(
            primary_keys=["id"],
            rules=[DiffRule(column_names=["ts"], datetime_format="%Y-%m-%d %H:%M:%S")],
        )
        summary = DiffEngine(config, src.lazy(), tgt.lazy()).run().summary

        assert summary.is_match is True

    def test_it_keeps_a_null_through_the_datetime_format(self) -> None:
        """Ensure a missing value stays NULL when the format parses the column."""
        config = DiffConfig(
            primary_keys=["id"],
            rules=[DiffRule(column_names=["ts"], datetime_format="%Y-%m-%d")],
        )
        result = _normalized(config, pl.DataFrame({"id": [1, 2], "ts": ["2024-01-05", None]}))

        assert result["ts"].to_list() == [datetime(2024, 1, 5), None]
        assert result.schema["ts"] == pl.Datetime("us")

    def test_it_converts_timezone_aware_columns_to_the_requested_zone(self) -> None:
        """Ensure tz-aware timestamps are shifted into the configured zone."""
        frame = pl.DataFrame({"id": [1], "ts": [datetime(2024, 1, 5, 15, 0)]}).with_columns(
            pl.col("ts").dt.replace_time_zone("UTC")
        )
        config = DiffConfig(
            primary_keys=["id"],
            rules=[DiffRule(column_names=["ts"], timezone="America/New_York")],
        )
        result = _normalized(config, frame)
        dtype = result.schema["ts"]

        assert isinstance(dtype, pl.Datetime)
        assert dtype.time_zone == "America/New_York"
        assert result["ts"][0].hour == 10

    def test_it_refuses_to_guess_a_zone_for_naive_timestamps(self) -> None:
        """Ensure naive data fails loudly rather than being silently read as UTC."""
        frame = pl.DataFrame({"id": [1], "ts": [datetime(2024, 1, 5, 15, 0)]})
        config = DiffConfig(
            primary_keys=["id"], rules=[DiffRule(column_names=["ts"], timezone="UTC")]
        )

        with pytest.raises(ConfigError, match="timezone-naive"):
            DiffEngine(config, frame.lazy(), frame.lazy()).run()

    def test_it_rejects_a_timezone_rule_on_a_non_timestamp_column(self) -> None:
        """Ensure a zone cannot be applied to text that was never parsed."""
        frame = pl.DataFrame({"id": [1], "ts": ["2024-01-05"]})
        config = DiffConfig(
            primary_keys=["id"], rules=[DiffRule(column_names=["ts"], timezone="UTC")]
        )

        with pytest.raises(ConfigError, match=r"not a\s+timestamp"):
            DiffEngine(config, frame.lazy(), frame.lazy()).run()

    def test_it_rejects_an_unknown_timezone_name(self) -> None:
        """Ensure a typo surfaces as a ConfigError naming the column, not a raw Polars error."""
        frame = pl.DataFrame({"id": [1], "ts": [datetime(2024, 1, 5, 15, 0)]}).with_columns(
            pl.col("ts").dt.replace_time_zone("UTC")
        )
        config = DiffConfig(
            primary_keys=["id"],
            rules=[DiffRule(column_names=["ts"], timezone="Americas/New_York")],
        )

        with pytest.raises(ConfigError, match="unusable timezone"):
            DiffEngine(config, frame.lazy(), frame.lazy()).run()

    def test_it_parses_then_converts_when_the_format_carries_an_offset(self) -> None:
        """Ensure stage 6a feeds stage 6b, so parsed offsets become convertible."""
        frame = pl.DataFrame({"id": [1], "ts": ["2024-01-05 15:00:00+0000"]})
        config = DiffConfig(
            primary_keys=["id"],
            rules=[
                DiffRule(
                    column_names=["ts"],
                    datetime_format="%Y-%m-%d %H:%M:%S%z",
                    timezone="America/New_York",
                )
            ],
        )
        result = _normalized(config, frame)
        dtype = result.schema["ts"]

        assert isinstance(dtype, pl.Datetime)
        assert dtype.time_zone == "America/New_York"
        assert result["ts"][0].hour == 10

    def test_it_applies_the_value_map_to_the_source_side_only(self) -> None:
        """Ensure the crosswalk rewrites source values without touching the target."""
        config = DiffConfig(
            primary_keys=["id"], rules=[DiffRule(column_names=["tier"], value_map={"M": "Male"})]
        )
        frame = pl.DataFrame({"id": [1], "tier": ["M"]})
        engine = DiffEngine(config, frame.lazy(), frame.lazy())
        target = engine._normalize_frame(  # pyright: ignore[reportPrivateUsage]
            frame.lazy(), frame.schema, is_source=False
        ).collect()

        assert _normalized(config, frame)["tier"][0] == "Male"
        assert target["tier"][0] == "M"

    def test_it_strips_leading_or_trailing_whitespace_when_asked(self) -> None:
        """Ensure the left and right modes are not collapsed into both."""
        frame = pl.DataFrame({"id": [1], "name": ["  A  "]})
        left = _normalized(
            DiffConfig(
                primary_keys=["id"],
                rules=[DiffRule(column_names=["name"], whitespace_mode="left")],
            ),
            frame,
        )
        right = _normalized(
            DiffConfig(
                primary_keys=["id"],
                rules=[DiffRule(column_names=["name"], whitespace_mode="right")],
            ),
            frame,
        )

        assert left["name"][0] == "A  "
        assert right["name"][0] == "  A"


class TestFuzzyTextMatching:
    """Validate stage 8's text similarity limits on the local engine."""

    def test_it_forgives_typos_within_the_edit_distance(self) -> None:
        """Ensure a one-letter slip matches while a different name still does not."""
        src = pl.DataFrame({"id": [1, 2, 3], "name": ["Jon", "Smith", "Jonathan"]})
        tgt = pl.DataFrame({"id": [1, 2, 3], "name": ["John", "Smyth", "John"]})
        config = DiffConfig(
            primary_keys=["id"],
            rules=[DiffRule(column_names=["name"], max_levenshtein_distance=1)],
        )

        summary = DiffEngine(config, src.lazy(), tgt.lazy()).run().summary

        assert summary.changed_count == 1
        assert summary.column_mismatches == {"name": 1}

    @pytest.mark.parametrize(("limit", "changed"), [(2, 1), (3, 0)])
    def test_it_counts_every_edit_toward_the_limit(self, limit: int, changed: int) -> None:
        """Ensure kitten and sitting, three edits apart, need a limit of three."""
        src = pl.DataFrame({"id": [1], "word": ["kitten"]})
        tgt = pl.DataFrame({"id": [1], "word": ["sitting"]})
        config = DiffConfig(
            primary_keys=["id"],
            rules=[DiffRule(column_names=["word"], max_levenshtein_distance=limit)],
        )

        summary = DiffEngine(config, src.lazy(), tgt.lazy()).run().summary

        assert summary.changed_count == changed

    @pytest.mark.parametrize(("floor", "changed"), [(0.96, 0), (0.97, 1)])
    def test_it_forgives_names_above_the_jaro_winkler_floor(
        self, floor: float, changed: int
    ) -> None:
        """Ensure MARTHA and MARHTA, which score 0.961, match only under a lower floor."""
        src = pl.DataFrame({"id": [1], "name": ["MARTHA"]})
        tgt = pl.DataFrame({"id": [1], "name": ["MARHTA"]})
        config = DiffConfig(
            primary_keys=["id"],
            rules=[DiffRule(column_names=["name"], min_jaro_winkler_similarity=floor)],
        )

        summary = DiffEngine(config, src.lazy(), tgt.lazy()).run().summary

        assert summary.changed_count == changed

    @pytest.mark.parametrize(("case_insensitive", "changed"), [(False, 1), (True, 0)])
    def test_it_measures_case_unless_the_rule_folds_it_first(
        self, case_insensitive: bool, changed: int
    ) -> None:
        """Ensure `ABD` and `abc` are three edits apart until stage 3 lowercases both."""
        src = pl.DataFrame({"id": [1], "code": ["ABD"]})
        tgt = pl.DataFrame({"id": [1], "code": ["abc"]})
        config = DiffConfig(
            primary_keys=["id"],
            rules=[
                DiffRule(
                    column_names=["code"],
                    max_levenshtein_distance=1,
                    case_insensitive=case_insensitive,
                )
            ],
        )

        summary = DiffEngine(config, src.lazy(), tgt.lazy()).run().summary

        assert summary.changed_count == changed

    @pytest.mark.parametrize(("treat_null", "changed"), [(True, 1), (False, 2)])
    def test_it_leaves_nulls_to_treat_null_as_equal(self, treat_null: bool, changed: int) -> None:
        """Ensure a missing value is never within any distance of a present one."""
        src = pl.DataFrame({"id": [1, 2, 3], "name": ["Jon", None, None]})
        tgt = pl.DataFrame({"id": [1, 2, 3], "name": ["John", "x", None]})
        config = DiffConfig(
            primary_keys=["id"],
            rules=[
                DiffRule(
                    column_names=["name"],
                    max_levenshtein_distance=1,
                    treat_null_as_equal=treat_null,
                )
            ],
        )

        summary = DiffEngine(config, src.lazy(), tgt.lazy()).run().summary

        assert summary.changed_count == changed

    @pytest.mark.parametrize(
        ("source", "target", "rule", "changed"),
        [
            pytest.param(
                pl.Series([12]), pl.Series([13]), DiffRule(column_names=["val"]), 1, id="integer"
            ),
            pytest.param(
                pl.Series(["12"]),
                pl.Series(["13"]),
                DiffRule(column_names=["val"], cast_to="Int64"),
                1,
                id="cast-to-integer",
            ),
            pytest.param(
                pl.Series(["2024-01-02"]),
                pl.Series(["2024-01-03"]),
                DiffRule(column_names=["val"], datetime_format="%Y-%m-%d"),
                1,
                id="parsed-date",
            ),
            pytest.param(
                pl.Series([7]),
                pl.Series([8]),
                DiffRule(column_names=["val"], pad_zeros=5),
                0,
                id="padded-to-text",
            ),
            pytest.param(
                pl.Series([12]),
                pl.Series([13]),
                DiffRule(column_names=["val"], cast_to="String"),
                0,
                id="cast-to-text",
            ),
        ],
    )
    def test_it_only_loosens_columns_that_compare_as_text(
        self, source: pl.Series, target: pl.Series, rule: DiffRule, changed: int
    ) -> None:
        """Ensure numbers and dates one apart still differ, while text one edit apart matches."""
        config = DiffConfig(
            primary_keys=["id"],
            rules=[rule.model_copy(update={"max_levenshtein_distance": 1})],
        )
        src = pl.DataFrame({"id": [1], "val": source})
        tgt = pl.DataFrame({"id": [1], "val": target})

        summary = DiffEngine(config, src.lazy(), tgt.lazy()).run().summary

        assert summary.changed_count == changed

    def test_it_never_loosens_a_primary_key(self) -> None:
        """Ensure keys one edit apart stay separate rows, since keys join on equality."""
        src = pl.DataFrame({"code": ["abc"], "val": [1]})
        tgt = pl.DataFrame({"code": ["abd"], "val": [1]})
        config = DiffConfig(
            primary_keys=["code"],
            rules=[DiffRule(pattern=".*", max_levenshtein_distance=1)],
        )

        summary = DiffEngine(config, src.lazy(), tgt.lazy()).run().summary

        assert (summary.added_count, summary.removed_count) == (1, 1)

    def test_it_measures_a_numeric_target_as_text_against_a_text_source(self) -> None:
        """Ensure the soft cast to the source's type runs before the distance."""
        src = pl.DataFrame({"id": [1], "val": ["12"]})
        tgt = pl.DataFrame({"id": [1], "val": [13]})
        config = DiffConfig(
            primary_keys=["id"],
            rules=[DiffRule(column_names=["val"], max_levenshtein_distance=1)],
        )

        summary = DiffEngine(config, src.lazy(), tgt.lazy()).run().summary

        assert summary.changed_count == 0

    def test_it_scores_only_pairs_that_still_differ(self, mocker: MockerFixture) -> None:
        """Ensure equal and missing values never leave Polars to be scored."""
        measures = mocker.patch("veridelta._matching.rapidfuzz_distance")
        measures.Levenshtein.distance.return_value = 0
        src = pl.DataFrame({"id": [1, 2, 3, 4], "name": ["Jon", "same", None, None]})
        tgt = pl.DataFrame({"id": [1, 2, 3, 4], "name": ["John", "same", "x", None]})
        config = DiffConfig(
            primary_keys=["id"],
            rules=[DiffRule(column_names=["name"], max_levenshtein_distance=1)],
        )

        summary = DiffEngine(config, src.lazy(), tgt.lazy()).run().summary

        assert measures.Levenshtein.distance.call_args_list == [call("Jon", "John", score_cutoff=1)]
        assert summary.changed_count == 1

    def test_it_names_the_extra_when_rapidfuzz_is_missing(self, mocker: MockerFixture) -> None:
        """Ensure a missing scorer reads as an install hint rather than an ImportError."""
        mocker.patch("veridelta._matching.rapidfuzz_distance", None)
        frame = pl.DataFrame({"id": [1], "name": ["Jon"]})
        config = DiffConfig(
            primary_keys=["id"],
            rules=[DiffRule(column_names=["name"], min_jaro_winkler_similarity=0.9)],
        )

        with pytest.raises(ConfigError, match=r"veridelta\[fuzzy\]"):
            DiffEngine(config, frame.lazy(), frame.lazy()).run()

    def test_it_reports_the_missing_extra_before_checking_keys(self, mocker: MockerFixture) -> None:
        """Ensure a configuration problem surfaces before any rows are collected."""
        mocker.patch("veridelta._matching.rapidfuzz_distance", None)
        frame = pl.DataFrame({"id": [1, 1], "name": ["Jon", "Ann"]})
        config = DiffConfig(
            primary_keys=["id"],
            rules=[DiffRule(column_names=["name"], max_levenshtein_distance=1)],
        )

        with pytest.raises(ConfigError, match=r"veridelta\[fuzzy\]"):
            DiffEngine(config, frame.lazy(), frame.lazy()).run()

    def test_it_needs_no_extra_when_no_text_column_uses_a_limit(
        self, mocker: MockerFixture
    ) -> None:
        """Ensure a limit on a numeric column neither loosens it nor needs rapidfuzz."""
        mocker.patch("veridelta._matching.rapidfuzz_distance", None)
        src = pl.DataFrame({"id": [1], "val": [12]})
        tgt = pl.DataFrame({"id": [1], "val": [13]})
        config = DiffConfig(
            primary_keys=["id"],
            rules=[DiffRule(column_names=["val"], max_levenshtein_distance=1)],
        )

        summary = DiffEngine(config, src.lazy(), tgt.lazy()).run().summary

        assert summary.changed_count == 1

    def test_it_hands_only_differing_present_pairs_to_the_scorer(self) -> None:
        """Ensure equal and missing pairs are skipped and hits keep their row positions.

        Polars runs this helper on its own threads, which coverage cannot see,
        so it is also called directly here.
        """
        pairs = pl.DataFrame(
            {
                "source": ["Jon", "same", None, "Ann", None],
                "target": ["John", "same", "x", "Bob", None],
            }
        ).to_struct("pairs")
        scored: list[tuple[str, str]] = []

        def _first_name_only(left: str, right: str) -> bool:
            scored.append((left, right))
            return left == "Jon"

        mask = _score_differing_pairs(pairs, test=_first_name_only)

        assert mask.to_list() == [True, False, False, False, False]
        assert scored == [("Jon", "John"), ("Ann", "Bob")]

    @pytest.mark.parametrize(
        ("rule", "matches"),
        [
            pytest.param(
                DiffRule(column_names=["name"], max_levenshtein_distance=1),
                [True, False],
                id="levenshtein",
            ),
            pytest.param(
                DiffRule(column_names=["name"], min_jaro_winkler_similarity=0.96),
                [False, True],
                id="jaro-winkler",
            ),
        ],
    )
    def test_it_builds_the_test_for_the_limit_a_rule_sets(
        self, rule: DiffRule, matches: list[bool]
    ) -> None:
        """Ensure each limit is compared in its own direction: at most, or at least."""
        config = DiffConfig(primary_keys=["id"], rules=[rule])

        test = similarity_test(fold_rule_defaults(rule, config))

        assert test is not None
        assert [test("Jon", "John"), test("MARTHA", "MARHTA")] == matches
        assert similarity_test(fold_rule_defaults(None, config)) is None

    def test_it_folds_similarity_limits_without_a_global_default(self) -> None:
        """Ensure only a rule sets a limit, so no column is loosened by default."""
        config = DiffConfig(
            primary_keys=["id"],
            rules=[DiffRule(column_names=["name"], min_jaro_winkler_similarity=0.9)],
        )

        unruled = fold_rule_defaults(None, config)
        ruled = fold_rule_defaults(config.rules[0], config)

        assert unruled["max_levenshtein_distance"] is None
        assert unruled["min_jaro_winkler_similarity"] is None
        assert ruled["max_levenshtein_distance"] is None
        assert ruled["min_jaro_winkler_similarity"] == 0.9


_NORMALIZER_CASES = [
    pytest.param([1.5], pl.Float64, DiffRule(column_names=["val"]), id="float"),
    pytest.param(
        [Decimal("1.50")], pl.Decimal(10, 2), DiffRule(column_names=["val"]), id="decimal"
    ),
    pytest.param(["x"], pl.String, DiffRule(column_names=["val"]), id="text"),
    pytest.param([True], pl.Boolean, DiffRule(column_names=["val"]), id="boolean"),
    pytest.param(
        ["1.5"], pl.String, DiffRule(column_names=["val"], cast_to="Float64"), id="cast-up"
    ),
    pytest.param(
        [1.5], pl.Float64, DiffRule(column_names=["val"], cast_to="String"), id="cast-down"
    ),
    pytest.param([7], pl.Int64, DiffRule(column_names=["val"], pad_zeros=3), id="padded"),
    pytest.param(
        [20240102],
        pl.Int64,
        DiffRule(column_names=["val"], pad_zeros=8, datetime_format="%Y%m%d"),
        id="padded-then-parsed",
    ),
    pytest.param(
        ["2024-01-02"],
        pl.String,
        DiffRule(column_names=["val"], datetime_format="%Y-%m-%d"),
        id="parsed-text",
    ),
    pytest.param(
        [20240102],
        pl.Int64,
        DiffRule(column_names=["val"], datetime_format="%Y%m%d"),
        id="format-skips-an-integer",
    ),
    pytest.param(
        ["2024"],
        pl.Categorical,
        DiffRule(column_names=["val"], datetime_format="%Y"),
        id="format-skips-a-categorical",
    ),
    pytest.param(
        [7], pl.Int64, DiffRule(column_names=["val"], cast_to="String"), id="cast-to-text"
    ),
    pytest.param(
        ["2024-01-02 03:04:05+0200"],
        pl.String,
        DiffRule(column_names=["val"], datetime_format="%Y-%m-%d %H:%M:%S%z"),
        id="parsed-offset",
    ),
    pytest.param(
        ["2024-01-02 03:04:05+0200"],
        pl.String,
        DiffRule(
            column_names=["val"],
            datetime_format="%Y-%m-%d %H:%M:%S%z",
            timezone="Europe/Paris",
        ),
        id="parsed-then-converted",
    ),
    pytest.param(
        [datetime(2024, 1, 2, 3, 4, 5)],
        pl.Datetime("ns", "UTC"),
        DiffRule(column_names=["val"], timezone="Asia/Tokyo"),
        id="converted-keeps-its-unit",
    ),
    pytest.param(
        [datetime(2024, 1, 2, 3, 4, 5)],
        pl.Datetime("ms", "UTC"),
        DiffRule(column_names=["val"], timezone="Asia/Tokyo", cast_to="String"),
        id="converted-then-cast",
    ),
    pytest.param([True], pl.Boolean, DiffRule(column_names=["val"], pad_zeros=3), id="padded-flag"),
]
"""Probed dtypes and rules paired with what the local normalizer turns them into.

Pushdown predicts the compared dtype from the probe alone, so every prediction
helper is pinned to the real normalizer over these cases."""


class TestPushdownRuleHelpers:
    """Validate the pushdown rule expander and tally reducer at the edges."""

    def test_it_carries_rename_to_into_the_synthesized_pushdown_rule(self) -> None:
        """Ensure a source-only name is compared against its target alias."""
        source = pl.Schema({"id": pl.Int64, "legacy_amt": pl.Float64})
        target = pl.Schema({"id": pl.Int64, "amount": pl.Float64})
        rules = resolve_pushdown_rules(
            DiffConfig(
                primary_keys=["id"],
                rules=[DiffRule(column_names=["legacy_amt"], rename_to="amount")],
            ),
            source,
            target,
        )

        assert len(rules) == 1
        assert rules[0].column_names == ["legacy_amt"]
        assert rules[0].rename_to == "amount"

    def test_it_skips_source_columns_that_have_no_target_counterpart(self) -> None:
        """Ensure a source-only measure does not become a dangling predicate."""
        source = pl.Schema({"id": pl.Int64, "extra": pl.Int64})
        target = pl.Schema({"id": pl.Int64})
        rules = resolve_pushdown_rules(DiffConfig(primary_keys=["id"]), source, target)

        assert rules == []

    def test_it_skips_timezone_enforcement_when_a_side_has_no_dtype(self) -> None:
        """Ensure a missing probe type is not treated as a naive timestamp."""

        class _PartialSchema:
            def names(self) -> list[str]:
                return ["id", "ts"]

            def get(self, name: str) -> pl.DataType | None:
                if name == "ts":
                    return None
                return pl.Int64()

        schema = _PartialSchema()
        rules = resolve_pushdown_rules(
            DiffConfig(
                primary_keys=["id"],
                rules=[DiffRule(column_names=["ts"], timezone="UTC")],
            ),
            schema,  # type: ignore[arg-type]
            schema,  # type: ignore[arg-type]
        )

        assert len(rules) == 1
        assert rules[0].timezone == "UTC"

    def test_it_zeroes_tolerances_the_local_engine_would_skip(self) -> None:
        """Ensure only columns that compare numerically carry a tolerance to the warehouse.

        Folding `default_absolute_tolerance` into every column used to emit
        `ABS(tgt - src)` over text, booleans, and dates, which a warehouse
        either rejects or quietly coerces.
        """
        schema = pl.Schema(
            {
                "id": pl.Int64,
                "amount": pl.Float64,
                "name": pl.String,
                "flag": pl.Boolean,
                "day": pl.Date,
                "code": pl.Int64,
                "raw": pl.String,
                "stamp": pl.String,
            }
        )
        config = DiffConfig(
            primary_keys=["id"],
            default_absolute_tolerance=0.5,
            default_relative_tolerance=0.1,
            rules=[
                DiffRule(column_names=["name"], absolute_tolerance=2.0),
                DiffRule(column_names=["code"], pad_zeros=5),
                DiffRule(column_names=["raw"], cast_to="Float64"),
                DiffRule(column_names=["stamp"], datetime_format="%Y-%m-%d"),
            ],
        )

        tolerances = {
            rule.column_names[0]: (rule.absolute_tolerance, rule.relative_tolerance)
            for rule in resolve_pushdown_rules(config, schema, schema)
        }

        assert tolerances == {
            "amount": (0.5, 0.1),
            "name": (0.0, 0.0),
            "flag": (0.0, 0.0),
            "day": (0.0, 0.0),
            "code": (0.0, 0.0),
            "raw": (0.5, 0.1),
            "stamp": (0.0, 0.0),
        }

    @pytest.mark.parametrize(("values", "dtype", "rule"), _NORMALIZER_CASES)
    def test_it_predicts_the_normalized_dtype(
        self, values: list[object], dtype: pl.DataType, rule: DiffRule
    ) -> None:
        """Ensure the one dtype prediction matches what the local normalizer produces."""
        config = DiffConfig(primary_keys=["id"], rules=[rule])
        frame = pl.DataFrame({"id": [1], "val": pl.Series(values, dtype=dtype)})
        effective = fold_rule_defaults(match_rule(config.rules, "val"), config)

        compared = _normalized(config, frame).schema["val"]

        assert normalized_dtype(effective, frame.schema["val"]) == compared

    @pytest.mark.parametrize(
        ("rule", "expected"),
        [
            pytest.param(DiffRule(column_names=["val"]), None, id="nothing"),
            pytest.param(
                DiffRule(column_names=["val"], datetime_format="%Y"), None, id="format-alone"
            ),
            pytest.param(DiffRule(column_names=["val"], pad_zeros=3), pl.String(), id="padded"),
            pytest.param(DiffRule(column_names=["val"], cast_to="Int64"), pl.Int64(), id="cast"),
        ],
    )
    def test_it_predicts_nothing_it_cannot_know_for_an_unprobed_column(
        self, rule: DiffRule, expected: pl.DataType | None
    ) -> None:
        """Ensure an unknown dtype stays unknown unless a stage fixes the result."""
        config = DiffConfig(primary_keys=["id"], rules=[rule])
        effective = fold_rule_defaults(match_rule(config.rules, "val"), config)

        assert normalized_dtype(effective, None) == expected

    def test_it_refuses_a_jaro_winkler_floor_on_a_text_column(self) -> None:
        """Ensure a limit no warehouse can reproduce fails before any query runs."""
        schema = pl.Schema({"id": pl.Int64, "name": pl.String})
        config = DiffConfig(
            primary_keys=["id"],
            rules=[DiffRule(column_names=["name"], min_jaro_winkler_similarity=0.9)],
        )

        with pytest.raises(ConfigError, match="Column 'name' sets min_jaro_winkler_similarity"):
            resolve_pushdown_rules(config, schema, schema)

    def test_it_forwards_an_edit_distance_only_to_columns_compared_as_text(self) -> None:
        """Ensure the warehouse loosens exactly the columns a local run measures as text."""
        schema = pl.Schema(
            {
                "id": pl.Int64,
                "name": pl.String,
                "code": pl.Int64,
                "padded": pl.Int64,
                "parsed": pl.String,
                "counted": pl.String,
            }
        )
        config = DiffConfig(
            primary_keys=["id"],
            rules=[
                DiffRule(column_names=["name", "code"], max_levenshtein_distance=2),
                DiffRule(column_names=["padded"], max_levenshtein_distance=2, pad_zeros=5),
                DiffRule(
                    column_names=["parsed"],
                    max_levenshtein_distance=2,
                    datetime_format="%Y-%m-%d",
                ),
                DiffRule(column_names=["counted"], max_levenshtein_distance=2, cast_to="Int64"),
            ],
        )

        limits = {
            rule.column_names[0]: rule.max_levenshtein_distance
            for rule in resolve_pushdown_rules(config, schema, schema)
        }

        assert limits == {"name": 2, "code": None, "padded": 2, "parsed": None, "counted": None}

    @pytest.mark.parametrize(
        ("field", "value"),
        [("min_jaro_winkler_similarity", 0.9), ("max_levenshtein_distance", 1)],
    )
    def test_it_drops_a_similarity_limit_from_a_column_compared_as_a_number(
        self, field: str, value: float
    ) -> None:
        """Ensure a limit on a column that never compares as text is not refused or sent."""
        schema = pl.Schema({"id": pl.Int64, "code": pl.Int64})
        config = DiffConfig(
            primary_keys=["id"],
            rules=[DiffRule.model_validate({"column_names": ["code"], field: value})],
        )

        (rule,) = resolve_pushdown_rules(config, schema, schema)

        assert rule.max_levenshtein_distance is None
        assert rule.min_jaro_winkler_similarity is None

    def test_it_folds_global_defaults_into_key_rules(self) -> None:
        """Ensure a key is normalized by the same folded rule a local run applies.

        Keys only pass through stages 1-7, so the comparison fields, tolerances
        and null-safe equality, are left off the rule the compiler receives.
        """
        config = DiffConfig(
            primary_keys=["id"],
            default_whitespace_mode="both",
            default_null_values=["N/A"],
            default_absolute_tolerance=0.5,
            rules=[DiffRule(column_names=["id"], case_insensitive=True, absolute_tolerance=1.0)],
        )
        schema = pl.Schema({"id": pl.String, "val": pl.Int64})

        (key_rule,) = resolve_pushdown_keys(config, schema, schema)

        assert key_rule.column_names == ["id"]
        assert key_rule.rename_to is None
        assert key_rule.whitespace_mode == "both"
        assert key_rule.null_values == ["N/A"]
        assert key_rule.case_insensitive is True
        assert key_rule.absolute_tolerance is None
        assert key_rule.treat_null_as_equal is None

    def test_it_reads_a_renamed_key_under_its_stored_name(self) -> None:
        """Ensure the key rule names the source's stored column and the key's new name."""
        config = DiffConfig(
            primary_keys=["user_id"],
            rules=[DiffRule(column_names=["legacy_id"], rename_to="user_id", pad_zeros=3)],
        )

        (key_rule,) = resolve_pushdown_keys(
            config,
            pl.Schema({"legacy_id": pl.Int64, "val": pl.Int64}),
            pl.Schema({"user_id": pl.String, "val": pl.Int64}),
        )

        assert key_rule.column_names == ["legacy_id"]
        assert key_rule.rename_to == "user_id"
        assert key_rule.pad_zeros == 3

    def test_it_reads_a_swapped_key_from_the_column_renamed_onto_it(self) -> None:
        """Ensure a swap reads the key from the other stored column, under that column's rule.

        After `a -> b` and `b -> a`, the key `a` is the column stored as `b`,
        and the rule listing `b` is the one that governs it locally.
        """
        config = DiffConfig(
            primary_keys=["a"],
            rules=[
                DiffRule(column_names=["a"], rename_to="b", case_insensitive=True),
                DiffRule(column_names=["b"], rename_to="a", whitespace_mode="both"),
            ],
        )
        schema = pl.Schema({"a": pl.String, "b": pl.String})

        (key_rule,) = resolve_pushdown_keys(config, schema, schema)

        assert key_rule.column_names == ["b"]
        assert key_rule.rename_to == "a"
        assert key_rule.whitespace_mode == "both"
        assert key_rule.case_insensitive is None

    def test_it_reads_a_key_as_stored_when_its_rename_source_is_absent(self) -> None:
        """Ensure a stale rename does not send the join to a column the source lacks."""
        config = DiffConfig(
            primary_keys=["user_id"],
            rules=[DiffRule(column_names=["legacy_id"], rename_to="user_id")],
        )
        schema = pl.Schema({"user_id": pl.Int64, "val": pl.Int64})

        (key_rule,) = resolve_pushdown_keys(config, schema, schema)

        assert key_rule.column_names == ["user_id"]
        assert key_rule.rename_to is None

    def test_it_enforces_rule_preconditions_on_key_columns(self) -> None:
        """Ensure a key rule its probed types cannot satisfy fails as it would locally."""
        sentinels = DiffConfig(
            primary_keys=["id"], rules=[DiffRule(column_names=["id"], null_values=[-1])]
        )
        text = pl.Schema({"id": pl.String})
        zoned = DiffConfig(
            primary_keys=["ts"], rules=[DiffRule(column_names=["ts"], timezone="UTC")]
        )
        naive = pl.Schema({"ts": pl.Datetime()})

        with pytest.raises(ConfigError, match="cannot hold"):
            resolve_pushdown_keys(sentinels, text, text)
        with pytest.raises(ConfigError, match="timezone-naive"):
            resolve_pushdown_keys(zoned, naive, naive)

    @pytest.mark.parametrize(
        ("source", "target"),
        [
            pytest.param(pl.Int64(), pl.String(), id="number-text"),
            pytest.param(pl.Int64(), pl.Float64(), id="integer-float"),
            pytest.param(pl.Decimal(38, 0), pl.Decimal(18, 0), id="two-decimals"),
            pytest.param(pl.Date(), pl.Datetime("us"), id="date-timestamp"),
        ],
    )
    def test_it_refuses_a_key_a_local_run_cannot_pair_with_the_same_error(
        self, source: pl.DataType, target: pl.DataType
    ) -> None:
        """Ensure a warehouse never pairs `"007"` with `7` where a local run refuses the key."""
        config = DiffConfig(primary_keys=["id"])
        local_source = pl.LazyFrame(schema={"id": source, "v": pl.Int64()})
        local_target = pl.LazyFrame(schema={"id": target, "v": pl.Int64()})
        with pytest.raises(ConfigError) as local:
            DiffEngine.validate_rules(config, local_source, local_target)

        with pytest.raises(ConfigError) as pushdown:
            resolve_pushdown_keys(
                config, pl.Schema({"id": source, "v": pl.Int64()}), pl.Schema({"id": target})
            )

        assert str(pushdown.value) == str(local.value)

    def test_it_names_only_the_keys_that_cannot_pair_under_their_aligned_names(self) -> None:
        """Ensure a renamed key is named as the comparison names it, and an integer pair passes."""
        config = DiffConfig(
            primary_keys=["region", "seq"],
            rules=[DiffRule(column_names=["area"], rename_to="region")],
        )

        with pytest.raises(ConfigError) as caught:
            resolve_pushdown_keys(
                config,
                pl.Schema({"area": pl.String(), "seq": pl.Int32()}),
                pl.Schema({"region": pl.Int64(), "seq": pl.Int64()}),
            )

        message = str(caught.value)
        assert "'region' (String in the source, Int64 in the target)." in message
        assert "'seq'" not in message

    @pytest.mark.parametrize(
        "rule",
        [
            pytest.param(DiffRule(column_names=["id"], cast_to="Int64"), id="cast-to"),
            pytest.param(DiffRule(column_names=["id"], pad_zeros=5), id="pad-zeros"),
        ],
    )
    def test_a_rule_that_brings_both_sides_to_one_type_pairs_them(self, rule: DiffRule) -> None:
        """Ensure the remedies the error names, or a padding rule, let the key through."""
        config = DiffConfig(primary_keys=["id"], rules=[rule])

        (key_rule,) = resolve_pushdown_keys(
            config, pl.Schema({"id": pl.Int64()}), pl.Schema({"id": pl.String()})
        )

        assert key_rule.column_names == ["id"]

    def test_it_drops_null_mismatch_counts_and_rejects_non_numeric_ones(self) -> None:
        """Ensure an empty join and a garbled tally are both handled."""
        assert _column_mismatches_from_frame(pl.DataFrame({"amount": [None]}), ["amount"]) == {}

        with pytest.raises(ConnectorError, match="was not numeric"):
            _column_mismatches_from_frame(pl.DataFrame({"amount": ["five"]}), ["amount"])

    def test_it_reads_the_tally_by_position_and_keeps_only_positive_counts(self) -> None:
        """Ensure counts reach the configured names whatever case the database returns."""
        tally = pl.DataFrame({"AMOUNT": [5], "quantity": [0], "Note": [2]})

        counts = _column_mismatches_from_frame(tally, ["amount", "Quantity", "note"])

        assert counts == {"amount": 5, "note": 2}

    def test_it_rejects_a_tally_of_the_wrong_width(self) -> None:
        """Ensure a tally that drops or adds a column fails rather than shifting counts."""
        with pytest.raises(
            ConnectorError, match="returned 2 columns where the statement selects 1"
        ):
            _column_mismatches_from_frame(pl.DataFrame({"a": [1], "b": [2]}), ["a"])


class TestSharedRuleAndAlignmentHelpers:
    """Pin the helpers the local and pushdown paths now share."""

    def test_it_folds_global_defaults_identically_for_both_engines(self) -> None:
        """Ensure an unruled column resolves the same whether folded directly or via the engine."""
        config = DiffConfig(
            primary_keys=["id"],
            default_absolute_tolerance=0.5,
            default_whitespace_mode="both",
            default_null_values=["N/A"],
            rules=[DiffRule(column_names=["amount"], relative_tolerance=0.1, cast_to="Float64")],
        )
        engine = DiffEngine(config, pl.LazyFrame(), pl.LazyFrame())

        unruled = fold_rule_defaults(None, config)
        ruled = fold_rule_defaults(config.rules[0], config)

        assert unruled == engine._get_effective_rule("other")  # pyright: ignore[reportPrivateUsage]
        assert ruled == engine._get_effective_rule("amount")  # pyright: ignore[reportPrivateUsage]
        assert unruled["abs_tol"] == 0.5
        assert unruled["null_values_explicit"] is False
        # The rule overrides only what it sets; every other field inherits the default.
        assert ruled["abs_tol"] == 0.5
        assert ruled["rel_tol"] == 0.1
        assert ruled["cast_to"] == "Float64"
        assert ruled["whitespace"] == "both"

    def test_it_matches_pushdown_rules_to_the_local_defaults(self) -> None:
        """Ensure the synthesized warehouse rule carries the same folded values as the local path."""
        config = DiffConfig(
            primary_keys=["id"],
            default_absolute_tolerance=0.25,
            default_treat_null_as_equal=False,
            rules=[DiffRule(column_names=["amount"], null_values=[-1])],
        )
        schema = pl.Schema({"id": pl.Int64, "amount": pl.Float64})

        (rule,) = resolve_pushdown_rules(config, schema, schema)
        local = fold_rule_defaults(config.rules[0], config)

        assert rule.absolute_tolerance == local["abs_tol"] == 0.25
        assert rule.treat_null_as_equal is local["treat_null"] is False
        assert rule.null_values == local["null_values"] == [-1]
        assert rule.case_insensitive is None

    def test_it_only_renames_on_the_source_side(self) -> None:
        """Ensure rename_to is a source-only mapping while ignore applies to both sides."""
        rules = [
            DiffRule(column_names=["legacy_id"], rename_to="user_id"),
            DiffRule(pattern="^tmp_", ignore=True),
            DiffRule(column_names=["a", "b"], rename_to="ab"),
        ]
        columns = ["legacy_id", "tmp_1", "tmp_2", "a", "b", "val"]

        source_renames, source_drops = alignment_maps(rules, columns, rename=True)
        target_renames, target_drops = alignment_maps(rules, columns, rename=False)

        assert source_renames == {"legacy_id": "user_id"}
        assert source_drops == target_drops == {"tmp_1", "tmp_2"}
        # A multi-column rule cannot rename, and the target never renames.
        assert target_renames == {}

    def test_it_drops_only_columns_whose_governing_rule_ignores_them(self) -> None:
        """Ensure `ignore` follows the same precedence as every other field."""
        rules = [
            DiffRule(pattern="^tmp_", ignore=True),
            DiffRule(column_names=["tmp_keep"]),
            DiffRule(column_names=["val"]),
            DiffRule(column_names=["val"], ignore=True),
        ]
        columns = ["tmp_drop", "tmp_keep", "val"]

        source_renames, source_drops = alignment_maps(rules, columns, rename=True)
        _target_renames, target_drops = alignment_maps(rules, columns, rename=False)

        assert source_renames == {}
        assert source_drops == target_drops == {"tmp_drop"}

    def test_it_renames_with_the_first_rule_that_declares_a_rename(self) -> None:
        """Ensure both engines pair a column the same way when rules split its settings."""
        rules = [
            DiffRule(column_names=["s"], absolute_tolerance=0.05),
            DiffRule(column_names=["s"], rename_to="c"),
            DiffRule(column_names=["s"], rename_to="d"),
        ]

        renames, drops = alignment_maps(rules, ["id", "s"], rename=True)
        (rule,) = resolve_pushdown_rules(
            DiffConfig(primary_keys=["id"], rules=rules),
            pl.Schema({"id": pl.Int64, "s": pl.Float64}),
            pl.Schema({"id": pl.Int64, "c": pl.Float64}),
        )

        assert renames == {"s": "c"}
        assert drops == set()
        assert rule.column_names == ["s"]
        assert rule.rename_to == "c"
        assert rule.absolute_tolerance == 0.05

    def test_it_does_not_rename_a_column_its_governing_rule_ignores(self) -> None:
        """Ensure an ignored column is dropped, not dropped and then renamed.

        The two maps used to be built independently, so `drop` removed the
        column and `rename` then failed on it with a raw Polars error.
        """
        src = pl.DataFrame({"id": [1], "s": [1]})
        tgt = pl.DataFrame({"id": [1], "c": [2]})
        config = DiffConfig(
            primary_keys=["id"],
            rules=[
                DiffRule(column_names=["s"], ignore=True),
                DiffRule(column_names=["s"], rename_to="c"),
            ],
        )

        result = DiffEngine(config, src.lazy(), tgt.lazy()).run()

        assert result.compared_columns == ()
        assert result.summary.is_perfect_match is True

    def test_it_drops_both_spellings_when_an_ignored_rule_renames(self) -> None:
        """Ensure an ignored rename removes the target spelling as well as the source one."""
        src = pl.DataFrame({"id": [1], "s": [1]})
        tgt = pl.DataFrame({"id": [1], "c": [2]})
        config = DiffConfig(
            primary_keys=["id"],
            schema_mode="exact",
            rules=[DiffRule(column_names=["s"], rename_to="c", ignore=True)],
        )

        DiffEngine.validate_schemas(config, src.lazy(), tgt.lazy())
        result = DiffEngine(config, src.lazy(), tgt.lazy()).run()

        assert result.compared_columns == ()

    def test_it_resolves_swapped_columns_by_their_source_rule(self) -> None:
        """Ensure a swap does not hand each column the other's settings.

        After `a -> b` and `b -> a`, the column now called `b` came from `a`.
        A rule listing `b` governs the column that started as `b`, so the
        target spelling must not win here the way it does for a plain rename.
        """
        rules = [
            DiffRule(column_names=["a"], rename_to="b", absolute_tolerance=1.0),
            DiffRule(column_names=["b"], rename_to="a", absolute_tolerance=0.1),
        ]
        config = DiffConfig(primary_keys=["id"], rules=rules)
        engine = DiffEngine(config, pl.LazyFrame(), pl.LazyFrame())
        schema = pl.Schema({"id": pl.Int64, "a": pl.Float64, "b": pl.Float64})

        pushdown = {
            rule.column_names[0]: (rule.rename_to, rule.absolute_tolerance)
            for rule in resolve_pushdown_rules(config, schema, schema)
        }

        assert engine._get_effective_rule("b")["abs_tol"] == 1.0  # pyright: ignore[reportPrivateUsage]
        assert engine._get_effective_rule("a")["abs_tol"] == 0.1  # pyright: ignore[reportPrivateUsage]
        assert pushdown == {"a": ("b", 1.0), "b": ("a", 0.1)}


class TestRemainingEngineBranches:
    """Close the last branch gaps that a typical happy-path run never takes."""

    def test_it_treats_both_nulls_as_a_match_under_strict_type_mismatch(self) -> None:
        """Ensure treat_null still applies when strict_types short-circuits the values."""
        src = pl.DataFrame({"id": [1], "val": [None]}, schema={"id": pl.Int64, "val": pl.Float64})
        tgt = pl.DataFrame({"id": [1], "val": [None]}, schema={"id": pl.Int64, "val": pl.Int64})
        config = DiffConfig(
            primary_keys=["id"],
            strict_types=True,
            default_treat_null_as_equal=True,
        )
        summary = DiffEngine(config, src.lazy(), tgt.lazy()).run().summary

        assert summary.is_match is True

    def test_it_ignores_a_rename_whose_source_column_is_absent(self) -> None:
        """Ensure a stale rename does not abort alignment."""
        src = pl.DataFrame({"id": [1], "val": ["A"]})
        tgt = pl.DataFrame({"id": [1], "val": ["A"]})
        config = DiffConfig(
            primary_keys=["id"],
            rules=[DiffRule(column_names=["legacy_id"], rename_to="user_id")],
        )
        summary = DiffEngine(config, src.lazy(), tgt.lazy()).run().summary

        assert summary.is_match is True

    def test_it_skips_ignored_columns_that_survive_alignment(self, mocker: MockerFixture) -> None:
        """Ensure ignore is still honored if structural drop did not run."""
        src = pl.DataFrame({"id": [1], "noise": [1], "val": [10], "other": ["a"]})
        tgt = pl.DataFrame({"id": [1], "noise": [9], "val": [10], "other": ["a"]})
        config = DiffConfig(
            primary_keys=["id"],
            rules=[
                DiffRule(column_names=["noise"], ignore=True),
                DiffRule(column_names=["val"], cast_to="Int64"),
            ],
        )
        engine = DiffEngine(config, src.lazy(), tgt.lazy())
        mocker.patch.object(engine, "_align_structure")

        summary = engine.run().summary

        assert summary.is_match is True
        assert "noise" not in summary.column_mismatches

    def test_it_leaves_an_ignored_cast_out_of_the_temporal_pass(
        self, mocker: MockerFixture
    ) -> None:
        """Ensure an ignored cast_to rewrites no column, even if alignment kept it."""
        src = pl.DataFrame({"id": [1], "noise": ["1"], "val": [10]})
        tgt = pl.DataFrame({"id": [1], "noise": ["1"], "val": [10]})
        config = DiffConfig(
            primary_keys=["id"],
            rules=[DiffRule(column_names=["noise"], ignore=True, cast_to="Int64")],
        )
        engine = DiffEngine(config, src.lazy(), tgt.lazy())
        mocker.patch.object(engine, "_align_structure")

        summary = engine.run().summary

        assert summary.is_match is True

    def test_it_flags_strict_type_mismatches_when_nulls_are_not_equal(self) -> None:
        """Ensure the strict-types miss path does not require treat_null."""
        src = pl.DataFrame({"id": [1], "val": [10.0]})
        tgt = pl.DataFrame({"id": [1], "val": [10]})
        config = DiffConfig(
            primary_keys=["id"],
            strict_types=True,
            default_treat_null_as_equal=False,
        )
        summary = DiffEngine(config, src.lazy(), tgt.lazy()).run().summary

        assert summary.is_match is False


def _propose(
    source: pl.DataFrame,
    target: pl.DataFrame,
    *,
    rules: list[DiffRule] | None = None,
    primary_keys: list[str] | None = None,
    strict_types: bool = False,
    schema_mode: SchemaMode = "exact",
    min_confidence: float = 0.95,
    min_support: int = 5,
    sample_fraction: float = 1.0,
) -> list[ValueMapProposal]:
    """Propose value maps for two in-memory frames keyed on `id` by default."""
    config = DiffConfig(
        primary_keys=primary_keys or ["id"],
        rules=rules or [],
        strict_types=strict_types,
        schema_mode=schema_mode,
    )
    return DiffEngine(config, source.lazy(), target.lazy()).propose_value_maps(
        min_confidence=min_confidence, min_support=min_support, sample_fraction=sample_fraction
    )


def _codes(
    source: Sequence[str | None], target: Sequence[str | None]
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Pair two code columns row by row under ascending ids."""
    ids = list(range(len(source)))
    return (
        pl.DataFrame({"id": ids, "gender": pl.Series(source, dtype=pl.String)}),
        pl.DataFrame({"id": ids, "gender": pl.Series(target, dtype=pl.String)}),
    )


class TestValueMapProposals:
    """Validate value_map proposals drawn from how source and target values line up."""

    def test_it_proposes_a_mapping_the_rows_overwhelmingly_agree_on(self) -> None:
        """Ensure M lines up with Male in 999 of 1,000 rows, counting the one that already matches."""
        src, tgt = _codes(["M"] * 1000, ["Male"] * 999 + ["M"])

        (proposal,) = _propose(src, tgt)

        assert proposal.column == "gender"
        assert proposal.value_map == {"M": "Male"}
        assert proposal.governing_rule_index is None
        (entry,) = proposal.entries
        assert (entry.source_value, entry.target_value) == ("M", "Male")
        assert (entry.rows, entry.agreeing_rows) == (1000, 999)
        assert entry.confidence == 0.999

    def test_it_holds_back_a_mapping_below_the_confidence_floor(self) -> None:
        """Ensure 90 agreeing rows out of 100 is not enough at the default 95%."""
        src, tgt = _codes(["M"] * 100, ["Male"] * 90 + ["Man"] * 10)

        assert _propose(src, tgt) == []

    @pytest.mark.parametrize(("min_support", "proposed"), [(5, False), (4, True)])
    def test_it_needs_enough_agreeing_rows(self, min_support: int, proposed: bool) -> None:
        """Ensure four coincidences stay a coincidence unless the caller lowers the bar."""
        src, tgt = _codes(["M"] * 4, ["Male"] * 4)

        proposals = _propose(src, tgt, min_support=min_support)

        assert bool(proposals) is proposed

    def test_it_proposes_nothing_for_values_that_already_match(self) -> None:
        """Ensure an identity is never offered as a mapping."""
        src, tgt = _codes(["M"] * 10, ["M"] * 10)

        assert _propose(src, tgt) == []

    @pytest.mark.parametrize(("min_confidence", "proposed"), [(0.96, False), (0.95, True)])
    def test_it_counts_rows_with_a_null_target_against_the_mapping(
        self, min_confidence: float, proposed: bool
    ) -> None:
        """Ensure 95 Male targets and 5 missing ones make a 95% mapping, not a certain one."""
        src, tgt = _codes(["M"] * 100, ["Male"] * 95 + [None] * 5)

        proposals = _propose(src, tgt, min_confidence=min_confidence)

        assert bool(proposals) is proposed
        if proposals:
            assert proposals[0].entries[0].rows == 100

    def test_it_ignores_rows_whose_source_value_is_missing(self) -> None:
        """Ensure a NULL is never a key, since a value_map cannot map one."""
        src, tgt = _codes([None] * 10 + ["M"] * 5, ["Male"] * 15)

        (proposal,) = _propose(src, tgt)

        assert proposal.value_map == {"M": "Male"}

    def test_it_keeps_existing_entries_and_lists_only_the_new_ones(self) -> None:
        """Ensure a proposal extends the governing rule's map instead of replacing it."""
        src, tgt = _codes(["M"] * 5 + ["F"] * 5, ["Male"] * 5 + ["Female"] * 5)
        rules = [DiffRule(column_names=["gender"], value_map={"F": "Female"})]

        (proposal,) = _propose(src, tgt, rules=rules)

        assert proposal.value_map == {"F": "Female", "M": "Male"}
        assert [entry.source_value for entry in proposal.entries] == ["M"]
        assert proposal.governing_rule_index == 0

    def test_it_cannot_propose_for_values_an_existing_entry_produces(self) -> None:
        """Ensure rows already mapped by the rule are left out, whatever they now compare to."""
        src, tgt = _codes(["M"] * 5, ["Male"] * 5)
        rules = [DiffRule(column_names=["gender"], value_map={"M": "Man"})]

        assert _propose(src, tgt, rules=rules) == []

    def test_it_proposes_folded_values_when_the_rule_folds_case(self) -> None:
        """Ensure keys match the lowercased text the value_map stage actually sees."""
        src, tgt = _codes(["M"] * 5, ["Male"] * 5)
        rules = [DiffRule(column_names=["gender"], case_insensitive=True)]

        (proposal,) = _propose(src, tgt, rules=rules)

        assert proposal.value_map == {"m": "male"}

    def test_it_skips_columns_whose_mapped_text_is_transformed_again(self) -> None:
        """Ensure a map is proposed only where its output is compared exactly as written."""
        codes = ["M"] * 5
        src = pl.DataFrame(
            {
                "id": list(range(5)),
                "number": [1] * 5,
                "padded": codes,
                "parsed": codes,
                "counted": codes,
                "texted": codes,
            }
        )
        tgt = pl.DataFrame(
            {
                "id": list(range(5)),
                "number": [2] * 5,
                "padded": ["Male"] * 5,
                "parsed": ["Male"] * 5,
                "counted": ["Male"] * 5,
                "texted": ["Male"] * 5,
            }
        )
        rules = [
            DiffRule(column_names=["padded"], pad_zeros=3),
            DiffRule(column_names=["parsed"], datetime_format="%Y"),
            DiffRule(column_names=["counted"], cast_to="Int64"),
            DiffRule(column_names=["texted"], cast_to="String"),
        ]

        proposals = _propose(src, tgt, rules=rules)

        assert [proposal.column for proposal in proposals] == ["texted"]

    def test_it_skips_keys_ignored_columns_and_columns_the_target_lacks(self) -> None:
        """Ensure only compared columns are considered."""
        src = pl.DataFrame(
            {"code": ["A", "B", "C", "D", "E"], "ignored": ["M"] * 5, "legacy": ["M"] * 5}
        )
        tgt = pl.DataFrame({"code": ["A", "B", "C", "D", "E"], "ignored": ["Male"] * 5})
        rules = [DiffRule(column_names=["ignored"], ignore=True)]

        proposals = _propose(
            src, tgt, rules=rules, primary_keys=["code"], schema_mode="intersection"
        )

        assert proposals == []

    @pytest.mark.parametrize(("strict_types", "expected"), [(False, {"Y": "1"}), (True, None)])
    def test_it_maps_text_onto_the_text_form_of_a_non_text_target(
        self, strict_types: bool, expected: dict[str, str] | None
    ) -> None:
        """Ensure the target is read as the text it is compared as, unless types must match."""
        src = pl.DataFrame({"id": list(range(5)), "flag": ["Y"] * 5})
        tgt = pl.DataFrame({"id": list(range(5)), "flag": [1] * 5})

        proposals = _propose(src, tgt, strict_types=strict_types)

        assert (proposals[0].value_map if proposals else None) == expected

    def test_it_joins_on_keys_normalized_by_their_own_value_map(self) -> None:
        """Ensure keys are mapped exactly as a run maps them, so rows still pair up."""
        src = pl.DataFrame({"code": [f"K{i}" for i in range(5)], "gender": ["M"] * 5})
        tgt = pl.DataFrame({"code": [f"k{i}" for i in range(5)], "gender": ["Male"] * 5})
        rules = [DiffRule(column_names=["code"], value_map={f"K{i}": f"k{i}" for i in range(5)})]

        (proposal,) = _propose(src, tgt, rules=rules, primary_keys=["code"])

        assert proposal.value_map == {"M": "Male"}
        assert proposal.entries[0].rows == 5

    def test_it_reports_a_renamed_column_under_its_target_name(self) -> None:
        """Ensure the proposal names the column as results do and points at its rule."""
        src = pl.DataFrame({"id": list(range(5)), "sex": ["M"] * 5})
        tgt = pl.DataFrame({"id": list(range(5)), "gender": ["Male"] * 5})
        rules = [DiffRule(column_names=["sex"], rename_to="gender")]

        (proposal,) = _propose(src, tgt, rules=rules)

        assert proposal.column == "gender"
        assert proposal.governing_rule_index == 0

    def test_it_refuses_duplicate_keys(self) -> None:
        """Ensure a key that repeats fails as it does in a run, rather than inflating counts."""
        src, tgt = _codes(["M"] * 5, ["Male"] * 5)
        src = src.with_columns(pl.lit(1).alias("id"))

        with pytest.raises(DataIntegrityError):
            _propose(src, tgt)

    @pytest.mark.parametrize(
        ("setting", "value", "message"),
        [
            pytest.param("min_confidence", 0.5, "min_confidence", id="confidence-at-half"),
            pytest.param("min_confidence", 1.5, "min_confidence", id="confidence-above-one"),
            pytest.param("min_confidence", float("nan"), "min_confidence", id="confidence-nan"),
            pytest.param("min_support", 0, "min_support", id="support-zero"),
            pytest.param("sample_fraction", 0.0, "sample_fraction", id="fraction-zero"),
            pytest.param("sample_fraction", 1.5, "sample_fraction", id="fraction-above-one"),
        ],
    )
    def test_it_rejects_thresholds_that_cannot_work(
        self, setting: str, value: float, message: str
    ) -> None:
        """Ensure an unusable threshold fails as configuration before any rows are read."""
        src, tgt = _codes(["M"] * 5, ["Male"] * 5)
        engine = DiffEngine(DiffConfig(primary_keys=["id"]), src.lazy(), tgt.lazy())

        with pytest.raises(ConfigError, match=message):
            engine.propose_value_maps(**{setting: value})  # type: ignore[arg-type]

    def test_it_samples_the_same_rows_every_time(self) -> None:
        """Ensure a sample is drawn by key, so repeating a run repeats its counts."""
        src, tgt = _codes(["M"] * 1000, ["Male"] * 1000)

        (first,) = _propose(src, tgt, sample_fraction=0.5)
        (second,) = _propose(src, tgt, sample_fraction=0.5)
        (everything,) = _propose(src, tgt)

        assert first == second
        assert 0 < first.entries[0].rows < 1000
        assert everything.entries[0].rows == 1000

    def test_it_leaves_the_engine_ready_to_run(self) -> None:
        """Ensure proposing works on a copy, so the same engine still compares as before."""
        src, tgt = _codes(["M"] * 5 + ["F"], ["Male"] * 5 + ["F"])
        config = DiffConfig(primary_keys=["id"])
        engine = DiffEngine(config, src.lazy(), tgt.lazy())

        engine.propose_value_maps()

        assert engine.run().summary == DiffEngine(config, src.lazy(), tgt.lazy()).run().summary

    def test_it_proposes_nothing_without_a_text_column(self) -> None:
        """Ensure numeric-only data returns an empty list rather than an error."""
        src = pl.DataFrame({"id": [1, 2], "amount": [1.0, 2.0]})
        tgt = pl.DataFrame({"id": [1, 2], "amount": [1.5, 2.5]})

        assert _propose(src, tgt) == []

    def test_it_loads_file_sources_from_configs(self, tmp_path: Path) -> None:
        """Ensure the configuration entry point reads files the way a run does."""
        src, tgt = _codes(["M"] * 5, ["Male"] * 5)
        src.write_parquet(tmp_path / "source.parquet")
        tgt.write_parquet(tmp_path / "target.parquet")

        (proposal,) = DiffEngine.propose_value_maps_from_configs(
            DiffConfig(primary_keys=["id"]),
            SourceConfig(path=str(tmp_path / "source.parquet"), format="parquet"),
            SourceConfig(path=str(tmp_path / "target.parquet"), format="parquet"),
        )

        assert proposal.value_map == {"M": "Male"}

    def test_it_names_what_a_side_read_when_a_key_is_missing(self, tmp_path: Path) -> None:
        """Ensure a proposal run fails as a comparison does, naming the file and its format."""
        src, tgt = _codes(["M"] * 5, ["Male"] * 5)
        src.write_csv(tmp_path / "source.data", separator=";")
        tgt.write_parquet(tmp_path / "target.parquet")

        with pytest.raises(ConfigError, match="read as csv since `format` is not set"):
            DiffEngine.propose_value_maps_from_configs(
                DiffConfig(primary_keys=["id"]),
                SourceConfig(path=str(tmp_path / "source.data")),
                SourceConfig(path=str(tmp_path / "target.parquet"), format="parquet"),
            )

    def test_it_refuses_a_warehouse_paired_with_a_file_without_connecting(
        self, mocker: MockerFixture
    ) -> None:
        """Ensure a warehouse table cannot be crosswalked against a file, nor a session opened."""
        connector = mocker.patch("veridelta._warehouses.SnowflakeConnector")
        warehouse = SnowflakeConfig(
            table="ANALYTICS.PUBLIC.EVENTS",
            account="xy12345",
            user="analyst",
            warehouse="COMPUTE_WH",
            database="ANALYTICS",
            schema_name="PUBLIC",
        )

        with pytest.raises(ConnectorError, match="Mixed file/lakehouse/database and warehouse"):
            DiffEngine.propose_value_maps_from_configs(
                DiffConfig(primary_keys=["id"]), warehouse, SourceConfig(path="target.csv")
            )

        connector.assert_not_called()


def _tolerance_changes(
    source: pl.Series, target: pl.Series, *, absolute: float = 0.0, relative: float = 0.0
) -> int:
    """Compare one value column under a tolerance and count the changed rows."""
    ids = pl.Series("id", range(len(source)))
    config = DiffConfig(
        primary_keys=["id"],
        rules=[
            DiffRule(
                column_names=["value"], absolute_tolerance=absolute, relative_tolerance=relative
            )
        ],
    )
    result = DiffEngine(
        config,
        pl.DataFrame([ids, source.alias("value")]).lazy(),
        pl.DataFrame([ids, target.alias("value")]).lazy(),
    ).run()
    return result.summary.changed_count


class TestIntegerToleranceWidth:
    """Keep integer tolerances from wrapping around the column's type."""

    def test_a_difference_wider_than_the_type_is_not_forgiven(self) -> None:
        """Ensure Int8 100 and -100 differ by 200, not by the wrapped -56."""
        changed = _tolerance_changes(
            pl.Series([100], dtype=pl.Int8), pl.Series([-100], dtype=pl.Int8), absolute=1.0
        )

        assert changed == 1

    def test_the_extremes_of_int64_differ(self) -> None:
        """Ensure the widest signed difference is measured exactly."""
        changed = _tolerance_changes(
            pl.Series([-(2**63)], dtype=pl.Int64),
            pl.Series([2**63 - 1], dtype=pl.Int64),
            absolute=1.0,
        )

        assert changed == 1

    def test_a_relative_allowance_uses_the_true_magnitude(self) -> None:
        """Ensure `abs(-128)` on Int8 is 128, so -127 is within half of it."""
        changed = _tolerance_changes(
            pl.Series([-128], dtype=pl.Int8), pl.Series([-127], dtype=pl.Int8), relative=0.5
        )

        assert changed == 0

    def test_unsigned_extremes_differ(self) -> None:
        """Ensure 0 and the UInt64 maximum are never within a small allowance."""
        changed = _tolerance_changes(
            pl.Series([0], dtype=pl.UInt64), pl.Series([2**64 - 1], dtype=pl.UInt64), absolute=1.0
        )

        assert changed == 1

    def test_text_cast_to_a_narrow_integer_is_widened_too(self) -> None:
        """Ensure a target soft-cast to the source's Int8 is measured without wrapping."""
        changed = _tolerance_changes(
            pl.Series([100], dtype=pl.Int8), pl.Series(["-100"]), absolute=1.0
        )

        assert changed == 1

    @pytest.mark.parametrize(
        ("source", "target", "changed"),
        [
            pytest.param([5, 7], [7, 5], 0, id="within"),
            pytest.param([5, 7], [9, 2], 2, id="beyond"),
        ],
    )
    def test_mixed_integer_widths_still_compare_by_value(
        self, source: list[int], target: list[int], changed: int
    ) -> None:
        """Ensure Int8 against Int64 keeps its ordinary verdicts."""
        assert (
            _tolerance_changes(
                pl.Series(source, dtype=pl.Int8),
                pl.Series(target, dtype=pl.Int64),
                absolute=2.0,
            )
            == changed
        )


class TestFractionalSeconds:
    """Read `%f` in `datetime_format` as Python does: a fraction of a second."""

    @pytest.mark.parametrize(
        ("python", "polars"),
        [
            pytest.param("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S%.f", id="dot-fraction"),
            pytest.param("%H%M%S%f", "%H%M%S%6f", id="bare-fraction"),
            pytest.param("100%%f %Y", "100%%f %Y", id="escaped-percent"),
            pytest.param("%%.%f", "%%%.f", id="escape-then-fraction"),
            pytest.param("%Y-%m-%d", "%Y-%m-%d", id="no-fraction"),
        ],
    )
    def test_it_spells_the_fraction_for_polars(self, python: str, polars: str) -> None:
        """Ensure only a `%f` directive is rewritten, never an escaped `%%f`."""
        assert polars_datetime_format(python) == polars

    def test_it_parses_one_to_six_digits_as_a_fraction(self) -> None:
        """Ensure `.5` is half a second, not five nanoseconds."""
        stamps = ["2026-01-02 01:02:03.5", "2026-01-02 01:02:03.123", "2026-01-02 01:02:03.123456"]
        target = [
            datetime(2026, 1, 2, 1, 2, 3, 500000),
            datetime(2026, 1, 2, 1, 2, 3, 123000),
            datetime(2026, 1, 2, 1, 2, 3, 123456),
        ]
        config = DiffConfig(
            primary_keys=["id"],
            rules=[DiffRule(column_names=["ts"], datetime_format="%Y-%m-%d %H:%M:%S.%f")],
        )

        result = DiffEngine(
            config,
            pl.DataFrame({"id": [1, 2, 3], "ts": stamps}).lazy(),
            pl.DataFrame({"id": [1, 2, 3], "ts": target}).lazy(),
        ).run()

        assert result.summary.changed_count == 0


class TestWideIntegerColumns:
    """Validate which pushdown columns subtract in a wider integer type."""

    def test_it_names_integer_pairs_under_a_tolerance(self) -> None:
        """Ensure only tolerance columns that compare as integers on both sides are named."""
        source = pl.Schema(
            {
                "id": pl.Int64,
                "qty": pl.Int8,
                "legacy_units": pl.UInt32,
                "price": pl.Int64,
                "code": pl.String,
                "exact": pl.Int64,
                "padded": pl.Int64,
            }
        )
        target = pl.Schema(
            {
                "id": pl.Int64,
                "qty": pl.Int64,
                "units": pl.UInt32,
                "price": pl.Float64,
                "code": pl.Int64,
                "exact": pl.Int64,
                "padded": pl.Int64,
            }
        )
        config = DiffConfig(
            primary_keys=["id"],
            default_absolute_tolerance=1.0,
            rules=[
                DiffRule(column_names=["legacy_units"], rename_to="units"),
                DiffRule(column_names=["code"], cast_to="Int64"),
                DiffRule(column_names=["exact"], absolute_tolerance=0.0),
                DiffRule(column_names=["padded"], pad_zeros=5),
            ],
        )
        rules = resolve_pushdown_rules(config, source, target)

        assert wide_integer_columns(config, rules, source, target) == {"qty", "units", "code"}


class TestTypeDriftColumns:
    """Validate which pushdown columns `strict_types` fails outright."""

    _SOURCE = pl.Schema(
        {
            "id": pl.Int64(),
            "ratio": pl.Float64(),
            "qty": pl.Int64(),
            "code": pl.String(),
            "price": pl.Decimal(10, 2),
            "seen": pl.String(),
        }
    )
    _TARGET = pl.Schema(
        {
            "id": pl.Int64(),
            "ratio": pl.Int64(),
            "qty": pl.Int64(),
            "code": pl.Int64(),
            "price": pl.Decimal(12, 4),
            "seen": pl.Datetime("us"),
        }
    )
    _RULES = (
        DiffRule(column_names=["code"], cast_to="Int64"),
        DiffRule(column_names=["seen"], datetime_format="%Y-%m-%d"),
    )

    def test_it_names_columns_whose_normalized_types_differ(self) -> None:
        """Ensure types are compared after normalization, as a local run compares them."""
        config = DiffConfig(primary_keys=["id"], strict_types=True, rules=list(self._RULES))
        rules = resolve_pushdown_rules(config, self._SOURCE, self._TARGET)

        assert type_drift_columns(config, rules, self._SOURCE, self._TARGET) == {
            "ratio",
            "price",
        }

    def test_it_names_nothing_unless_strict(self) -> None:
        """Ensure the default comparison by value is left alone."""
        config = DiffConfig(primary_keys=["id"], rules=list(self._RULES))
        rules = resolve_pushdown_rules(config, self._SOURCE, self._TARGET)

        assert type_drift_columns(config, rules, self._SOURCE, self._TARGET) == frozenset()


_KEY_TYPES: Final = [
    pl.Int64(),
    pl.Int32(),
    pl.UInt64(),
    pl.Float64(),
    pl.Float32(),
    pl.Decimal(10, 2),
    pl.Decimal(12, 2),
    pl.String(),
    pl.Categorical(),
    pl.Boolean(),
    pl.Date(),
    pl.Datetime("us"),
    pl.Datetime("ns"),
    pl.Datetime("us", "UTC"),
]
"""Key types a source may hold, each paired with every other in the join check below."""


def _keys(dtype: pl.DataType, values: Sequence[object]) -> pl.LazyFrame:
    """Return a frame keyed on `id` of one type, with one compared column."""
    return pl.LazyFrame({"id": pl.Series(values, dtype=dtype), "v": list(range(len(values)))})


class TestMixedKeyTypes:
    """Validate that a primary key whose two sides cannot pair rows fails with a cause, not a crash."""

    @pytest.mark.parametrize("source_type", _KEY_TYPES, ids=str)
    @pytest.mark.parametrize("target_type", _KEY_TYPES, ids=str)
    def test_it_allows_exactly_the_pairs_a_join_pairs(
        self, source_type: pl.DataType, target_type: pl.DataType
    ) -> None:
        """Ensure the check agrees with Polars, so it neither refuses a pair that joins nor lets one crash."""
        source = pl.LazyFrame(schema={"id": source_type})
        target = pl.LazyFrame(schema={"id": target_type})
        try:
            source.join(target, on="id", how="anti").collect()
        except pl.exceptions.PolarsError:
            joins = False
        else:
            joins = True

        assert pairable(source_type, target_type) is joins

    @pytest.mark.parametrize(
        ("source", "target"),
        [
            pytest.param(
                _keys(pl.Int64(), [1, 2]), _keys(pl.String(), ["1", "2"]), id="number-text"
            ),
            pytest.param(
                _keys(pl.Int64(), [1, 2]), _keys(pl.Float64(), [1, 2]), id="integer-float"
            ),
            pytest.param(
                _keys(pl.Decimal(10, 2), [1, 2]),
                _keys(pl.Decimal(12, 2), [1, 2]),
                id="two-decimals",
            ),
            pytest.param(
                _keys(pl.Date(), [date(2026, 1, 1)]),
                _keys(pl.Datetime("us"), [datetime(2026, 1, 1)]),
                id="date-timestamp",
            ),
        ],
    )
    def test_a_run_names_the_key_and_both_types(
        self, source: pl.LazyFrame, target: pl.LazyFrame
    ) -> None:
        """Ensure the run fails with a configuration error before any join, naming the remedy."""
        source_type = source.collect_schema()["id"]
        target_type = target.collect_schema()["id"]

        with pytest.raises(ConfigError) as caught:
            DiffEngine(DiffConfig(primary_keys=["id"]), source, target).run()

        message = str(caught.value)
        assert f"'id' ({source_type} in the source, {target_type} in the target)" in message
        assert "cast_to" in message

    def test_it_names_only_the_keys_that_cannot_pair(self) -> None:
        """Ensure one error lists every mixed key, and leaves out a key of two integer types."""
        source = pl.LazyFrame(
            {"region": ["n"], "day": [date(2026, 1, 1)], "seq": pl.Series([1], dtype=pl.Int32)}
        )
        target = pl.LazyFrame({"region": [1], "day": [datetime(2026, 1, 1)], "seq": [1]})
        config = DiffConfig(primary_keys=["region", "day", "seq"])

        with pytest.raises(ConfigError) as caught:
            DiffEngine.validate_rules(config, source, target)

        message = str(caught.value)
        assert "'region' (String in the source, Int64 in the target), 'day' (Date" in message
        assert "'seq'" not in message

    def test_two_integer_types_pair_rows(self) -> None:
        """Ensure keys of two integer widths pair as one, as they always have."""
        source = _keys(pl.Int32(), [1, 2, 3])
        target = _keys(pl.Int64(), [2, 3, 4])

        summary = DiffEngine(DiffConfig(primary_keys=["id"]), source, target).run().summary

        assert (summary.added_count, summary.removed_count) == (1, 1)

    def test_a_cast_on_the_key_pairs_the_rows(self) -> None:
        """Ensure the remedy the error names works: the cast applies before rows are paired."""
        source = _keys(pl.String(), [" 1", "2 ", "3"])
        target = _keys(pl.Int64(), [1, 2, 3])
        config = DiffConfig(
            primary_keys=["id"],
            rules=[DiffRule(column_names=["id"], whitespace_mode="both", cast_to="Int64")],
        )

        summary = DiffEngine(config, source, target).run().summary

        assert summary.is_perfect_match

    def test_crosswalk_fails_the_same_way(self) -> None:
        """Ensure value maps, which pair rows on the keys too, fail with the cause and not a crash."""
        source = pl.LazyFrame({"id": [1, 2], "code": ["a", "b"]})
        target = pl.LazyFrame({"id": ["1", "2"], "code": ["A", "B"]})

        with pytest.raises(
            ConfigError, match=r"'id' \(Int64 in the source, String in the target\)"
        ):
            DiffEngine(DiffConfig(primary_keys=["id"]), source, target).propose_value_maps()


class TestMixedPushdownTypes:
    """Validate which pairs of types pushdown refuses, where a database would convert one side."""

    @staticmethod
    def _refuse(config: DiffConfig, source: pl.Schema, target: pl.Schema) -> None:
        refuse_mixed_pushdown_types(
            config, resolve_pushdown_rules(config, source, target), source, target
        )

    @pytest.mark.parametrize(
        ("source_type", "target_type"),
        [
            pytest.param(pl.String(), pl.Int64(), id="text-number"),
            pytest.param(pl.String(), pl.Datetime("us"), id="text-timestamp"),
            pytest.param(pl.Date(), pl.Datetime("us"), id="date-timestamp"),
            pytest.param(pl.Int64(), pl.Boolean(), id="number-boolean"),
        ],
    )
    def test_it_refuses_two_types_a_database_converts_itself(
        self, source_type: pl.DataType, target_type: pl.DataType
    ) -> None:
        """Ensure the error names the column and both types, and how to resolve them."""
        source = pl.Schema({"id": pl.Int64(), "value": source_type})
        target = pl.Schema({"id": pl.Int64(), "value": target_type})

        with pytest.raises(ConfigError) as caught:
            self._refuse(DiffConfig(primary_keys=["id"]), source, target)

        message = str(caught.value)
        assert f"'value' ({source_type} in the source, {target_type} in the target)" in message
        assert "cast_to" in message
        assert "strict_types: true" in message

    def test_it_names_every_refused_column_under_its_target_name(self) -> None:
        """Ensure one error lists each column, renamed ones by the name they are compared as."""
        source = pl.Schema({"id": pl.Int64(), "code": pl.String(), "legacy_day": pl.Date()})
        target = pl.Schema({"id": pl.Int64(), "code": pl.Int64(), "day": pl.Datetime("us")})
        config = DiffConfig(
            primary_keys=["id"],
            rules=[DiffRule(column_names=["legacy_day"], rename_to="day")],
        )

        with pytest.raises(ConfigError, match=r"'code' \(String.*'day' \(Date"):
            self._refuse(config, source, target)

    @pytest.mark.parametrize(
        ("source_type", "target_type"),
        [
            pytest.param(pl.Int32(), pl.Float64(), id="two-numbers"),
            pytest.param(pl.Decimal(10, 2), pl.Int64(), id="decimal-and-integer"),
            pytest.param(pl.Datetime("us"), pl.Datetime("ns"), id="two-timestamp-units"),
            pytest.param(pl.String(), pl.String(), id="one-type"),
        ],
    )
    def test_it_lets_through_pairs_a_database_compares_as_a_local_run_does(
        self, source_type: pl.DataType, target_type: pl.DataType
    ) -> None:
        """Ensure numbers compare by value and one kind of type compares as it is."""
        source = pl.Schema({"id": pl.Int64(), "value": source_type})
        target = pl.Schema({"id": pl.Int64(), "value": target_type})

        self._refuse(DiffConfig(primary_keys=["id"]), source, target)

    def test_a_rule_that_gives_both_sides_one_type_resolves_the_pair(self) -> None:
        """Ensure the types are read after `cast_to` and `datetime_format`, as a local run reads them."""
        source = pl.Schema({"id": pl.Int64(), "code": pl.String(), "seen": pl.String()})
        target = pl.Schema({"id": pl.Int64(), "code": pl.Int64(), "seen": pl.Datetime("us")})
        config = DiffConfig(
            primary_keys=["id"],
            rules=[
                DiffRule(column_names=["code"], cast_to="Int64"),
                DiffRule(column_names=["seen"], datetime_format="%Y-%m-%d"),
            ],
        )

        self._refuse(config, source, target)

    def test_strict_types_leaves_the_pair_to_fail_as_type_drift(self) -> None:
        """Ensure `strict_types` fails the column instead, as a local run does."""
        source = pl.Schema({"id": pl.Int64(), "value": pl.String()})
        target = pl.Schema({"id": pl.Int64(), "value": pl.Int64()})

        self._refuse(DiffConfig(primary_keys=["id"], strict_types=True), source, target)


class TestRuleDryRun:
    """Validate `DiffEngine.validate_rules`, the schema-only half of a run."""

    def test_it_returns_the_columns_a_run_would_compare(self) -> None:
        """Ensure keys, ignored columns, and one-sided columns are left out, renames applied."""
        src = pl.DataFrame(
            schema={"id": pl.Int64, "amt": pl.Float64, "note": pl.String, "legacy": pl.String}
        ).lazy()
        tgt = pl.DataFrame(schema={"id": pl.Int64, "amount": pl.Float64, "note": pl.String}).lazy()
        config = DiffConfig(
            primary_keys=["id"],
            schema_mode="allow_removals",
            rules=[
                DiffRule(column_names=["amt"], rename_to="amount"),
                DiffRule(column_names=["note"], ignore=True),
            ],
        )

        assert DiffEngine.validate_rules(config, src, tgt) == ["amount"]

    def test_it_reads_no_rows(self) -> None:
        """Ensure repeated keys pass: they are found by reading rows, which a dry run never does."""
        frame = pl.DataFrame({"id": [1, 1], "amount": [1.0, 2.0]}).lazy()
        config = DiffConfig(primary_keys=["id"])

        assert DiffEngine.validate_rules(config, frame, frame) == ["amount"]
        with pytest.raises(DataIntegrityError):
            DiffEngine(config, frame, frame).run()

    def test_it_refuses_a_rule_the_run_cannot_honor(self) -> None:
        """Ensure an unusable sentinel fails here exactly as it fails a run."""
        frame = pl.DataFrame(schema={"id": pl.Int64, "amount": pl.Int64}).lazy()
        config = DiffConfig(
            primary_keys=["id"],
            rules=[DiffRule(column_names=["amount"], null_values=["N/A"])],
        )

        with pytest.raises(ConfigError, match="cannot hold any of the null_values"):
            DiffEngine.validate_rules(config, frame, frame)

    def test_it_needs_the_fuzzy_extra_for_a_similarity_rule(self, mocker: MockerFixture) -> None:
        """Ensure a similarity limit without its extra fails before any data moves."""
        mocker.patch("veridelta._matching.rapidfuzz_distance", None)
        frame = pl.DataFrame(schema={"id": pl.Int64, "name": pl.String}).lazy()
        config = DiffConfig(
            primary_keys=["id"],
            rules=[DiffRule(column_names=["name"], max_levenshtein_distance=1)],
        )

        with pytest.raises(ConfigError, match=r"veridelta\[fuzzy\]"):
            DiffEngine.validate_rules(config, frame, frame)

    def test_it_enforces_the_schema_contract_first(self) -> None:
        """Ensure a missing primary key fails as it does in `validate_schemas`."""
        src = pl.DataFrame(schema={"id": pl.Int64}).lazy()
        tgt = pl.DataFrame(schema={"key": pl.Int64}).lazy()

        with pytest.raises(
            ConfigError, match="The primary key 'id' is not among the columns of the target"
        ):
            DiffEngine.validate_rules(DiffConfig(primary_keys=["id"]), src, tgt)


_AVRO_COLUMNS = {
    "int64": pl.Series([1, None], dtype=pl.Int64),
    "int32": pl.Series([2, None], dtype=pl.Int32),
    "float64": pl.Series([1.5, None], dtype=pl.Float64),
    "float32": pl.Series([2.5, None], dtype=pl.Float32),
    "text": pl.Series(["a", None], dtype=pl.String),
    "flag": pl.Series([True, None], dtype=pl.Boolean),
    "day": pl.Series([date(2024, 1, 2), None], dtype=pl.Date),
    "stamp_us": pl.Series([datetime(2024, 1, 2, 3, 4, 5, 6), None], dtype=pl.Datetime("us")),
    "stamp_ms": pl.Series([datetime(2024, 1, 2, 3, 4, 5), None], dtype=pl.Datetime("ms")),
    "amount": pl.Series([Decimal("1.50"), None], dtype=pl.Decimal(10, 2)),
    "blob": pl.Series([b"x", None], dtype=pl.Binary),
}
"""One column per dtype the Polars Avro writer supports, each holding a NULL."""


class TestAvroLoader:
    """Validate reading Avro object container files."""

    def test_it_round_trips_every_writable_dtype_with_nulls(self, tmp_path: Path) -> None:
        """Ensure the types and NULLs an Avro writer stores are the ones compared."""
        frame = pl.DataFrame({"id": [1, 2], **_AVRO_COLUMNS})
        path = tmp_path / "events.avro"
        frame.write_avro(path)

        loaded = LoaderFactory.load(SourceConfig(path=str(path), format="avro")).collect()

        assert loaded.schema == frame.schema
        assert loaded.equals(frame)

    def test_it_passes_reader_options_through(self, tmp_path: Path) -> None:
        """Ensure `columns` and `n_rows` reach `pl.read_avro`."""
        path = tmp_path / "events.avro"
        pl.DataFrame({"id": [1, 2, 3], "name": ["a", "b", "c"]}).write_avro(path)
        config = SourceConfig(
            path=str(path), format="avro", options={"columns": ["name"], "n_rows": 2}
        )

        loaded = LoaderFactory.load(config).collect()

        assert loaded.to_dict(as_series=False) == {"name": ["a", "b"]}

    def test_an_empty_file_keeps_its_schema(self, tmp_path: Path) -> None:
        """Ensure zero rows still carry the columns and types a schema check reads."""
        path = tmp_path / "empty.avro"
        pl.DataFrame(schema={"id": pl.Int64, "name": pl.String}).write_avro(path)

        loaded = LoaderFactory.load(SourceConfig(path=str(path), format="avro"))

        assert loaded.collect_schema() == pl.Schema({"id": pl.Int64, "name": pl.String})

    def test_it_compares_against_parquet(self, tmp_path: Path) -> None:
        """Ensure an Avro export and a Parquet copy compare like any two files."""
        avro, parquet = tmp_path / "legacy.avro", tmp_path / "modern.parquet"
        pl.DataFrame({"id": [1, 2, 3], "amount": [10.0, 20.0, 30.0]}).write_avro(avro)
        pl.DataFrame({"id": [1, 2, 4], "amount": [10.0, 20.5, 40.0]}).write_parquet(parquet)

        summary = DiffEngine.run_from_configs(
            DiffConfig(primary_keys=["id"]),
            SourceConfig(path=str(avro), format="avro"),
            SourceConfig(path=str(parquet), format="parquet"),
        ).summary

        assert (summary.changed_count, summary.added_count, summary.removed_count) == (1, 1, 1)


_CAST_SAMPLES: Final = [
    pl.Series([b"\x01"], dtype=pl.Binary),
    pl.Series(["2026-01-01"], dtype=pl.String),
    pl.Series(["a"], dtype=pl.Categorical),
    pl.Series([1], dtype=pl.Int8),
    pl.Series([1], dtype=pl.UInt32),
    pl.Series([1.5], dtype=pl.Float64),
    pl.Series([True], dtype=pl.Boolean),
    pl.Series([Decimal("1.50")], dtype=pl.Decimal(10, 2)),
    pl.Series([date(2026, 1, 1)], dtype=pl.Date),
    pl.Series([datetime(2026, 1, 1)], dtype=pl.Datetime("us")),
    pl.Series([time(1, 2)], dtype=pl.Time),
    pl.Series([timedelta(seconds=1)], dtype=pl.Duration("us")),
    pl.Series([[1]], dtype=pl.List(pl.Int64)),
]

_REFUSED_AHEAD_OF_POLARS: Final = {(pl.Categorical, "Int64")}
"""Pairs the table refuses on every Polars. Before 2.0, the cast returned the dictionary codes."""
"""One value of each column type a cast could start from."""


class TestDecimalCasts:
    """Validate that `cast_to: Int64` truncates a decimal on every Polars."""

    @pytest.mark.parametrize(
        ("value", "whole"),
        [
            pytest.param("10.70", 10, id="above-half"),
            pytest.param("-10.70", -10, id="negative"),
            pytest.param("10.20", 10, id="below-half"),
            pytest.param("10.50", 10, id="half-below-even"),
            pytest.param("11.50", 11, id="half-below-odd"),
            pytest.param("-0.50", 0, id="half-below-zero"),
            pytest.param("12.00", 12, id="whole"),
        ],
    )
    @pytest.mark.parametrize("swapped", [False, True], ids=["decimal-source", "decimal-target"])
    def test_a_decimal_cast_to_an_integer_drops_its_fraction(
        self, value: str, whole: int, swapped: bool
    ) -> None:
        """Ensure a decimal reaches `Int64` toward zero, as a float does.

        Polars rounded a decimal half to even before 2.1 and truncates it
        since, so one configuration gave two verdicts on two installs.
        """
        decimals = pl.DataFrame(
            {"id": [1, 2], "n": pl.Series([Decimal(value), None], dtype=pl.Decimal(10, 2))}
        )
        integers = pl.DataFrame({"id": [1, 2], "n": [whole, None]})
        src, tgt = (integers, decimals) if swapped else (decimals, integers)
        config = DiffConfig(
            primary_keys=["id"], rules=[DiffRule(column_names=["n"], cast_to="Int64")]
        )

        assert DiffEngine(config, src.lazy(), tgt.lazy()).run().summary.is_perfect_match

    def test_the_fraction_is_dropped_before_the_cast_on_every_polars(self) -> None:
        """Ensure the cast is handed a whole decimal, so no Polars release rounds it.

        Polars 2.1 and later truncate a decimal themselves, so a verdict alone
        does not hold this step there: without it, the tests above pass on
        such a release and fail on an older one.
        """
        (before_cast,) = cast_expr(pl.col("n"), pl.Decimal(10, 2), pl.Int64()).meta.pop()
        decimals = pl.Series(
            "n", [Decimal("10.70"), Decimal("-10.70"), Decimal("11.50")], dtype=pl.Decimal(10, 2)
        )

        whole = pl.DataFrame([decimals]).select(before_cast)["n"]

        assert whole.to_list() == [Decimal("10.00"), Decimal("-10.00"), Decimal("11.00")]

    def test_a_decimal_past_the_integers_stops_the_run(self) -> None:
        """Ensure a decimal no `Int64` holds is counted as a value that does not convert."""
        src = pl.DataFrame(
            {"id": [1], "n": pl.Series([Decimal(10) ** 20], dtype=pl.Decimal(38, 2))}
        )
        tgt = pl.DataFrame({"id": [1], "n": [1]})
        config = DiffConfig(
            primary_keys=["id"], rules=[DiffRule(column_names=["n"], cast_to="Int64")]
        )

        with pytest.raises(DataIntegrityError, match="1 value does not convert"):
            DiffEngine(config, src.lazy(), tgt.lazy()).run()


class TestTextCasts:
    """Validate that `cast_to` parses text into a date or a timestamp on every Polars."""

    @pytest.mark.parametrize(
        ("target", "text", "value"),
        [
            pytest.param("Date", "2026-01-01", date(2026, 1, 1), id="date"),
            pytest.param(
                "Datetime", "2026-01-01T10:30:00", datetime(2026, 1, 1, 10, 30), id="datetime"
            ),
            pytest.param(
                "Datetime",
                "2026-01-01T10:30:00.250",
                datetime(2026, 1, 1, 10, 30, 0, 250000),
                id="fraction",
            ),
        ],
    )
    def test_text_cast_to_a_date_meets_the_date(
        self, target: CastTarget, text: str, value: date
    ) -> None:
        """Ensure a text column cast to a temporal type matches the stored temporal column.

        Polars 2.0 removed the cast from text to a date, so the engine parses
        the text instead, and a cast rule keeps working across the upgrade.
        """
        src = pl.DataFrame({"id": [1, 2], "day": [text, text]})
        tgt = pl.DataFrame({"id": [1, 2], "day": [value, value]})
        config = DiffConfig(
            primary_keys=["id"], rules=[DiffRule(column_names=["day"], cast_to=target)]
        )

        summary = DiffEngine(config, src.lazy(), tgt.lazy()).run().summary

        assert summary.changed_count == 0

    @pytest.mark.parametrize(
        ("target", "text"),
        [
            pytest.param("Date", "yesterday", id="no-date"),
            pytest.param("Date", "01/02/2026", id="ambiguous-date"),
            pytest.param("Datetime", "2026-01-01 10:30:00", id="space-not-t"),
        ],
    )
    def test_text_in_another_form_fails_and_names_the_column(
        self, target: CastTarget, text: str
    ) -> None:
        """Ensure text the cast does not read fails the run with the column named.

        Only the ISO form the cast took before Polars 2.0 is read. Inferring a
        format would read `01/02/2026` as a date, and as the wrong one for half
        the world. Any other form needs `datetime_format`.
        """
        src = pl.DataFrame({"id": [1], "day": [text]})
        tgt = pl.DataFrame({"id": [1], "day": [datetime(2026, 1, 1)]})
        config = DiffConfig(
            primary_keys=["id"], rules=[DiffRule(column_names=["day"], cast_to=target)]
        )

        with pytest.raises(DataIntegrityError, match=f"Column 'day' sets cast_to='{target}'"):
            DiffEngine(config, src.lazy(), tgt.lazy()).run()


_CANARY: Final = "CANARY-123-45-6789"
"""A cell value that must never appear in an error."""


def _uncastable(source: list[object], target: list[object]) -> DiffEngine:
    """Build an engine whose `amount` column is cast to Int64 on both sides."""
    config = DiffConfig(
        primary_keys=["id"],
        rules=[DiffRule(column_names=["amount", "label"], cast_to="Int64")],
    )
    return DiffEngine(
        config,
        pl.LazyFrame({"id": [1, 2, 3], "amount": source, "label": ["1", "2", "3"]}),
        pl.LazyFrame({"id": [1, 2, 3], "amount": target, "label": ["1", "2", "3"]}),
    )


class TestUnconvertedValues:
    """Validate that a value a `cast_to` cannot convert fails with a count, never the value.

    Polars quotes such values in its error, and the error reaches logs, CI
    output, and an agent, which a server without row values keeps them from.
    """

    def test_it_counts_the_values_on_the_side_that_holds_them(self) -> None:
        """Ensure the error names the column, the target, the side, and the count alone."""
        engine = _uncastable(["10", _CANARY, None], ["10", "20", "30"])

        with pytest.raises(DataIntegrityError) as caught:
            engine.run()

        assert str(caught.value) == (
            "Column 'amount' sets cast_to='Int64', but 1 value does not convert to it in "
            "the source dataset. Map such values to null with null_values, or convert the "
            "column where it is read."
        )
        assert caught.value.__cause__ is None
        assert caught.value.__suppress_context__ is True

    def test_it_finds_them_in_the_target_and_counts_each(self) -> None:
        """Ensure a target that fails is found after a source that converts, and counted."""
        engine = _uncastable(["10", "20", "30"], ["10", _CANARY, f"{_CANARY}-2"])

        with pytest.raises(
            DataIntegrityError, match="2 values do not convert to it in the target"
        ) as caught:
            engine.run()

        assert _CANARY not in str(caught.value)

    def test_it_counts_them_when_proposing_value_maps(self) -> None:
        """Ensure `propose_value_maps`, which collects on its own, fails the same way.

        It reads only the keys and the text columns a map can apply to, so the
        cast that fails here is the key's.
        """
        config = DiffConfig(
            primary_keys=["id"], rules=[DiffRule(column_names=["id"], cast_to="Int64")]
        )
        engine = DiffEngine(
            config,
            pl.LazyFrame({"id": ["1", _CANARY, "3"], "sex": ["M", "F", "M"]}),
            pl.LazyFrame({"id": [1, 2, 3], "sex": ["Male", "Female", "Male"]}),
        )

        with pytest.raises(
            DataIntegrityError, match="Column 'id' sets cast_to='Int64', but 1"
        ) as caught:
            engine.propose_value_maps()

        assert _CANARY not in str(caught.value)

    def test_it_counts_them_when_suggesting_rules(self) -> None:
        """Ensure `suggest_rules`, which runs the comparison, fails the same way."""
        engine = _uncastable(["10", _CANARY, "30"], ["10", "20", "30"])

        with pytest.raises(DataIntegrityError, match="1 value does not convert") as caught:
            engine.suggest_rules()

        assert _CANARY not in str(caught.value)

    def test_it_passes_on_a_failure_no_cast_explains(self, mocker: MockerFixture) -> None:
        """Ensure a Polars error from elsewhere is raised as it is, once every cast converts."""
        failure = pl.exceptions.InvalidOperationError("another failure")
        mocker.patch.object(DiffEngine, "_collect_changed_rows", side_effect=failure)

        with pytest.raises(pl.exceptions.InvalidOperationError, match="another failure"):
            _uncastable(["10", "20", "30"], ["10", "20", "30"]).run()


def _unparsed(
    source: list[str | None], target: list[str | None], fmt: str = "%d/%m/%Y", **rule: object
) -> DiffEngine:
    """Build an engine whose `seen` column is parsed with one format on both sides."""
    config = DiffConfig.model_validate(
        {
            "primary_keys": ["id"],
            "rules": [{"column_names": ["seen"], "datetime_format": fmt, **rule}],
        }
    )
    ids = list(range(len(source)))
    return DiffEngine(
        config,
        pl.LazyFrame({"id": ids, "seen": source}, schema={"id": pl.Int64, "seen": pl.String}),
        pl.LazyFrame({"id": ids, "seen": target}, schema={"id": pl.Int64, "seen": pl.String}),
    )


class TestUnparsedValues:
    """Validate that a value a `datetime_format` does not fit stops the run with a count.

    Such a value used to become NULL, and two NULLs match, so a format with a
    typo, or one that swaps the day and the month, passed the whole column.
    """

    def test_a_format_that_fits_no_value_does_not_pass_the_column(self) -> None:
        """Ensure a day-first format on ISO dates fails where it once reported a perfect match."""
        engine = _unparsed(["2026-01-05", "2026-03-01"], ["2026-02-07", "1999-12-31"])

        with pytest.raises(DataIntegrityError) as caught:
            engine.run()

        assert str(caught.value) == (
            "Column 'seen' sets datetime_format='%d/%m/%Y', but 2 values do not fit it in the "
            "source dataset. Correct the format, or map such values to null with null_values."
        )
        assert caught.value.__cause__ is None
        assert caught.value.__suppress_context__ is True

    def test_it_finds_them_in_the_target_and_quotes_none(self) -> None:
        """Ensure a target that fails is found after a source that parses, by count alone."""
        engine = _unparsed(["05/01/2026", "01/03/2026", None], ["05/01/2026", _CANARY, None])

        with pytest.raises(
            DataIntegrityError, match="1 value does not fit it in the target dataset"
        ) as caught:
            engine.run()

        assert _CANARY not in str(caught.value)

    def test_a_date_the_calendar_lacks_does_not_fit(self) -> None:
        """Ensure a day and a month swapped past the twelfth month is counted, not read."""
        engine = _unparsed(["13/01/2026", "01/13/2026"], ["13/01/2026", "13/01/2026"])

        with pytest.raises(DataIntegrityError, match="1 value does not fit it in the source"):
            engine.run()

    def test_null_values_is_the_declared_way_out(self) -> None:
        """Ensure a sentinel mapped to NULL parses as a missing value, and matches one."""
        engine = _unparsed(
            ["05/01/2026", "N/A", None], ["05/01/2026", None, "N/A"], null_values=["N/A"]
        )

        assert engine.run().summary.is_perfect_match

    def test_values_that_fit_compare_as_timestamps(self) -> None:
        """Ensure a column the format fits is compared value by value."""
        engine = _unparsed(["05/01/2026", "06/01/2026"], ["05/01/2026", "07/01/2026"])

        assert engine.run().summary.column_mismatches == {"seen": 1}

    def test_a_key_the_format_does_not_fit_stops_the_run(self) -> None:
        """Ensure a parsed key fails the same way, before its rows are paired."""
        config = DiffConfig(
            primary_keys=["day"], rules=[DiffRule(column_names=["day"], datetime_format="%Y-%m-%d")]
        )
        frame = pl.LazyFrame({"day": ["2026-01-05", _CANARY], "n": [1, 2]})

        with pytest.raises(DataIntegrityError, match="Column 'day' sets datetime_format") as caught:
            DiffEngine(config, frame, frame).run()

        assert _CANARY not in str(caught.value)

    def test_it_is_found_before_a_cast_that_reads_the_parsed_value(self) -> None:
        """Ensure the format is named, not the cast after it, when both are set."""
        engine = _unparsed(["05/01/2026", "nope"], ["05/01/2026", "05/01/2026"], cast_to="Date")

        with pytest.raises(DataIntegrityError, match="sets datetime_format='%d/%m/%Y'"):
            engine.run()

    def test_it_counts_them_when_suggesting_rules(self) -> None:
        """Ensure `suggest_rules`, which runs the comparison, fails the same way."""
        engine = _unparsed(["05/01/2026", "nope"], ["05/01/2026", "05/01/2026"])

        with pytest.raises(DataIntegrityError, match="1 value does not fit"):
            engine.suggest_rules()

    def test_validate_reads_no_row_and_so_finds_none(self) -> None:
        """Ensure a schema check, which holds no rows, still passes such a rule."""
        columns = pl.LazyFrame(schema={"id": pl.Int64, "seen": pl.String})
        config = DiffConfig(
            primary_keys=["id"], rules=[DiffRule(column_names=["seen"], datetime_format="%d/%m/%Y")]
        )

        DiffEngine.validate_rules(config, columns, columns)


class TestCastRefusal:
    """Validate that a cast the column's type cannot take stops the run before any row."""

    @pytest.mark.parametrize(
        ("values", "target"),
        [
            pytest.param(pl.Series([b"\x01"], dtype=pl.Binary), "Boolean", id="bit-to-boolean"),
            pytest.param(pl.Series([b"\x01"], dtype=pl.Binary), "Int64", id="bit-to-number"),
            pytest.param(pl.Series([date(2026, 1, 1)]), "Boolean", id="date-to-boolean"),
            pytest.param(pl.Series(["true"]), "Boolean", id="text-to-boolean"),
            pytest.param(pl.Series(["7"], dtype=pl.Categorical), "Int64", id="category-to-number"),
        ],
    )
    def test_it_names_the_column_instead_of_failing_mid_run(
        self, values: pl.Series, target: CastTarget
    ) -> None:
        """Ensure an impossible cast is a configuration error that names the column.

        A MySQL `BIT` column reads as `Binary`, and `cast_to: Boolean` on it used
        to fail inside the comparison with Polars' own error, which the CLI
        reported as a bug in Veridelta.
        """
        frame = pl.DataFrame({"id": [1], "bits": values})
        config = DiffConfig(
            primary_keys=["id"], rules=[DiffRule(column_names=["bits"], cast_to=target)]
        )

        with pytest.raises(
            ConfigError, match=re.escape(f"Column 'bits' sets cast_to='{target}', but holds")
        ):
            DiffEngine(config, frame.lazy(), frame.lazy()).run()

    def test_validate_finds_it_from_the_stored_columns_alone(self) -> None:
        """Ensure `validate --schemas` refuses the cast with no rows to read."""
        columns = pl.LazyFrame(schema={"id": pl.Int64, "bits": pl.Binary})
        config = DiffConfig(
            primary_keys=["id"], rules=[DiffRule(column_names=["bits"], cast_to="Boolean")]
        )

        with pytest.raises(ConfigError, match="which cannot be cast to Boolean"):
            DiffEngine.validate_rules(config, columns, columns)

    @pytest.mark.parametrize("sample", _CAST_SAMPLES, ids=lambda sample: str(sample.dtype))
    @pytest.mark.parametrize("target", get_args(CastTarget))
    def test_its_refusals_are_the_casts_polars_refuses(
        self, sample: pl.Series, target: CastTarget
    ) -> None:
        """Ensure the table of refused casts follows Polars, so an upgrade cannot drift it.

        The cast runs through `cast_expr`, as the engine's does. Polars skips
        the cast for an empty or all-null column, so only a value shows a
        refusal. It words one as "not supported" or "cannot cast". A value it
        cannot convert is not a refusal: the type can take the cast. A pair in
        `_REFUSED_AHEAD_OF_POLARS` is refused whether or not Polars still casts it.
        """
        refused = target in UNCASTABLE.get(type(sample.dtype), frozenset())

        try:
            sample.to_frame("x").select(cast_expr(pl.col("x"), sample.dtype, CAST_TARGETS[target]))
            outcome = "cast"
        except (pl.exceptions.InvalidOperationError, pl.exceptions.ComputeError) as exc:
            words = str(exc)
            refusal = "not supported" in words or words.startswith("cannot cast")
            outcome = "refused" if refusal else f"bad value: {words}"

        if (type(sample.dtype), target) in _REFUSED_AHEAD_OF_POLARS:
            assert refused
            assert outcome in {"cast", "refused"}, outcome
        else:
            assert (outcome == "refused") == refused, outcome


def _forgiven(rule: DiffRule, source: list[object], target: list[object]) -> dict[str, int | None]:
    """Run three rows of `v` under one rule, counting forgiven values, and return the counts."""
    config = DiffConfig(primary_keys=["id"], rules=[rule], count_forgiven_values=True)
    result = DiffEngine(
        config,
        pl.DataFrame({"id": [1, 2, 3], "v": source}).lazy(),
        pl.DataFrame({"id": [1, 2, 3], "v": target}).lazy(),
    ).run()
    return {rules.column: rules.forgiven_count for rules in result.rules_applied}


class TestForgivenCounts:
    """Validate `count_forgiven_values`: how many values each column's rules made match."""

    @pytest.mark.parametrize(
        ("rule", "source", "target"),
        [
            pytest.param(
                DiffRule(column_names=["v"], absolute_tolerance=0.01),
                [10.0, 20.0, 30.0],
                [10.004, 20.0, 31.0],
                id="absolute-tolerance",
            ),
            pytest.param(
                DiffRule(column_names=["v"], relative_tolerance=0.01),
                [100.0, 20.0, 30.0],
                [100.5, 20.0, 40.0],
                id="relative-tolerance",
            ),
            pytest.param(
                DiffRule(column_names=["v"], case_insensitive=True),
                ["Ann", "Bo", "Cy"],
                ["ann", "Bo", "Di"],
                id="case",
            ),
            pytest.param(
                DiffRule(column_names=["v"], whitespace_mode="both"),
                [" a ", "b", "c"],
                ["a", "b", "d"],
                id="whitespace",
            ),
            pytest.param(
                DiffRule(column_names=["v"], regex_replace={"-": ""}),
                ["12-34", "56", "78"],
                ["1234", "56", "79"],
                id="regex",
            ),
            pytest.param(
                DiffRule(column_names=["v"], value_map={"o": "open"}),
                ["o", "open", "c"],
                ["open", "open", "x"],
                id="value-map",
            ),
            pytest.param(
                DiffRule(column_names=["v"], pad_zeros=3),
                ["7", "123", "8"],
                ["007", "123", "009"],
                id="pad-zeros",
            ),
            pytest.param(
                DiffRule(column_names=["v"], null_values=["N/A"]),
                [None, "a", "b"],
                ["N/A", "a", "c"],
                id="null-sentinel",
            ),
            pytest.param(
                DiffRule(column_names=["v"], max_levenshtein_distance=1),
                ["colour", "red", "blue"],
                ["color", "red", "green"],
                id="edit-distance",
            ),
        ],
    )
    def test_it_counts_the_values_each_rule_kind_forgives(
        self, rule: DiffRule, source: list[object], target: list[object]
    ) -> None:
        """Ensure each rule kind counts the one value it made match, not the equal or the differing one."""
        assert _forgiven(rule, source, target) == {"v": 1}

    def test_it_counts_a_date_parsed_from_text(self) -> None:
        """Ensure originals of two types compare as text, so a date read from legacy text counts."""
        config = DiffConfig(
            primary_keys=["id"],
            rules=[DiffRule(column_names=["v"], datetime_format="%d/%m/%Y %H:%M")],
            count_forgiven_values=True,
        )
        result = DiffEngine(
            config,
            pl.DataFrame({"id": [1, 2], "v": ["02/01/2024 10:00", "03/01/2024 11:00"]}).lazy(),
            pl.DataFrame(
                {"id": [1, 2], "v": [datetime(2024, 1, 2, 10), datetime(2024, 1, 3, 12)]}
            ).lazy(),
        ).run()

        assert [rules.forgiven_count for rules in result.rules_applied] == [1]

    def test_it_counts_nothing_without_a_rule(self) -> None:
        """Ensure the setting with no rule keeps no copies and counts nothing."""
        result = DiffEngine(
            DiffConfig(primary_keys=["id"], count_forgiven_values=True),
            pl.DataFrame({"id": [1], "v": ["a"]}).lazy(),
            pl.DataFrame({"id": [1], "v": ["b"]}).lazy(),
        ).run()

        assert [rules.forgiven_count for rules in result.rules_applied] == [None]
        assert result.changed.columns == ["id", "v_source", "v_target", "v_is_match"]

    def test_it_keeps_no_copy_for_a_rule_that_only_changes_the_comparison(self) -> None:
        """Ensure a tolerance, which never rewrites a value, is counted from the values compared.

        A copy of the originals cost a run about 45% on numbers; a tolerance
        needs none, since the values it compares are the originals.
        """
        config = DiffConfig(
            primary_keys=["id"],
            rules=[DiffRule(column_names=["v"], absolute_tolerance=0.01)],
            count_forgiven_values=True,
        )
        engine = DiffEngine(
            config,
            pl.DataFrame({"id": [1, 2], "v": [10.0, 20.0]}).lazy(),
            pl.DataFrame({"id": [1, 2], "v": [10.004, 21.0]}).lazy(),
        )

        engine._plan()

        assert engine.source.collect_schema().names() == ["id", "v"]

    def test_it_keeps_a_hash_where_a_rule_rewrites_values(self) -> None:
        """Ensure a rule that rewrites values carries an 8-byte hash of each original, not the text."""
        config = DiffConfig(
            primary_keys=["id"],
            rules=[DiffRule(column_names=["v"], case_insensitive=True)],
            count_forgiven_values=True,
        )
        engine = DiffEngine(
            config,
            pl.DataFrame({"id": [1], "v": ["A long text value"]}).lazy(),
            pl.DataFrame({"id": [1], "v": ["a long text value"]}).lazy(),
        )

        engine._plan()

        copies = {
            name: dtype
            for name, dtype in engine.source.collect_schema().items()
            if name not in {"id", "v"}
        }
        assert list(copies.values()) == [pl.UInt64()]

    def test_it_compares_integers_with_floats_as_numbers(self) -> None:
        """Ensure `20` against `20.0` is equal, not forgiven, where text would call them different."""
        config = DiffConfig(
            primary_keys=["id"],
            rules=[DiffRule(column_names=["v"], absolute_tolerance=0.01)],
            count_forgiven_values=True,
        )
        result = DiffEngine(
            config,
            pl.DataFrame({"id": [1, 2], "v": [10, 20]}).lazy(),
            pl.DataFrame({"id": [1, 2], "v": [10.004, 20.0]}).lazy(),
        ).run()

        assert [rules.forgiven_count for rules in result.rules_applied] == [1]

    def test_it_compares_a_date_with_a_datetime_as_times(self) -> None:
        """Ensure a date and the same instant as a datetime count as equal, which no rule forgave."""
        config = DiffConfig(
            primary_keys=["id"],
            rules=[DiffRule(column_names=["v"], treat_null_as_equal=False)],
            count_forgiven_values=True,
        )
        result = DiffEngine(
            config,
            pl.DataFrame({"id": [1], "v": [date(2024, 1, 1)]}).lazy(),
            pl.DataFrame({"id": [1], "v": [datetime(2024, 1, 1)]}).lazy(),
        ).run()

        assert [rules.forgiven_count for rules in result.rules_applied] == [0]

    def test_it_compares_other_types_as_text(self) -> None:
        """Ensure text against a categorical column, which an edit distance forgave, counts once."""
        config = DiffConfig(
            primary_keys=["id"],
            rules=[DiffRule(column_names=["v"], max_levenshtein_distance=1)],
            count_forgiven_values=True,
        )
        result = DiffEngine(
            config,
            pl.DataFrame({"id": [1], "v": ["a"]}).lazy(),
            pl.DataFrame({"id": [1], "v": pl.Series(["b"]).cast(pl.Categorical)}).lazy(),
        ).run()

        assert [rules.forgiven_count for rules in result.rules_applied] == [1]

    def test_it_counts_nothing_when_off(self) -> None:
        """Ensure a run without the setting leaves every count unknown, as pushdown does."""
        result = DiffEngine(
            DiffConfig(
                primary_keys=["id"], rules=[DiffRule(column_names=["v"], absolute_tolerance=1.0)]
            ),
            pl.DataFrame({"id": [1], "v": [1.0]}).lazy(),
            pl.DataFrame({"id": [1], "v": [1.5]}).lazy(),
        ).run()

        assert [rules.forgiven_count for rules in result.rules_applied] == [None]

    def test_it_counts_only_columns_with_a_rule(self) -> None:
        """Ensure a column compared exactly keeps no copy and no count."""
        config = DiffConfig(
            primary_keys=["id"],
            rules=[DiffRule(column_names=["v"], absolute_tolerance=1.0)],
            count_forgiven_values=True,
        )
        result = DiffEngine(
            config,
            pl.DataFrame({"id": [1], "v": [1.0], "w": ["a"]}).lazy(),
            pl.DataFrame({"id": [1], "v": [1.5], "w": ["b"]}).lazy(),
        ).run()

        assert {rules.column: rules.forgiven_count for rules in result.rules_applied} == {
            "v": 1,
            "w": None,
        }

    def test_its_rows_are_the_rows_of_a_run_without_it(self) -> None:
        """Ensure the copies the count needs never reach the added, removed, or changed rows."""
        rule = DiffRule(column_names=["v"], case_insensitive=True)
        source = pl.DataFrame({"id": [1, 2, 3], "v": ["A", "B", "C"]})
        target = pl.DataFrame({"id": [2, 3, 4], "v": ["b", "X", "D"]})

        counted = DiffEngine(
            DiffConfig(primary_keys=["id"], rules=[rule], count_forgiven_values=True),
            source.lazy(),
            target.lazy(),
        ).run()
        plain = DiffEngine(
            DiffConfig(primary_keys=["id"], rules=[rule]), source.lazy(), target.lazy()
        ).run()

        assert counted.added.equals(plain.added)
        assert counted.removed.equals(plain.removed)
        assert counted.changed.equals(plain.changed)
        assert counted.summary == plain.summary

    def test_it_pairs_rows_on_keys_a_rule_normalizes(self) -> None:
        """Ensure a key that only matches after its rule still pairs the rows whose values it counts."""
        config = DiffConfig(
            primary_keys=["code"],
            rules=[
                DiffRule(column_names=["code"], case_insensitive=True),
                DiffRule(column_names=["v"], absolute_tolerance=0.5),
            ],
            count_forgiven_values=True,
        )
        result = DiffEngine(
            config,
            pl.DataFrame({"code": ["A", "B"], "v": [1.0, 2.0]}).lazy(),
            pl.DataFrame({"code": ["a", "b"], "v": [1.2, 2.0]}).lazy(),
        ).run()

        assert {rules.column: rules.forgiven_count for rules in result.rules_applied} == {"v": 1}
