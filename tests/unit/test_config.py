# Copyright 2026 The Veridelta Contributors
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for YAML configuration parsing and validation."""

import inspect
import re
import time
import traceback
import tracemalloc
from pathlib import Path

import pytest
import yaml

from veridelta.config import (
    Reference,
    files_config,
    load_config,
    load_config_with_hook,
    referenced_variables,
)
from veridelta.exceptions import ConfigError, ConfigLocation
from veridelta.models import (
    DatabaseConfig,
    DatabricksConfig,
    DeltaLakeConfig,
    DiffConfig,
    SnowflakeConfig,
    SourceConfig,
    SourceRef,
)

pytestmark = [pytest.mark.unit, pytest.mark.fast]


class TestYAMLConfigurationParsing:
    """Validate YAML file reading, structural integrity, and Pydantic schema mapping."""

    def test_it_raises_config_error_when_file_does_not_exist(self, tmp_path: Path) -> None:
        """Ensure the parser safely catches missing or invalid file paths."""
        fake_path = tmp_path / "does_not_exist.yaml"

        with pytest.raises(ConfigError, match="Configuration file not found"):
            load_config(fake_path)

    def test_it_raises_config_error_when_path_is_a_directory_instead_of_a_file(
        self, tmp_path: Path
    ) -> None:
        """Ensure the parser rejects directories passed by mistake via the CLI."""
        with pytest.raises(ConfigError, match="not found or is not a file"):
            load_config(tmp_path)

    def test_it_raises_config_error_for_malformed_yaml_syntax(self, tmp_path: Path) -> None:
        """Ensure invalid YAML formatting triggers a graceful ConfigError."""
        with pytest.raises(ConfigError, match="Failed to parse YAML file"):
            _load_yaml(tmp_path, "source: [this is unclosed and invalid yaml: \n - target:")

    @pytest.mark.parametrize(
        "text",
        [pytest.param("", id="empty-file"), pytest.param("- item1\n- item2", id="list-root")],
    )
    def test_it_rejects_a_root_that_is_not_a_dictionary(self, tmp_path: Path, text: str) -> None:
        """Ensure an empty file or a list root fails, since the root must be a mapping."""
        with pytest.raises(ConfigError, match="Root element must be a dictionary"):
            _load_yaml(tmp_path, text)

    def test_it_raises_config_error_when_missing_source_or_target_blocks(
        self, tmp_path: Path
    ) -> None:
        """Ensure the mandatory 'source' and 'target' definitions are strictly enforced."""
        # Providing source, but omitting target
        with pytest.raises(ConfigError, match="must contain both 'source' and 'target' blocks"):
            _load_yaml(tmp_path, "source:\n  path: data.csv\nprimary_keys:\n  - id\n")

    def test_it_raises_config_error_with_formatted_message_on_validation_failure(
        self, tmp_path: Path
    ) -> None:
        """Ensure Pydantic ValidationErrors are cleanly intercepted and formatted for the user."""
        # Missing the required 'primary_keys' root attribute, and adding an illegal extra field
        with pytest.raises(ConfigError) as exc_info:
            _load_yaml(
                tmp_path,
                "source:\n  path: src.csv\ntarget:\n  path: tgt.csv\nunsupported_field: true\n",
            )

        error_msg = str(exc_info.value)
        assert "Configuration Validation Failed" in error_msg
        assert "primary_keys" in error_msg
        assert "unsupported_field" in error_msg

    @pytest.mark.parametrize(
        ("before", "after", "line"),
        [
            pytest.param("source:\n  path:\n", "target:\n  path: b.csv\n", 5, id="source-path"),
            pytest.param(
                "source:\n  path: a.csv\n  options:\n    storage_options:\n      a:\n",
                "target:\n  path: b.csv\n",
                8,
                id="source-options",
            ),
            pytest.param(
                "source:\n  path: a.csv\ntarget:\n  path: b.csv\njunk:\n", "", 8, id="root-key"
            ),
        ],
    )
    def test_it_refuses_aliases_that_repeat_more_than_the_limit(
        self, tmp_path: Path, before: str, after: str, line: int
    ) -> None:
        """Ensure nested aliases are refused before any code walks or prints what they repeat.

        Three levels of ten aliases over 1,000 characters repeat over 1,000,000
        characters. Ten levels would stand for more memory than a runner has, in a
        file of under 2 KB, wherever the aliases sit. The location is the value the
        alias past the limit repeats.
        """
        text = before + _alias_chain(3, indent=" " * 8) + after + "primary_keys: [id]\n"

        with pytest.raises(ConfigError, match="repeat more than 1,000,000 characters") as exc_info:
            _load_yaml(tmp_path, text)

        assert exc_info.value.locations == (ConfigLocation(line=line, column=13),)

    @pytest.mark.parametrize(
        ("text", "line", "column"),
        [
            pytest.param(
                "source: &self\n  path: a.csv\n  nested: *self\n", 3, 11, id="source-block"
            ),
            pytest.param(
                "source:\n  path: a.csv\n  options: &loop\n    nested: *loop\n",
                4,
                13,
                id="mapping",
            ),
            pytest.param(
                "source:\n  path: a.csv\n  options:\n    nested: &loop [*loop]\n",
                4,
                20,
                id="list",
            ),
            pytest.param(
                "source:\n  path: a.csv\n  options:\n    nested: &loop {<<: *loop, a: x}\n",
                4,
                24,
                id="merge-key",
            ),
            pytest.param(
                "source:\n  path: a.csv\njunk: &outer\n  - &inner [x, [*outer]]\n",
                4,
                17,
                id="through-another-anchor",
            ),
            pytest.param(
                "source:\n  path: a.csv\nprimary_keys: &keys [id, *keys]\n",
                3,
                26,
                id="root-setting",
            ),
        ],
    )
    def test_it_refuses_an_alias_inside_the_value_it_names(
        self, tmp_path: Path, text: str, line: int, column: int
    ) -> None:
        """Ensure a looping alias is refused where it is written, wherever it sits.

        No setting can hold a loop, and code that walks or prints one never ends.
        """
        if "target" not in text:
            text += "target:\n  path: b.csv\n"
        if "primary_keys" not in text:
            text += "primary_keys: [id]\n"

        with pytest.raises(
            ConfigError, match="refers to a mapping or list that contains it"
        ) as info:
            _load_yaml(tmp_path, text)

        assert info.value.locations == (ConfigLocation(line=line, column=column),)
        assert f"line {line}, column {column}" in str(info.value)

    @pytest.mark.parametrize(
        ("text", "key", "first", "second", "column"),
        [
            pytest.param(
                "source: {path: a.csv}\ntarget: {path: b.csv}\nprimary_keys: [id]\n"
                "rules:\n  - column_names: [amount]\n    absolute_tolerance: 0.01\n"
                "rules:\n  - column_names: [status]\n    case_insensitive: true\n",
                "rules",
                4,
                7,
                1,
                id="root",
            ),
            pytest.param(
                "source: {path: a.csv}\ntarget: {path: b.csv}\nprimary_keys: [id]\n"
                "rules:\n  - column_names: [amount]\n    absolute_tolerance: 0.01\n"
                "    absolute_tolerance: 100\n",
                "absolute_tolerance",
                6,
                7,
                5,
                id="inside-a-rule",
            ),
            pytest.param(
                "source: {path: a.csv, path: c.csv}\ntarget: {path: b.csv}\nprimary_keys: [id]\n",
                "path",
                1,
                1,
                23,
                id="on-one-line",
            ),
            pytest.param(
                "source: {path: a.csv}\ntarget: {path: b.csv}\nprimary_keys: [id]\n"
                "rules:\n  - column_names: [code]\n    value_map:\n      1: one\n      0x1: uno\n",
                "0x1",
                7,
                8,
                7,
                id="two-spellings-of-one-key",
            ),
            pytest.param(
                "primary_keys: [id]\nsource: {path: a.csv}\n"
                "target:\n  <<: {path: b.csv}\n  <<: {path: a.csv}\n",
                "<<",
                4,
                5,
                3,
                id="two-merges",
            ),
        ],
    )
    def test_it_refuses_a_key_written_twice(
        self, tmp_path: Path, text: str, key: str, first: int, second: int, column: int
    ) -> None:
        """Ensure a second `rules:` block, or a setting given twice, stops the load.

        PyYAML keeps the last of two keys and says nothing, so a tolerance or
        a whole list of rules would be dropped, and the run would still pass.
        """
        with pytest.raises(ConfigError) as info:
            _load_yaml(tmp_path, text)

        remedy = (
            "Write one merge key that lists both, as <<: [*first, *second]."
            if key == "<<"
            else "Merge the two into one, so that neither loses what it holds, or rename one "
            "of them."
        )
        assert str(info.value) == (
            f"The key '{key}' is written twice in one mapping, at line {first} and at line "
            f"{second}. YAML would keep the second and drop the first with no warning. {remedy}"
        )
        assert info.value.locations == (
            ConfigLocation(line=first),
            ConfigLocation(line=second, column=column),
        )

    def test_a_key_beside_a_merge_overrides_the_merged_one(self, tmp_path: Path) -> None:
        """Ensure `<<` still works: a key written beside it replaces the one it brings in."""
        _, source, target = _load_yaml(
            tmp_path,
            "source: &side {path: a.parquet, format: parquet}\n"
            "target:\n  <<: *side\n  path: b.data\n"
            "primary_keys: [id]\n",
        )

        assert isinstance(source, SourceConfig)
        assert isinstance(target, SourceConfig)
        assert (source.path, source.format) == ("a.parquet", "parquet")
        assert (target.path, target.format) == ("b.data", "parquet")

    def test_a_key_that_is_a_list_is_left_to_yaml(self, tmp_path: Path) -> None:
        """Ensure a key that is no single value gets YAML's own refusal, and no repeat check."""
        with pytest.raises(ConfigError, match="found unhashable key"):
            _load_yaml(
                tmp_path,
                "source: {path: a.csv}\ntarget: {path: b.csv}\nprimary_keys: [id]\n? [a, b]\n: 1\n",
            )

    def test_the_same_key_in_two_mappings_is_no_repeat(self, tmp_path: Path) -> None:
        """Ensure a key is compared only with the others of its own mapping."""
        _, source, target = _load_yaml(
            tmp_path,
            "source: {path: a.csv}\ntarget: {path: b.csv}\nprimary_keys: [id]\n",
        )

        assert isinstance(source, SourceConfig)
        assert isinstance(target, SourceConfig)
        assert (source.path, target.path) == ("a.csv", "b.csv")

    @pytest.mark.parametrize("levels", [6, 7, 8])
    @pytest.mark.parametrize("key", ["junk", "primary_keys", "rules"])
    def test_a_loop_cannot_hide_what_aliases_repeat(
        self, tmp_path: Path, key: str, levels: int
    ) -> None:
        """Ensure loops that each repeat a tenfold larger list fail fast, and so does their error.

        Each level's list holds ten aliases to a list that loops back to it. Counting
        a loop as empty let such a file of 600 bytes pass the alias limit, and then
        printing the setting's failure, as an uncaught traceback does, built gigabytes.
        """
        lines = ["  - &A0 [x, &B0 [*A0]]\n"]
        lines += [
            f"  - &A{k} [{', '.join([f'*B{k - 1}'] * 10)}, &B{k} [*A{k}]]\n"
            for k in range(1, levels + 1)
        ]
        text = "source:\n  path: a.csv\ntarget:\n  path: b.csv\n"
        text += "" if key == "primary_keys" else "primary_keys: [id]\n"
        text += f"{key}:\n" + "".join(lines)

        tracemalloc.start()
        started = time.perf_counter()
        try:
            with pytest.raises(ConfigError, match="contains it") as info:
                _load_yaml(tmp_path, text)
            printed = str(info.value.__cause__) + "".join(traceback.format_exception(info.value))
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()

        assert time.perf_counter() - started < 5
        assert peak < 20_000_000
        assert len(printed) < 20_000
        line = 6 if key == "primary_keys" else 7
        assert info.value.locations == (ConfigLocation(line=line, column=18),)

    def test_a_failing_setting_does_not_chain_the_validation_error(self, tmp_path: Path) -> None:
        """Ensure the error carries its message alone, without Pydantic's quote of the input.

        Pydantic's text renders each failing value in full before it shortens it, and
        aliases can make a value of a few hundred bytes about a million characters
        long, so a printed traceback would render it all again.
        """
        text = (
            "source:\n  path: a.csv\ntarget:\n  path: b.csv\nprimary_keys: [id]\nrules:\n"
            + "  - junk:\n"
            + _alias_chain(2, indent=" " * 6)
        )

        with pytest.raises(ConfigError, match=r"\[rules -> 0 -> junk\]") as info:
            _load_yaml(tmp_path, text)

        assert info.value.__cause__ is None
        assert info.value.__suppress_context__
        assert "input_value" not in "".join(traceback.format_exception(info.value))

    def test_it_loads_aliases_that_repeat_less_than_the_limit(self, tmp_path: Path) -> None:
        """Ensure a file whose aliases repeat about 100,000 characters still loads."""
        _, source, _ = _load_yaml(
            tmp_path,
            "source:\n  path: a.csv\n  options:\n    storage_options:\n"
            + _alias_chain(2, indent=" " * 6)
            + "target:\n  path: b.csv\nprimary_keys: [id]\n",
        )

        assert isinstance(source, SourceConfig)
        assert source.options["storage_options"]["l2"][9][9] == "x" * 1000

    @pytest.mark.parametrize(
        ("blocks", "location"),
        [
            pytest.param(
                "source:\n  path: a.csv\ntarget:\n  path: b.csv\n  format: xlsx\n",
                "[target -> format]: Input should be",
                id="target-format",
            ),
            pytest.param(
                "source:\n  path: a.csv\n  format: xlsx\ntarget:\n  path: b.csv\n",
                "[source -> format]: Input should be",
                id="source-format",
            ),
            pytest.param(
                "source:\n  path: a.csv\ntarget:\n  type: xlsx\n  path: b.csv\n",
                "[target]: Input tag 'xlsx'",
                id="target-type",
            ),
            pytest.param(
                "source:\n  type: database\n  uri: sqlite://a.db\ntarget:\n  path: b.csv\n",
                "[source]: Value error, A database source",
                id="source-model",
            ),
        ],
    )
    def test_it_names_the_block_a_validation_failure_is_in(
        self, tmp_path: Path, blocks: str, location: str
    ) -> None:
        """Ensure a failure in `source` or `target` names the block, not Pydantic's `type` tag.

        Pydantic opens a location inside the chosen model with the tag, `file`, which
        names neither side; a block no model matches has no location at all.
        """
        with pytest.raises(ConfigError, match="Configuration Validation Failed") as exc_info:
            _load_yaml(tmp_path, blocks + "primary_keys:\n  - id\n")

        assert location in str(exc_info.value)
        assert "[file" not in str(exc_info.value)

    @pytest.mark.parametrize(
        "blocks",
        [
            pytest.param(
                "source:\n  type: snowflake\n  table: SRC\n  user: u\n  warehouse: w\n"
                "  database: d\n  schema_name: s\n  password: hunter2-do-not-print\n"
                "target:\n  path: b.csv\n",
                id="missing-field",
            ),
            pytest.param(
                "source:\n  path: a.csv\n"
                "target:\n  type: snowfake\n  password: hunter2-do-not-print\n",
                id="unknown-type",
            ),
        ],
    )
    def test_it_keeps_connection_secrets_out_of_validation_errors(
        self, tmp_path: Path, blocks: str
    ) -> None:
        """Ensure neither the message nor the chained Pydantic error repeats a credential.

        The message lists only each error's summary, but the chained error
        quoted the whole block, so a traceback or `logging.exception` printed
        the password.
        """
        with pytest.raises(ConfigError) as exc_info:
            _load_yaml(tmp_path, blocks + "primary_keys:\n  - id\n")

        assert "hunter2-do-not-print" not in str(exc_info.value)
        assert "hunter2-do-not-print" not in str(exc_info.value.__cause__)

    def test_it_accepts_both_string_and_path_objects_seamlessly(self, tmp_path: Path) -> None:
        """Ensure the parser natively handles raw strings since CLI arguments arrive as strings."""
        valid_yaml = tmp_path / "valid_string.yaml"
        valid_yaml.write_text(
            "source:\n  path: a.csv\ntarget:\n  path: b.csv\nprimary_keys:\n  - id\n"
        )

        diff_cfg, src_cfg, tgt_cfg = load_config(str(valid_yaml))

        assert isinstance(src_cfg, SourceConfig)
        assert isinstance(tgt_cfg, SourceConfig)
        assert diff_cfg.primary_keys == ["id"]
        assert src_cfg.path == "a.csv"
        assert src_cfg.type == "file"
        assert tgt_cfg.path == "b.csv"

    def test_it_successfully_loads_and_validates_a_complete_configuration_file(
        self, tmp_path: Path
    ) -> None:
        """Ensure a fully valid YAML file maps correctly to all three Pydantic models."""
        diff_cfg, src_cfg, tgt_cfg = _load_yaml(
            tmp_path,
            "source:\n"
            "  path: source_data.parquet\n"
            "  format: parquet\n"
            "target:\n"
            "  path: target_data.csv\n"
            "  format: csv\n"
            "primary_keys:\n"
            "  - invoice_id\n"
            "  - line_item_id\n"
            "schema_mode: allow_additions\n"
            "strict_types: true\n",
        )

        assert isinstance(src_cfg, SourceConfig)
        assert isinstance(tgt_cfg, SourceConfig)
        assert src_cfg.path == "source_data.parquet"
        assert src_cfg.format == "parquet"
        assert tgt_cfg.path == "target_data.csv"
        assert tgt_cfg.format == "csv"

        assert diff_cfg.primary_keys == ["invoice_id", "line_item_id"]
        assert diff_cfg.schema_mode == "allow_additions"
        assert diff_cfg.strict_types is True


def _load_yaml(
    tmp_path: Path, text: str, **kwargs: list[str]
) -> tuple[DiffConfig, SourceRef, SourceRef]:
    """Write a configuration file and load it, passing keywords such as `unset_env` along."""
    path = tmp_path / "config.yaml"
    path.write_text(text)
    return load_config(path, **kwargs)


def _alias_chain(levels: int, *, indent: str) -> str:
    """Write a mapping whose `l0` holds 1,000 characters and each later level ten aliases."""
    lines = [f"{indent}l0: &l0 {'x' * 1000}\n"]
    lines += [
        f"{indent}l{n}: &l{n} [{', '.join([f'*l{n - 1}'] * 10)}]\n" for n in range(1, levels + 1)
    ]
    return "".join(lines)


_SNOWFLAKE_BLOCK = (
    "  type: snowflake\n  table: SRC\n  account: xy12345\n  user: analyst\n"
    "  warehouse: COMPUTE_WH\n  database: ANALYTICS\n  schema_name: PUBLIC\n"
)
"""Required Snowflake fields, indented as a `source` or `target` block."""


class TestErrorLocations:
    """Validate that a loader failure says where in the file it is, for an editor."""

    def test_a_validation_failure_places_each_problem_by_its_path(self, tmp_path: Path) -> None:
        """Ensure each Pydantic error becomes one location with its path and its own message."""
        with pytest.raises(ConfigError) as exc_info:
            _load_yaml(
                tmp_path,
                "source:\n  path: a.csv\ntarget:\n  path: b.csv\nprimary_keys: [id]\n"
                "unsupported_field: true\n"
                "rules:\n  - column_names: [amount]\n    case_insensitve: true\n",
            )

        locations = exc_info.value.locations
        assert {location.path for location in locations} == {
            ("unsupported_field",),
            ("rules", 0, "case_insensitve"),
        }
        assert {location.message for location in locations} == {"Extra inputs are not permitted"}
        assert all(location.line is None and location.column is None for location in locations)
        assert str(exc_info.value).count("Extra inputs are not permitted") == 2

    def test_a_block_failure_starts_its_path_with_the_block(self, tmp_path: Path) -> None:
        """Ensure a failure inside `source` or `target` is placed under that key, not the tag."""
        with pytest.raises(ConfigError) as exc_info:
            _load_yaml(
                tmp_path,
                "source:\n  path: a.csv\n  format: xlsx\ntarget:\n  path: b.csv\n"
                "primary_keys: [id]\n",
            )

        [location] = exc_info.value.locations
        assert location.path == ("source", "format")
        assert location.message is not None
        assert location.message.startswith("Input should be")

    def test_an_unknown_format_names_the_format_the_suffix_names(self, tmp_path: Path) -> None:
        """Ensure a misspelled format's finding says which format the file's suffix names."""
        with pytest.raises(ConfigError) as exc_info:
            _load_yaml(
                tmp_path,
                "source:\n  path: legacy.csv\ntarget:\n  path: modern.csv\n  format: parquett\n"
                "primary_keys: [id]\n",
            )

        [location] = exc_info.value.locations
        assert location.path == ("target", "format")
        assert location.message is not None
        assert location.message.endswith(
            "The path's suffix names csv. Set format to csv, or leave format out."
        )

    def test_a_block_that_is_not_a_mapping_is_placed_at_the_block(self, tmp_path: Path) -> None:
        """Ensure a list where a block should be points at the block's key."""
        with pytest.raises(ConfigError, match="must be a mapping") as exc_info:
            _load_yaml(tmp_path, "source: [a.csv]\ntarget:\n  path: b.csv\nprimary_keys: [id]\n")

        assert exc_info.value.locations == (ConfigLocation(path=("source",)),)

    def test_a_parse_error_is_placed_at_the_mark_counted_from_one(self, tmp_path: Path) -> None:
        """Ensure a file that does not parse is placed where the parser stopped, from line 1."""
        text = "source:\n  path: [a.csv,\n"
        with pytest.raises(yaml.MarkedYAMLError) as parsed:
            yaml.safe_load(text)
        mark = parsed.value.problem_mark
        assert mark is not None

        with pytest.raises(ConfigError, match="Failed to parse YAML file") as exc_info:
            _load_yaml(tmp_path, text)

        assert exc_info.value.locations == (
            ConfigLocation(line=mark.line + 1, column=mark.column + 1),
        )
        assert exc_info.value.locations[0].line == 3

    def test_a_parse_error_without_a_mark_is_placed_nowhere(self, tmp_path: Path) -> None:
        """Ensure a reader error, which carries no mark, still loads as a plain failure."""
        path = tmp_path / "control.yaml"
        path.write_bytes(b"source:\n  path: a\x00.csv\n")

        with pytest.raises(ConfigError, match="Failed to parse YAML file") as exc_info:
            load_config(path)

        assert exc_info.value.locations == ()

    def test_a_missing_block_is_placed_nowhere(self, tmp_path: Path) -> None:
        """Ensure a failure no text of the file causes has no location."""
        with pytest.raises(ConfigError, match="must contain both") as exc_info:
            _load_yaml(tmp_path, "source:\n  path: a.csv\nprimary_keys: [id]\n")

        assert exc_info.value.locations == ()

    def test_an_environment_failure_is_placed_at_the_field(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Ensure an unset variable and a malformed reference name the field."""
        monkeypatch.delenv("VD_LOCATION_UNSET", raising=False)
        cases = {
            "source:\n  path: ${VD_LOCATION_UNSET}\ntarget:\n  path: b.csv\nprimary_keys: [id]\n": (
                "source",
                "path",
            ),
            "source:\n  path: a.csv\ntarget:\n  path: b.csv\n  storage_options:\n    key: ${\n"
            "primary_keys: [id]\n": ("target", "storage_options", "key"),
        }

        for text, path in cases.items():
            with pytest.raises(ConfigError) as exc_info:
                _load_yaml(tmp_path, text)

            assert exc_info.value.locations == (ConfigLocation(path=path),), text
            assert " -> ".join(str(step) for step in path) in str(exc_info.value)

    def test_a_key_that_is_not_text_still_names_a_path(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Ensure a numeric or null YAML key under a block becomes a step of the path."""
        monkeypatch.delenv("VD_LOCATION_UNSET", raising=False)
        with pytest.raises(ConfigError) as exc_info:
            _load_yaml(
                tmp_path,
                "source:\n  path: a.csv\n  storage_options:\n    7: x\n    null: ${VD_LOCATION_UNSET}\n"
                "target:\n  path: b.csv\nprimary_keys: [id]\n",
            )

        assert exc_info.value.locations == (
            ConfigLocation(path=("source", "storage_options", "None")),
        )


class TestEnvironmentExpansion:
    """Validate `${NAME}` references in the `source` and `target` blocks."""

    def test_it_expands_credentials_from_the_environment(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Ensure a password and a token can stay out of the file."""
        monkeypatch.setenv("VD_SF_PASSWORD", "s3cr3t")
        monkeypatch.setenv("VD_DBX_TOKEN", "dapi-123")

        _, source, target = _load_yaml(
            tmp_path,
            "source:\n" + _SNOWFLAKE_BLOCK + "  password: ${VD_SF_PASSWORD}\n"
            "target:\n  type: databricks\n  table: tgt\n  server_hostname: adb.net\n"
            "  http_path: /sql\n  access_token: ${VD_DBX_TOKEN}\nprimary_keys: [id]\n",
        )

        assert isinstance(source, SnowflakeConfig)
        assert isinstance(target, DatabricksConfig)
        assert source.password == "s3cr3t"
        assert target.access_token == "dapi-123"

    def test_it_loads_a_database_block_with_an_environment_password(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Ensure a database source takes its password from the environment and hides it."""
        monkeypatch.setenv("VD_PG_PASSWORD", "p@ss:word")

        _, source, _ = _load_yaml(
            tmp_path,
            "source:\n  type: database\n  uri: postgresql://analyst@db.internal/sales\n"
            "  password: ${VD_PG_PASSWORD}\n  table: public.orders\n"
            "target:\n  path: target.csv\nprimary_keys: [id]\n",
        )

        assert isinstance(source, DatabaseConfig)
        assert source.password == "p@ss:word"
        assert source.table == "public.orders"
        assert "p@ss:word" not in repr(source)

    def test_it_expands_references_inside_text_and_nested_values(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Ensure a reference can sit inside a longer string, a mapping, or a list."""
        monkeypatch.setenv("VD_BUCKET", "lake")
        monkeypatch.setenv("VD_AWS_SECRET", "aws-key")
        monkeypatch.setenv("VD_DATA_DIR", "/data")
        monkeypatch.setenv("VD_NULL", "NA")

        _, source, target = _load_yaml(
            tmp_path,
            "source:\n  type: delta\n  table_uri: s3://${VD_BUCKET}/events\n"
            "  storage_options:\n    AWS_SECRET_ACCESS_KEY: ${VD_AWS_SECRET}\n"
            "target:\n  path: ${VD_DATA_DIR}/target.csv\n"
            "  options:\n    null_values: ['${VD_NULL}', missing]\nprimary_keys: [id]\n",
        )

        assert isinstance(source, DeltaLakeConfig)
        assert isinstance(target, SourceConfig)
        assert source.table_uri == "s3://lake/events"
        assert source.storage_options == {"AWS_SECRET_ACCESS_KEY": "aws-key"}
        assert target.path == "/data/target.csv"
        assert target.options == {"null_values": ["NA", "missing"]}

    @pytest.mark.parametrize(
        ("value", "expected"),
        [
            pytest.param(None, "ANALYST", id="unset"),
            pytest.param("", "ANALYST", id="empty"),
            pytest.param("ADMIN", "ADMIN", id="set"),
        ],
    )
    def test_it_falls_back_to_a_default_when_the_variable_is_unset_or_empty(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        value: str | None,
        expected: str,
    ) -> None:
        """Ensure `${NAME:-default}` prefers a non-empty variable over its default."""
        if value is None:
            monkeypatch.delenv("VD_SF_ROLE", raising=False)
        else:
            monkeypatch.setenv("VD_SF_ROLE", value)

        _, source, _ = _load_yaml(
            tmp_path,
            "source:\n" + _SNOWFLAKE_BLOCK + "  role: ${VD_SF_ROLE:-ANALYST}\n"
            "target:\n  path: b.csv\nprimary_keys: [id]\n",
        )

        assert isinstance(source, SnowflakeConfig)
        assert source.role == expected

    def test_it_keeps_a_variable_that_is_set_but_empty(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Ensure an empty variable without a default expands to empty text."""
        monkeypatch.setenv("VD_SUFFIX", "")

        _, source, _ = _load_yaml(
            tmp_path,
            "source:\n  path: a${VD_SUFFIX}.csv\ntarget:\n  path: b.csv\nprimary_keys: [id]\n",
        )

        assert isinstance(source, SourceConfig)
        assert source.path == "a.csv"

    def test_it_names_an_unset_variable_and_where_it_is_used(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Ensure a missing credential fails the load instead of sending the reference as text."""
        monkeypatch.delenv("VD_MISSING_SECRET", raising=False)

        with pytest.raises(
            ConfigError,
            match=r"'VD_MISSING_SECRET' is not set.*target -> storage_options -> AWS_SECRET",
        ):
            _load_yaml(
                tmp_path,
                "source:\n  path: a.csv\ntarget:\n  type: iceberg\n  table_uri: s3://t\n"
                "  storage_options:\n    AWS_SECRET: ${VD_MISSING_SECRET}\nprimary_keys: [id]\n",
            )

    @pytest.mark.parametrize(
        "reference",
        [
            pytest.param("${VD_UNCLOSED", id="unclosed"),
            pytest.param("${1}", id="leading-digit"),
            pytest.param("${VD-DASH}", id="invalid-character"),
            pytest.param("${}", id="empty-name"),
            pytest.param("${VD_A:-${VD_B}}", id="nested-default"),
        ],
    )
    def test_it_rejects_a_malformed_reference(self, tmp_path: Path, reference: str) -> None:
        """Ensure a typo in a reference fails loudly rather than reaching a driver as text."""
        with pytest.raises(ConfigError, match=r"Malformed environment reference in source -> path"):
            _load_yaml(
                tmp_path,
                f"source:\n  path: '{reference}'\ntarget:\n  path: b.csv\nprimary_keys: [id]\n",
            )

    def test_it_writes_a_literal_reference_for_a_doubled_dollar(self, tmp_path: Path) -> None:
        """Ensure `$${` escapes the reference syntax."""
        _, source, _ = _load_yaml(
            tmp_path,
            "source:\n  path: $${VD_NOT_EXPANDED}/a.csv\ntarget:\n  path: b.csv\nprimary_keys: [id]\n",
        )

        assert isinstance(source, SourceConfig)
        assert source.path == "${VD_NOT_EXPANDED}/a.csv"

    def test_it_never_expands_a_substituted_value_again(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Ensure a secret that happens to contain `${` arrives intact."""
        monkeypatch.setenv("VD_ODD_PASSWORD", "p${VD_OTHER}$$")

        _, source, _ = _load_yaml(
            tmp_path,
            "source:\n" + _SNOWFLAKE_BLOCK + "  password: ${VD_ODD_PASSWORD}\n"
            "target:\n  path: b.csv\nprimary_keys: [id]\n",
        )

        assert isinstance(source, SnowflakeConfig)
        assert source.password == "p${VD_OTHER}$$"

    def test_it_expands_a_block_shared_through_a_yaml_anchor_on_each_side(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Ensure both sides expand the file's text, not each other's output.

        A merge key hands the target the same `storage_options` mapping as the
        source, so editing the parsed YAML in place would expand the secret twice.
        """
        monkeypatch.setenv("VD_LAKE_SECRET", "k${VD_OTHER}")
        monkeypatch.delenv("VD_OTHER", raising=False)

        _, source, target = _load_yaml(
            tmp_path,
            "source: &lake\n  type: delta\n  table_uri: s3://lake/a\n"
            "  storage_options:\n    AWS_SECRET_ACCESS_KEY: ${VD_LAKE_SECRET}\n"
            "target:\n  <<: *lake\n  table_uri: s3://lake/b\nprimary_keys: [id]\n",
        )

        assert isinstance(source, DeltaLakeConfig)
        assert isinstance(target, DeltaLakeConfig)
        assert source.storage_options == {"AWS_SECRET_ACCESS_KEY": "k${VD_OTHER}"}
        assert target.storage_options == source.storage_options
        assert target.table_uri == "s3://lake/b"

    def test_it_leaves_keys_non_text_values_and_other_settings_alone(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Ensure only text inside `source` and `target` is expanded.

        Rules and root settings keep `${...}` verbatim, so a regex replacement
        can still refer to a capture group as `${1}`.
        """
        monkeypatch.setenv("VD_KEY", "expanded")

        diff, source, _ = _load_yaml(
            tmp_path,
            "source:\n  path: a.csv\n  options:\n    storage_options:\n      ${VD_KEY}: ${VD_KEY}\n"
            "    skip_rows: 2\n    has_header: true\ntarget:\n  path: b.csv\nprimary_keys: [id]\n"
            "output_path: ${VD_KEY}\nrules:\n  - column_names: [code]\n"
            "    regex_replace:\n      '(\\d+)': '${1}'\n",
        )

        assert isinstance(source, SourceConfig)
        assert source.options == {
            "storage_options": {"${VD_KEY}": "expanded"},
            "skip_rows": 2,
            "has_header": True,
        }
        assert diff.output_path == "${VD_KEY}"
        assert diff.rules[0].regex_replace == {"(\\d+)": "${1}"}

    def test_it_keeps_an_expanded_secret_out_of_validation_errors(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Ensure a block that fails validation after expansion never repeats the secret."""
        monkeypatch.setenv("VD_SF_PASSWORD", "hunter2-do-not-print")

        with pytest.raises(ConfigError) as exc_info:
            _load_yaml(
                tmp_path,
                "source:\n  type: snowflake\n  table: SRC\n  password: ${VD_SF_PASSWORD}\n"
                "target:\n  path: b.csv\nprimary_keys: [id]\n",
            )

        assert "hunter2-do-not-print" not in str(exc_info.value)
        assert "hunter2-do-not-print" not in str(exc_info.value.__cause__)

    def test_it_checks_an_expanded_password_inside_a_database_uri(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Ensure a URI is checked after expansion, so a `/` from the environment is refused."""
        monkeypatch.setenv("VD_PG_PASSWORD", "hunter2/do-not-print")

        with pytest.raises(ConfigError, match="Set the password in 'password'") as exc_info:
            _load_yaml(
                tmp_path,
                "source:\n  type: database\n"
                "  uri: postgresql://analyst:${VD_PG_PASSWORD}@db.internal/sales\n"
                "  table: public.orders\ntarget:\n  path: b.csv\nprimary_keys: [id]\n",
            )

        assert "hunter2" not in str(exc_info.value)
        assert "hunter2" not in str(exc_info.value.__cause__)


class TestUnsetEnvironmentTolerance:
    """Validate `load_config(..., unset_env=[])`, which `veridelta validate` relies on."""

    def test_it_reads_an_unset_variable_as_its_name_and_records_it(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Ensure a check without secrets still loads, and says which values it guessed."""
        monkeypatch.delenv("VD_UNSET_TABLE", raising=False)
        monkeypatch.delenv("VD_UNSET_PASSWORD", raising=False)
        monkeypatch.setenv("VD_SET_USER", "analyst")
        unset: list[str] = []

        _, source, target = _load_yaml(
            tmp_path,
            "source:\n  type: snowflake\n  table: ${VD_UNSET_TABLE}\n  account: xy12345\n"
            "  user: ${VD_SET_USER}\n  warehouse: ${VD_UNSET_WH:-COMPUTE_WH}\n"
            "  database: ANALYTICS\n  schema_name: PUBLIC\n  password: ${VD_UNSET_PASSWORD}\n"
            "target:\n  path: ${VD_UNSET_TABLE}.csv\nprimary_keys: [id]\n",
            unset_env=unset,
        )

        assert isinstance(source, SnowflakeConfig)
        assert isinstance(target, SourceConfig)
        assert source.table == "VD_UNSET_TABLE"
        assert source.user == "analyst"
        assert source.warehouse == "COMPUTE_WH"
        assert target.path == "VD_UNSET_TABLE.csv"
        assert unset == ["VD_UNSET_TABLE", "VD_UNSET_PASSWORD"]

    def test_it_names_the_unset_variables_when_their_block_fails(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Ensure a failure a guessed value may have caused says so, in that block only."""
        monkeypatch.delenv("VD_UNSET_URI", raising=False)

        with pytest.raises(ConfigError, match="needs a scheme") as exc_info:
            _load_yaml(
                tmp_path,
                "source:\n  type: database\n  uri: ${VD_UNSET_URI}\n  table: orders\n"
                "target:\n  path: b.csv\nprimary_keys: [id]\n",
                unset_env=[],
            )

        assert "unset environment variables: VD_UNSET_URI" in str(exc_info.value)

    def test_it_names_a_variable_once_when_its_block_references_it_twice(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Ensure a variable two fields of one block read is listed once, not per reference."""
        monkeypatch.delenv("VD_UNSET_HOST", raising=False)

        with pytest.raises(ConfigError, match="needs a scheme") as exc_info:
            _load_yaml(
                tmp_path,
                "source:\n  type: database\n  uri: ${VD_UNSET_HOST}\n  table: ${VD_UNSET_HOST}\n"
                "target:\n  path: b.csv\nprimary_keys: [id]\n",
                unset_env=[],
            )

        assert "unset environment variables: VD_UNSET_HOST." in str(exc_info.value)

    def test_it_leaves_other_blocks_failures_unannotated(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Ensure a block that guessed nothing fails exactly as it does without the option."""
        monkeypatch.delenv("VD_UNSET_PATH", raising=False)

        with pytest.raises(ConfigError, match="Field required") as exc_info:
            _load_yaml(
                tmp_path,
                "source:\n  path: ${VD_UNSET_PATH}\n"
                "target:\n  type: snowflake\n  table: TGT\nprimary_keys: [id]\n",
                unset_env=[],
            )

        assert "unset environment variables" not in str(exc_info.value)

    def test_it_still_refuses_a_malformed_reference(self, tmp_path: Path) -> None:
        """Ensure only unset variables are tolerated, never broken syntax."""
        with pytest.raises(ConfigError, match="Malformed environment reference"):
            _load_yaml(
                tmp_path,
                "source:\n  path: ${1}\ntarget:\n  path: b.csv\nprimary_keys: [id]\n",
                unset_env=[],
            )


class TestReferenceHook:
    """Validate what `load_config_with_hook` tells its hook about each `${NAME}`."""

    @staticmethod
    def _references(tmp_path: Path, text: str, unset: list[str] | None = None) -> list[Reference]:
        """Load a file and return each reference the hook saw, in order."""
        seen: list[Reference] = []

        def hook(reference: Reference, match: re.Match[str]) -> None:
            assert match.string == reference.written
            seen.append(reference)

        path = tmp_path / "config.yaml"
        path.write_text(text, encoding="utf-8")
        load_config_with_hook(path, unset_env=unset, on_reference=hook)
        return seen

    def test_it_names_where_each_reference_stands_and_what_it_became(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Ensure the hook gets the setting, the block's type, the text, and the value.

        A default and an unset name are text from the file, so neither is a value.
        """
        monkeypatch.setenv("VD_PASSWORD", "hunter2")
        monkeypatch.setenv("VD_BUCKET", "lake")
        monkeypatch.delenv("VD_ROLE", raising=False)
        monkeypatch.delenv("VD_UNSET", raising=False)
        text = (
            "source:\n  type: snowflake\n  account: xy\n  user: u\n  warehouse: W\n"
            "  database: D\n  schema_name: S\n  table: T\n  password: ${VD_PASSWORD}\n"
            "  role: ${VD_ROLE:-ANALYST}\n"
            "target:\n  path: s3://${VD_BUCKET}/${VD_UNSET}.csv\nprimary_keys: [id]\n"
        )

        seen = self._references(tmp_path, text, unset=[])

        written = "s3://${VD_BUCKET}/${VD_UNSET}.csv"
        assert seen == [
            Reference(
                "VD_PASSWORD",
                ("source", "password"),
                "snowflake",
                True,
                "${VD_PASSWORD}",
                "hunter2",
            ),
            Reference(
                "VD_ROLE", ("source", "role"), "snowflake", True, "${VD_ROLE:-ANALYST}", None
            ),
            Reference("VD_BUCKET", ("target", "path"), "file", False, written, "lake"),
            Reference("VD_UNSET", ("target", "path"), "file", False, written, None),
        ]

    def test_it_sees_a_reference_written_through_a_yaml_escape(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Ensure the hook sees text as YAML parsed it, so an escaped `$` still names a variable."""
        monkeypatch.setenv("VD_KEY", "value")

        seen = self._references(
            tmp_path,
            'source: {path: "\\x24{VD_KEY}.csv"}\ntarget: {path: b.csv}\nprimary_keys: [id]\n',
        )

        assert [(reference.name, reference.written) for reference in seen] == [
            ("VD_KEY", "${VD_KEY}.csv")
        ]

    def test_it_calls_no_hook_for_an_escaped_reference(self, tmp_path: Path) -> None:
        """Ensure `$${` writes a literal `${` and names no variable."""
        seen = self._references(
            tmp_path,
            "source: {path: '$${VD_KEY}.csv'}\ntarget: {path: b.csv}\nprimary_keys: [id]\n",
        )

        assert seen == []

    def test_a_hook_refuses_a_reference_by_raising(self, tmp_path: Path) -> None:
        """Ensure an error the hook raises ends the load before the value is used."""

        def refuse(reference: Reference, _: re.Match[str]) -> None:
            raise ConfigError(f"No {reference.name} here.")

        path = tmp_path / "config.yaml"
        path.write_text("source: {path: '${VD_KEY}'}\ntarget: {path: b.csv}\n", encoding="utf-8")

        with pytest.raises(ConfigError, match="No VD_KEY here"):
            load_config_with_hook(path, on_reference=refuse)

    def test_load_config_takes_no_hook(self) -> None:
        """Ensure the public loader keeps its signature."""
        assert list(inspect.signature(load_config).parameters) == ["path", "unset_env"]


class TestReferencedVariables:
    """Validate the names a configuration's text takes from the environment."""

    def test_it_names_each_variable_once_in_order(self) -> None:
        """Ensure defaults and repeats count once, and an escape names nothing."""
        text = (
            "source:\n  password: ${PASSWORD}\n  role: ${ROLE:-ANALYST}\n"
            "target:\n  password: ${PASSWORD}\n  note: $${NOT_A_VARIABLE}\n"
        )

        assert referenced_variables(text) == ["PASSWORD", "ROLE"]

    def test_it_names_none_in_a_malformed_reference(self) -> None:
        """Ensure `${1}`, a regex capture outside the blocks, is no variable."""
        assert referenced_variables("rules:\n  - regex_replace: {'(a)': '${1}'}\n") == []


class TestFilesConfig:
    """Validate the configuration `veridelta run SOURCE TARGET --key COLUMN` builds."""

    def test_it_holds_what_the_smallest_file_holds(self, tmp_path: Path) -> None:
        """Ensure two files and their keys load as the file naming only them loads."""
        path = tmp_path / "veridelta.yaml"
        path.write_text(
            "primary_keys: [id, day]\nsource:\n  path: a.csv\ntarget:\n  path: b.parquet\n"
        )

        assert files_config("a.csv", "b.parquet", ["id", "day"]) == load_config(path)

    def test_it_reads_each_format_from_the_suffix(self) -> None:
        """Ensure each side's format follows its own file's suffix."""
        _, source, target = files_config(Path("in.json"), Path("out.ndjson"), ["id"])

        assert (source.format, target.format) == ("json", "ndjson")

    def test_it_leaves_a_variable_reference_in_a_path_as_it_is(self) -> None:
        """Ensure a `${NAME}` the shell left in a path is a file name, not a variable to read."""
        _, source, _ = files_config("${UNSET_VD_VARIABLE}.csv", "b.csv", ["id"])

        assert source.path == "${UNSET_VD_VARIABLE}.csv"

    def test_it_holds_the_schema_mode_a_file_would_set(self, tmp_path: Path) -> None:
        """Ensure `--schema-mode` builds what the file with that one more setting loads."""
        path = tmp_path / "veridelta.yaml"
        path.write_text(
            "primary_keys: [id]\nsource:\n  path: a.csv\ntarget:\n  path: b.csv\n"
            "schema_mode: allow_removals\n"
        )

        built = files_config("a.csv", "b.csv", ["id"], schema_mode="allow_removals")

        assert built == load_config(path)
        assert built[0].schema_mode == "allow_removals"

    def test_two_files_must_hold_the_same_columns_unless_told(self) -> None:
        """Ensure the form with no configuration file takes the default a file takes."""
        diff, _, _ = files_config("a.csv", "b.csv", ["id"])

        assert diff.schema_mode == "exact"

    def test_it_refuses_no_keys(self) -> None:
        """Ensure an empty key list fails as an empty `primary_keys` in a file does."""
        with pytest.raises(ConfigError, match=r"\[primary_keys\]"):
            files_config("a.csv", "b.csv", [])


def test_it_exports_its_functions_and_no_source_model() -> None:
    """Ensure the source models are imported from `veridelta.models`, their one home."""
    import veridelta.config

    assert veridelta.config.__all__ == [
        "SCHEMA_URL",
        "SourceRef",
        "config_json_schema",
        "files_config",
        "load_config",
        "referenced_variables",
    ]
    assert not hasattr(veridelta.config, "SnowflakeConfig")
