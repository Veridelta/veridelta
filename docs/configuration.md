# Configuration

A configuration file declares the two datasets to compare, the primary keys that pair their rows, and the rules that decide when two values match. In Python, the same settings are the fields of `DiffConfig`.

The smallest file names a source, a target, and the primary keys:

```yaml
source:
  path: "legacy_system.csv"

target:
  path: "modern_system.parquet"

primary_keys: ["user_id"]
```

A source without a `type` is a file, read from `path` in the `format` its suffix names, or the one you give, with optional [reader `options`](sources.md#reader-options). Set `type` to read a lakehouse table, a database, or a warehouse table instead; see [Sources](sources.md). To change how particular columns are compared, add `rules`; see [Rules](rules.md).

## Primary keys

`primary_keys` names the columns that pair each source row with its target row. It must name at least one column, and the keys together must be unique on each side. A key that repeats raises `DataIntegrityError` before any values are compared.

Each key must hold one type on both sides, or two integer types, or two float types. Any other pair, such as text against a number or a date against a timestamp, raises `ConfigError` before rows are paired. This holds in a local run and in [pushdown](pushdown.md) alike. Give such a key a rule with `cast_to` that names the type of the side that is not text, such as `cast_to: Int64` or `cast_to: Date`. The error names the one to write.

A row whose key is NULL pairs with no row, since a NULL equals nothing, another NULL included. One such row on each side is reported once as removed and once as added, in a local run and in pushdown, even when the two sides are the same file. Two such rows on one side stop the run as a repeated key. Leave such rows out where the side is read, or give the key column a value for them there.

Rules on key columns apply before rows are paired: a `case_insensitive` key pairs `ABC` with `abc`. See [Transform order](rules.md#transform-order). Write a renamed key with its target name; see [Renaming columns](rules.md#renaming-columns).

## Settings

Every setting except `primary_keys` is optional:

| Setting | Default | Description |
| :--- | :--- | :--- |
| `primary_keys` | required | Columns that pair rows. See [Primary keys](#primary-keys). |
| `schema_mode` | `exact` | Which columns both sides must have. See [Schema mode](#schema-mode). |
| `strict_types` | `false` | Whether a column stored as two different types fails. See [Column types](#column-types). |
| `normalize_column_names` | `false` | Whether to strip and lowercase column names before the sides are aligned. See [Column names](#column-names). |
| `threshold` | `0.0` | Largest mismatch ratio, from 0.0 to 1.0, that still counts as a match. The ratio is added, removed, and changed rows over source rows. |
| `default_absolute_tolerance` | `0.0` | Absolute tolerance for each numeric column without its own `absolute_tolerance`. |
| `default_relative_tolerance` | `0.0` | Relative tolerance for each numeric column without its own `relative_tolerance`. |
| `default_treat_null_as_equal` | `true` | Whether two NULLs match, for each column without its own `treat_null_as_equal`. |
| `default_whitespace_mode` | `none` | Whitespace to strip from each text column without its own `whitespace_mode`: `none`, `left`, `right`, or `both`. |
| `default_null_values` | `[]` | Values to read as NULL. Each applies only to columns whose type can hold it. |
| `rules` | `[]` | Rules for particular columns. See [Rules](rules.md). |
| `report_top_columns_limit` | `5` | Drifting columns to list in `report_summary` and the Markdown summary. `0` hides the list in both. |
| `pushdown_sample_rows` | `0` | Pushdown only. Changed rows to fetch with their values. `0` fetches none, and no value leaves the warehouse. Local runs ignore it, since they hold every row. See [Row samples](pushdown.md#row-samples). |
| `count_forgiven_values` | `false` | Local runs only. Count, for each column with a rule, the values its rules made match although the original values differ. See [Counting forgiven values](#counting-forgiven-values). |
| `output_path` | none | Directory for discrepancy files. Without it, no files are written. See [Artifacts](results.md#artifacts). |
| `output_format` | `parquet` | Format of the discrepancy files: `parquet`, `csv`, `json`, `ndjson`, or `arrow`. |

A `default_*` setting fills in for every column whose rule leaves that field unset. The tolerances loosen only columns that are numeric after normalization; every other column is compared exactly.

A tolerance is measured on the difference of two values, and the difference and the limit are compared as 64-bit floats. A float holds about 16 digits, so a difference that leaves the limit only past its 16th digit can fall on either side of it. Two integers are measured at any width, and no difference wraps. A 128-bit integer of 39 digits beside a decimal is measured against the decimal's whole number. Two decimals, or a decimal and any other integer, are subtracted as a decimal of 38 digits at the longer of their two scales. A value that does not fit there, such as a whole number of 20 digits beside a `decimal(38, 20)`, stops the run with an unexpected error that names `overflow in decimal subtraction`. Polars before 2.0 reports such a pair as a difference, or stops too. Give the column a `cast_to: Float64`, as [Troubleshooting](how-to/troubleshooting.md#a-tolerance-stops-the-run-on-a-long-decimal) shows.

This file passes when at most 1% of rows differ, forgives numeric differences up to 0.01, and writes the differing rows to `./artifacts`:

```yaml
primary_keys: ["user_id"]
threshold: 0.01
default_absolute_tolerance: 0.01
default_relative_tolerance: 0.0
default_treat_null_as_equal: true
report_top_columns_limit: 5
output_path: "./artifacts"
output_format: parquet
```

### Schema mode

`schema_mode` sets which columns the two sides must share. Every mode compares only the columns both sides have, and every mode requires the primary keys on both sides. The check runs after the renames, and a column that a rule ignores takes no part in it.

| Mode | Passes when |
| :--- | :--- |
| `exact` | Both sides have the same set of columns. Column order is not compared. The default. |
| `allow_additions` | The target has every source column. It may add more. |
| `allow_removals` | The target adds no column. It may drop source columns. |
| `intersection` | Either side may have columns the other lacks. |

A violation raises `ConfigError` before any comparison runs. The error names the columns on each side and the ways to go on:

- A rule with `ignore: true` leaves a column out and keeps the mode.
- A rule with `rename_to` pairs a source column with a target column of another name.
- `normalize_column_names: true` pairs columns that differ only in case or spacing, such as `Amount` and `amount`. The error names such pairs.
- A looser mode compares the columns both sides have and leaves the rest out.

A run never leaves a column out without a word. The [summary](results.md#summary) names each column compared, each one a rule ignores, and each one on a single side, and so does every report. A local run adds columns of its own whose names end in `__veridelta_original`, so it stops on a stored column of such a name unless a rule ignores it.

A looser mode still needs something to compare. When a column is on one side only and no column is left to compare besides the primary keys, the run stops with `No column would be compared`. Two tables that hold only their keys still compare, and so does a run whose rules ignore every other column.

### Column types

With `strict_types: false`, a column stored as different types on the two sides is still compared:

- Two numeric types compare by exact value. An integer `10` and a float `10.7` differ, and a `Float32` `0.1` differs slightly from a `Float64` `0.1`. A `Float32` column against its own export to CSV or JSON is such a pair, since the file's numbers are read as `Float64`. An integer matches a float only when the float holds that exact number: `9007199254740993` differs from the float `9007199254740992.0`, which is the nearest number a float holds. Add a tolerance to forgive precision gaps.
- A decimal matches a float when each writes as text the other reads back as itself. A float writes with the fewest digits that tell it from its neighbors, so the decimal `1.10` matches the float `1.1` at any scale, `decimal(38,18)` included. The decimal `0.1234567890123456789012` holds more digits than a float writes, so it matches no float.
- Any other pair converts the target to the source type, and a target value matches only when it converts back to itself. The text `"10"` matches the integer `10`. The text `"007"` and the text `"n/a"` match no integer, and `"n/a"` does not match a NULL either. A timestamp matches a date only at midnight. The text `"-0.0"` matches the float `-0.0` and differs from `0.0`.
- Text matches a timestamp with no timezone when it is the timestamp in ISO 8601 form, such as `2026-01-05T10:30:00` or `2026-01-05 10:30:00.500`. A `T` or a space parts the date from the time, as Polars, pandas, and a database write one, and the zeros that end a fraction do not count. Text in any other form, such as `05/01/2026 10:30`, differs on every row: give the column a `datetime_format`. Text never matches a timestamp that carries a timezone, so such a column differs from its own export to CSV on every row: give the column a `datetime_format` that reads the offset, such as `"%Y-%m-%dT%H:%M:%S%.f%z"`.
- Text matches a time of day when it is the time as `10:30:00` or `10:30:00.500`, where the zeros that end a fraction do not count. So a time column matches its own export to CSV or JSON Lines.
- Text matches bytes that are its UTF-8 encoding, and no other bytes.
- Text against a CSV column is compared as text, character for character, since [the CSV column is read as text](sources.md#how-csv-types-are-read) there. The text `"250.00"` differs from `250.0` in a CSV file, and the text `"20"` matches `20` there. Against a number stored in any other format, text follows the conversion above: the text `"20"` differs from the float `20.0`, which converts back as `"20.0"`. Give such a column a `cast_to`.
- A pair of types with no conversion between them, such as a time of day against a timestamp, or a column with no type against any other, fails every row that holds a value.
- A list, an array, or a struct of two types is compared value by value, and each value inside follows the rules above for its type. A list pairs with a list or an array, and a struct with a struct, field by field by name. So a Parquet file's list of dates matches the list of text in the JSON Lines file written from it, and a list of decimals matches a list of floats as two columns do. Two missing values inside match, and a field that one struct lacks is compared as a missing value there. A map is compared as the list of its entries, each a key and a value, in the order the map holds them. So two maps of the same entries match whatever type holds the values. Any other pair of shapes, such as a list against text, fails every row that holds a value. A map against a struct is such a pair. A list against a list of lists pairs as two lists do, and each value inside the one fails against a list inside the other. So two empty lists match there, and so do two lists of as many missing values. A JSON or JSON Lines file's object is read as a struct, and Polars 2 writes a map to those files as an object, so a map differs there from its own export.
- A timestamp with a timezone against one without, or against a date, raises `ConfigError` before any row is compared. Veridelta assumes no zone for the side that has none. Store both sides with a timezone, or give the column a `cast_to: Datetime`, which reads a zoned timestamp in UTC. The same holds inside a list, an array, a struct, or a map, where no `cast_to` applies.

A tolerance and a similarity limit follow the source's type. `absolute_tolerance: 1` forgives the integer `10` against the text `"11"`, and does nothing for the text `"10"` against the integer `11`, where `validate --schemas` warns that the setting is skipped. Give such a column a `cast_to`, so both sides hold the type the setting reads.

Two NULLs still match under `treat_null_as_equal`, whatever the two types.

Pushdown compares two different types only when both are numeric, and refuses any other pair. It also refuses a decimal against a float with no tolerance, and a list, an array, a struct, or a map whose values hold two types, numbers included; see [Differences from a local run](pushdown.md#differences-from-a-local-run).

With `strict_types: true`, a column whose two sides hold different types after normalization fails every row. A `cast_to` or `datetime_format` that brings both sides to one type keeps such a column comparable. Under `treat_null_as_equal`, two NULLs still match.

### Column names

`normalize_column_names: true` strips whitespace from every column name and lowercases it before the two sides are aligned. It applies on every entry point, `DiffEngine(...).run()` and `validate_schemas` included.

The names in `primary_keys`, `column_names`, and `rename_to` are normalized the same way. A `pattern` is not: write it against the lowercase names. Two names that become equal once normalized raise `ConfigError`. Pushdown refuses the setting when it would rename a stored column; see [Columns](pushdown.md#columns).

### Counting forgiven values

`count_forgiven_values: true` counts, for each column with a rule, the values the rule made match although the original values differ: a price inside its tolerance, or a status a value map translated. The HTML report shows each count beside the column's rules, and `DiffResult.rules_applied` holds it as `forgiven_count`. A large count tells a reviewer which rule to question first.

```yaml
count_forgiven_values: true
```

!!! warning "Memory and run time"
    The setting is off by default because a rule that rewrites values, such as `case_insensitive`, a value map, or `datetime_format`, costs memory and time to count. Each such column carries a 64-bit hash of every original value through the join, 8 bytes a row. On 3 million rows, case-insensitive rules on all ten text columns made a run about 19% slower, and on three of them about 13%; half the runs fell within 6 points of those figures. A rule that only changes the comparison, a tolerance or a similarity limit, keeps nothing: tolerances on all ten numeric columns cost 1 to 2%. Two different values share a hash with odds of about 1 in 2^64, which can only undercount.

Pushdown does not count, since it compares inside the database, so a pushdown run leaves `forgiven_count` empty. Two NULLs count as equal originals, so `treat_null_as_equal` forgives nothing that this counts. Originals of two types, such as text a `datetime_format` parses, compare as text, so `"7"` and `7` under `cast_to` count as equal, and `02/01/2024 10:00` against a timestamp counts as forgiven.

## Environment variables

Any string inside `source` or `target` can read an environment variable, which keeps credentials and per-environment paths out of the file:

```yaml
source: &warehouse
  type: snowflake
  table: ANALYTICS.PUBLIC.LEGACY_EVENTS
  account: xy12345
  user: ${SNOWFLAKE_USER}
  password: ${SNOWFLAKE_PASSWORD}
  role: ${SNOWFLAKE_ROLE:-ANALYST}
  warehouse: COMPUTE_WH
  database: ANALYTICS
  schema_name: PUBLIC

target:
  <<: *warehouse
  table: ANALYTICS.PUBLIC.MODERN_EVENTS

primary_keys: ["event_id"]
```

- `${NAME}` is replaced by the variable's value. It can sit inside longer text, as in `s3://${LAKE_BUCKET}/events`. A variable that is set but empty gives empty text. `veridelta mcp` takes a `${NAME}` only as the whole value of a credential setting, as [the MCP server](agents.md#mcp-server) says.
- `${NAME:-default}` uses `default` when the variable is unset or empty. The default is literal text and cannot contain `}` or another reference.
- `$${` writes a literal `${`. Write any value that contains `${` this way.
- A value read from the environment is never expanded again. A secret that contains `$` or `${` arrives intact.
- Nested values such as `storage_options` and file `options` are expanded too. Keys, numbers, and booleans are not.
- Root settings and `rules` are read as written. A `${1}` in a `regex_replace` replacement stays as it is.

A reference to an unset variable without a default raises `ConfigError` when the file loads. So does a malformed reference: `${1}`, `${NAME`, `${NAME-x}`, or a nested `${A:-${B}}`. The error names the field, such as `source -> password`, and the variable, but never a value. Validation errors for `source` and `target` leave out their input for the same reason.

Expanded values are text:

- `version` and `snapshot_id` accept only YAML integers. Write them literally.
- File `options` reach the reader as they are: an expanded option arrives as a string.
- A database `password` is percent-encoded when it joins the URI, but a `${VAR}` expanded inside `uri` is not. Keep database passwords in `password`.

## Anchors and aliases

A YAML anchor such as `&warehouse` names a value, and an alias such as `*warehouse` repeats it. The merge key `<<: *warehouse` in the [environment variables](#environment-variables) example copies the source's settings into the target this way.

The loader refuses two kinds of alias before it checks any setting, with a `ConfigError` that names a line and column:

- An alias inside the list or mapping it names, such as `nested: &loop [*loop]`. No setting holds a value that contains itself. The error names the alias.
- Aliases that repeat more than 1,000,000 characters in total. A repeated text counts its length, and a repeated list or mapping counts one character plus everything in it. Aliases nested inside aliases multiply, so a file of a few hundred bytes could otherwise stand for gigabytes. The error names the value repeated last.

## Repeated keys

A mapping holds each key once. The loader refuses a file that writes a key twice in one mapping, with a `ConfigError` that names the key and both lines. `validate` reports it too.

YAML parsers keep the second key and drop the first without a warning. A second `rules:` block further down a long file would replace every rule above it, and the run would still pass. A key that a `<<` merge brings in is not written in the mapping, so a key beside the merge still overrides it. The `<<` key itself is written once in a mapping: merge several mappings as `<<: [*first, *second]`.

## Loading a file in Python

`load_config` reads a file into the three objects a run needs, and `DiffEngine.run_from_configs` runs them through the same path as the CLI:

```python
from veridelta import DiffEngine, load_config

diff, source, target = load_config("veridelta.yaml")
result = DiffEngine.run_from_configs(diff, source, target)
summary = result.summary
```

`DiffEngine(config, source_frame, target_frame).run()` compares two Polars frames you have already loaded.

## Schema checks

`DiffEngine.validate_schemas` checks `schema_mode` and the primary keys against two schemas without reading any rows. It accepts zero-row frames and unevaluated scans, which makes it cheap enough to gate a deployment:

```python
import polars as pl

from veridelta import ConfigError, DiffConfig, DiffEngine

contract = DiffConfig(primary_keys=["user_id"], schema_mode="exact")
try:
    DiffEngine.validate_schemas(contract, pl.scan_parquet("source.parquet"), pl.scan_parquet("target.parquet"))
except ConfigError as exc:
    print(exc)
```

It raises `ConfigError` on a violation and returns nothing otherwise.

`DiffEngine.validate_rules` takes the same arguments and goes one step further. It resolves every rule against the aligned columns and builds each column's comparison, still without reading a row, then returns the columns a run would compare. A rule the run could not honor fails here, such as a null sentinel the column's type cannot hold, or a similarity limit without the `fuzzy` extra. Repeated keys and invalid regular expressions surface only once rows are read.

`DiffEngine.read_schema(source)` reads one side's columns and their types, as a run reads them before its first row, and returns no rows. A database or DuckDB side that sets `query` is refused, since only running the query would name its columns.

To check a whole configuration file from the command line, use `veridelta validate`; see [Checking a configuration](cli.md#checking-a-configuration).

## Editor support

Veridelta publishes a JSON Schema for configuration files. It serves an editor that uses the YAML language server, such as VS Code with the `redhat.vscode-yaml` extension. The editor then completes keys, shows each field's description, and flags a typo such as `primary_key` or `absolute_tolerence` as you type.

Point a file at the schema with a comment on its first line:

```yaml
# yaml-language-server: $schema=https://veridelta.github.io/veridelta/schema/veridelta.schema.json
source:
  path: "legacy_system.csv"

target:
  path: "modern_system.parquet"

primary_keys: ["user_id"]
```

A `$schema:` key does not work, because the loader rejects keys it does not know.

To apply the schema to every configuration in a workspace without a modeline, map a file pattern to it in the YAML extension's settings, such as in `.vscode/settings.json`:

```json
{
  "yaml.schemas": {
    "https://veridelta.github.io/veridelta/schema/veridelta.schema.json": "**/veridelta*.yaml"
  }
}
```

The site's copy of the schema follows the main branch. To pin it to the release you run, use the copy in that release's tag, such as `https://raw.githubusercontent.com/Veridelta/veridelta/v0.44.0/docs/schema/veridelta.schema.json`. Or print the installed version's schema to a file and point at that:

```bash
veridelta schema > veridelta.schema.json
```

The schema is slightly stricter than the loader. The loader converts `threshold: "0.1"` to a number, and the schema flags the quotes. In `source` and `target`, every text field also accepts a `${NAME}` reference.

### The VS Code extension

[Veridelta for VS Code](https://github.com/Veridelta/vscode-veridelta) runs `veridelta validate` on the open file from the Command Palette and puts each finding in the Problems panel, on the line that causes it. It is not on the Marketplace yet. Download the `.vsix` from [its latest release](https://github.com/Veridelta/vscode-veridelta/releases/latest) and install it from the Extensions view with "Install from VSIX...", or on the command line:

```bash
code --install-extension vscode-veridelta-<version>.vsix
```

Then open a configuration and run **Veridelta: Validate configuration**. The extension runs the `veridelta` command the terminal runs. When the extension host's PATH lacks it, or the project runs Veridelta through uv, set `veridelta.command` to the command and arguments that run it:

```json
{
  "veridelta.command": ["uv", "run", "veridelta"]
}
```

The command runs in the configuration file's folder, so `uv run` finds the project and relative paths resolve as they do on the command line. Veridelta 0.36.0 or later places each problem on its line; an older Veridelta shows every problem on the first line.

The extension's second command, **Veridelta: Run comparison**, runs the comparison behind a progress notification and ends in the verdict, with buttons that open the HTML report in an editor tab and the discrepancy files the configuration's `output_path` names. The extension also registers `veridelta mcp` with agent mode, as [AI agents](agents.md#mcp-server) describes.

### Validate from a task

The schema flags a wrong key or value as you type. `veridelta validate` also checks what the schema cannot, such as a missing extra or a pattern Polars rejects; see [Checking a configuration](cli.md#checking-a-configuration). This VS Code task runs it on the file in the editor and lists the verdict in the Problems panel. Save it as `.vscode/tasks.json`, then run it from the Terminal menu with Run Task:

```json
{
  "version": "2.0.0",
  "tasks": [
    {
      "label": "Veridelta: validate this file",
      "type": "shell",
      "command": "veridelta",
      "args": ["validate", "-c", "${file}"],
      "presentation": {
        "reveal": "always",
        "clear": true
      },
      "problemMatcher": [
        {
          "owner": "veridelta",
          "source": "veridelta",
          "severity": "error",
          "fileLocation": ["autoDetect", "${workspaceFolder}"],
          "pattern": {
            "regexp": "^(.+?): (\\d+ errors?, \\d+ warnings?\\.)$",
            "kind": "file",
            "file": 1,
            "message": 2
          }
        },
        {
          "owner": "veridelta",
          "source": "veridelta",
          "severity": "warning",
          "fileLocation": ["autoDetect", "${workspaceFolder}"],
          "pattern": {
            "regexp": "^(.+?): (valid, with \\d+ warnings?\\.)$",
            "kind": "file",
            "file": 1,
            "message": 2
          }
        }
      ]
    }
  ]
}
```

The panel shows one entry per file, with its counts of errors and warnings. The terminal shows each finding, as the command prints it. A valid file with no warnings adds no entry.
