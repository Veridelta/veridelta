# Results

`DiffEngine.run()` and `DiffEngine.run_from_configs()` return a `DiffResult`. It holds a summary of what differs on `summary`, and the rows behind it on `added`, `removed`, and `changed`, so a notebook can inspect the drift without writing files.

The summary prints as a plain-text report, and one call isolates the rows where a single column disagrees:

```python
import polars as pl

from veridelta import DiffConfig, DiffEngine

diff = DiffConfig(primary_keys=["trip_id"])
source_df = pl.scan_parquet("legacy_trips.parquet")
target_df = pl.scan_parquet("modern_trips.parquet")
result = DiffEngine(diff, source_df, target_df).run()

print(result.summary.report_summary)

# The rows where one column disagreed, with both values side by side.
result.get_mismatches("total_amount")

# The changed rows as a pandas DataFrame, if pandas is installed.
result.to_pandas()
```

## Summary

`summary` is a `DiffSummary`, a Pydantic model without any frames. `summary.model_dump_json()` returns the same JSON that `veridelta run --json` prints:

| Field | Description |
| :--- | :--- |
| `total_rows_source` | Rows in the source. |
| `total_rows_target` | Rows in the target. |
| `added_count` | Rows only in the target. |
| `removed_count` | Rows only in the source. |
| `changed_count` | Rows in both with at least one compared value that differs. |
| `column_mismatches` | For each column with at least one mismatch, the number of changed rows where it differs. |
| `total_mismatches` | Added, removed, and changed rows together. |
| `mismatch_ratio` | `total_mismatches` over `total_rows_source`. |
| `match_rate_percentage` | One minus `mismatch_ratio`, as a percentage rounded to two places. It is never below 0, and never above `99.99` while any row differs. |
| `is_match` | Whether `mismatch_ratio` is at most `threshold`. |
| `threshold` | The configuration's [`threshold`](configuration.md#settings), the largest `mismatch_ratio` that counts as a match. `0.0` without one. |
| `accepted_count` | Rows of drift a [baseline](cli.md#accepting-drift) accepted, which the counts above leave out. `0` without one. |
| `compared_columns` | The columns the run compared, under the names the target gives them. The primary keys pair the rows and are not listed. |
| `ignored_columns` | The columns a rule with `ignore: true` left out. |
| `source_only_columns` | The columns only the source has. No value in them is compared. |
| `target_only_columns` | The columns only the target has. No value in them is compared. |
| `is_perfect_match` | Whether no row was added, removed, or changed in what the run compared. Columns left out and drift a baseline accepted do not count against it. |
| `is_complete_match` | Whether `is_perfect_match` holds, no column was ignored or on one side only, and no baseline accepted drift. |
| `volume_shift` | `total_rows_target` minus `total_rows_source`. |
| `report_summary` | A plain-text report of these counts, the columns compared and left out, and the most drifting columns. A column name a terminal or a CI runner could act on appears as Python's `repr` writes it, as [Text from the data](cli.md#text-from-the-data) says. |
| `provenance` | The [run record](#run-record): what the run read and where it ran. `veridelta run` fills it, and a run from Python leaves it `null` unless given one. |

[`schema/run.schema.json`](schema/run.schema.json) is the JSON Schema of this object, and `veridelta schema run` prints it; see [Printing the schema](cli.md#printing-the-schema).

### What a verdict covers

A verdict speaks for the columns the run compared, so every output names them. It also names each column the run left out, with the reason: a rule ignores it, or only one side has it. The four lists use a column's name after the renames, and each keeps the order of its file. A pushdown run fills them too. The text report shows them under `Columns`, with the first ten names of each list:

```text
Veridelta Execution Summary
===========================
Status:        PASSED (2 columns not compared)
Match Rate:    100.0% (0 issues over 3 source rows)
Source Rows:   3
Target Rows:   3
Volume Shift:  +0 rows

Row-Level Discrepancies:
---------------------------
Added:         0
Removed:       0
Changed:       0
Total Issues:  0

Columns:
---------------------------
Compared:      2 (status, amount)
Ignored:       1 (updated_at)
Source Only:   1 (tax_code)
Target Only:   0
```

The words follow the facts:

| Output | Says | When |
| :--- | :--- | :--- |
| Text report and Markdown title | `PASSED (Perfect Match)` | `is_complete_match` is true. |
| Text report and Markdown title | `PASSED (2 columns not compared)`, `PASSED (4 rows of drift accepted)`, or both | Nothing mismatched, and a column was left out or a baseline accepted drift. |
| Text report and Markdown title | `PASSED` or `FAILED` | Rows differ, within `threshold` or above it. |
| HTML report and Markdown sentence | `Every row matches.` | `is_complete_match` is true. |
| HTML report and Markdown sentence | `Every compared value matches. 2 columns were not compared.` | Nothing mismatched, and a column was left out. |
| HTML report and Markdown sentence | `No row differs outside the 4 rows of drift the baseline accepts.` | Nothing mismatched, and a baseline accepted drift. |

A script that needs "the two datasets are the same" reads `is_complete_match`. `is_perfect_match` is true for each row of the table but the third.

The match rate is one minus `mismatch_ratio`, and the text report prints the two counts behind it, such as `66.67% (1 issue over 3 source rows)`. Rows only in the target count as issues too, so the issues can outnumber the source rows. The rate then reads `0.0`, and the report's sentence says `more than the 3 source rows` in place of a share above 100%. A rate that would round to `100.0` while a row differs reads `99.99`.

With `report_top_columns_limit: 0`, the text report and the Markdown summary keep each count and name no column.

### Run record

The run record ties a verdict to the files it judged, the commit they came from, and the CI run that judged them. Git and GitHub keep who changed a rule and who approved a run. The record's hashes and commit point at those, so a reviewer can check that a report judged what they approve. It also names the two sides that were compared, the primary keys, the engine, and the Python, Polars, and platform that computed the verdict. `veridelta run` writes it under `provenance`:

```json
"provenance": {
  "veridelta_version": "0.45.0",
  "started_at": "2026-10-07T08:50:13Z",
  "finished_at": "2026-10-07T08:50:21Z",
  "source": {"type": "file", "name": "exports/legacy.parquet"},
  "target": {"type": "file", "name": "s3://lake/modern/orders.parquet"},
  "primary_keys": ["order_id"],
  "engine": "local",
  "dialect": null,
  "python_version": "3.12.3",
  "polars_version": "2.2.0",
  "platform": "Linux-6.8.0-x86_64-with-glibc2.39",
  "config_file": {"path": "veridelta.yaml", "sha256": "9f2c...e41a"},
  "baseline_file": null,
  "commit_sha": "abc1234...",
  "working_tree_clean": true,
  "ci_run_url": "https://github.com/acme/orders/actions/runs/123/attempts/1"
}
```

| Field | Description |
| :--- | :--- |
| `veridelta_version` | The Veridelta release that ran. |
| `started_at` | When the run started, in UTC. |
| `finished_at` | When the comparison finished, in UTC, before any report is written. |
| `source`, `target` | Each side's `type`, such as `file`, `delta`, or `snowflake`, and its `name`: the file's path, or the table's URI or name, after any `${NAME}` is expanded. A URL keeps its scheme, host, and path, and loses its query and its login. A warehouse, database, or DuckDB table is named as configured, without its connection, so the same table name on two servers reads the same. `name` is `null` for a `query`, whose text is never recorded. |
| `primary_keys` | The key columns, as the configuration names them. |
| `engine` | `local` for a comparison in Polars, or `pushdown` for one [inside the database or warehouse](pushdown.md). |
| `dialect` | The SQL dialect a pushdown run compiled to: `snowflake`, `databricks`, `bigquery`, `duckdb`, `postgres`, `tsql`, or `redshift`. `null` for a local run. |
| `python_version`, `polars_version` | The Python and Polars releases that ran, such as `3.12.3` and `2.2.0`. A verdict follows Polars' casts, so two runs on different Polars releases can differ. |
| `platform` | The operating system and machine type, as Python's `platform.platform()` names them. It holds no host name. |
| `config_file` | The configuration file's path as given and the SHA-256 of its bytes. `null` for a run of two files and `--key`. |
| `baseline_file` | The `--baseline` file's path and SHA-256, or `null`. |
| `commit_sha` | The commit checked out where the run started, from `git rev-parse HEAD`. With git 2.38 or later, git takes a bare repository only when `GIT_DIR` names it, so a folder of files shaped like one names no commit. Without git, GitHub Actions' `GITHUB_SHA`. `null` outside both. |
| `working_tree_clean` | Whether no tracked file differed from that commit, from `git status`. Untracked files, such as the run's own reports, do not count. `null` when git cannot tell. |
| `ci_run_url` | The GitHub Actions run, built from `GITHUB_SERVER_URL`, `GITHUB_REPOSITORY`, `GITHUB_RUN_ID`, and `GITHUB_RUN_ATTEMPT`. `null` outside GitHub Actions, or when a variable has an unexpected shape. |

The record names the data and does not fingerprint it. A file or a table that changes under one name leaves the same record, so the record cannot prove that two runs read the same rows. A configuration that names its sides through `${NAME}` has one hash for every pair it runs on. `source` and `target` tell those runs apart for a file and for a Delta Lake or Iceberg table, whose path or URI is recorded. They do not for a database, a DuckDB file, or a warehouse: a `${NAME}` in a `uri`, a `database`, or a connection field leaves the same record on staging and on production. Name the environment in the table itself there, such as a `${NAME}` in the schema of `table`, or keep one configuration file for each environment, so the hash differs.

The HTML report lists every field at its foot. The Markdown summary names the hashes, the commit, and the CI run in a line that starts `Run record:`, and the sides, the keys, the engine, and the versions in a line that starts `Compared:`.

[Tracing a verdict](traceability.md) shows how the record joins signed commits, code owner reviews, and attestations. The record holds no user name, and a path stays as it was given, so a relative path names no folder outside the project. A field Veridelta cannot fill stays `null` and never fails the run. To check a hash, run `sha256sum` on the file at the recorded commit:

```bash
git show abc1234:veridelta.yaml | sha256sum
```

`DiffEngine.run_from_configs` takes a record as `provenance`, and sets it on the summary unchanged. `HashedFile`, `ComparedSide`, and `RunProvenance` import from `veridelta.models`.

## Rows

`added` holds the rows found only in the target, and `removed` the rows found only in the source. `changed` holds the rows found in both with at least one difference. Each changed row carries its primary keys and, for every compared column, `{column}_source`, `{column}_target`, and `{column}_is_match`.

`rules_applied` holds a `ColumnRules` for each compared column: the tolerances, whitespace and case settings, cast, date format, time zone, and fuzzy thresholds it ran under, as both engines resolve them. A value map, regex replacements, and null sentinels appear only as counts, since they can hold data or describe its shape. With [`count_forgiven_values`](configuration.md#counting-forgiven-values), a local run also sets each ruled column's `forgiven_count`: the values its rules made match although the original values differ.

`get_mismatches(column)` returns the primary keys and both values for the rows where that column differs. It raises `ConfigError` for a column that was not compared. `to_pandas()` converts `changed` to pandas; it needs pandas and pyarrow, which Veridelta does not install.

### Pushdown results

[Pushdown](pushdown.md) compares in place and never selects values, so its frames hold primary keys only and the result sets `keys_only`. `get_mismatches` then returns every changed key instead of one column's values, and still rejects a column that was not compared.

A run with `pushdown_sample_rows` set also carries `changed_sample`: up to that many changed rows with each compared column's values, laid out like a local run's `changed`. See [Row samples](pushdown.md#row-samples).

## HTML report

![The top of an HTML report from a comparison of 120 orders: a FAILED banner that says 15 rows differ, 12.5% of the 120 source rows, above the threshold of 0%, and 2 columns drift, with a meter under it; a bar of the rows, 108 matched, 10 changed, 2 removed, and 3 added; a columns table where status, compared exactly, mismatches in 6 rows, 60% of the changed rows, with 6 changed to cancelled, and amount, under an absolute tolerance of 0.01, mismatches in 4, 40%, with 4 that rose by 1.00; and tabs for the changed, added, and removed rows, open on the changed rows.](assets/report-light.png#only-light)
![The top of an HTML report from a comparison of 120 orders: a FAILED banner that says 15 rows differ, 12.5% of the 120 source rows, above the threshold of 0%, and 2 columns drift, with a meter under it; a bar of the rows, 108 matched, 10 changed, 2 removed, and 3 added; a columns table where status, compared exactly, mismatches in 6 rows, 60% of the changed rows, with 6 changed to cancelled, and amount, under an absolute tolerance of 0.01, mismatches in 4, 40%, with 4 that rose by 1.00; and tabs for the changed, added, and removed rows, open on the changed rows.](assets/report-dark.png#only-dark)

`write_html` writes the standalone report that `veridelta run` writes with `--html`. It embeds its own styles and script, so it opens offline. It opens on the verdict in words, with a sentence that says how many rows differ, their share of the source rows, and the `threshold` that share was held to, and a meter that draws the two. The title line names when the report was generated and, for a run with a [run record](#run-record), the version, the configuration file, and the commit. The whole record sits at the foot of the page. The rows section draws every key on either side as one bar: the rows that matched, changed, were removed, were accepted by a baseline, and were added, each with a count that links to its rows. The columns table lists each column that drifts or runs under a rule: what it was compared with, such as `exactly`, `absolute tolerance 0.01`, or `value map of 3 entries`, how many changed rows it differs in and their share, and its most common change. With `count_forgiven_values`, it also shows how many values each column's rules forgave. Columns compared exactly that match in every row are counted in one line. Under the table, "What the verdict covers" names every compared column and every column left out, under the reason it was left out, and writes `none` for a reason with no column. The changed, added, and removed rows sit behind tabs, and the rows a [baseline](cli.md#accepting-drift) accepted behind a fourth, by kind, key, and column. Without JavaScript, the sections follow one another. The report follows the system's light or dark theme, and a control in its title line picks one, which the browser remembers.

The changed rows open on their patterns: changes that two or more mismatched values share, such as six statuses that changed to `cancelled`, or four amounts that each rose by `1.00`. With JavaScript, each is a chip that filters the list to it, and without, a sentence that names its first keys. Patterns come from the values the report lists, so a capped list says so. Under them, the mismatched values follow, one row per value that differs: the primary keys, the column, the source and target values as compared after the rules, and the difference. A difference is target minus source for numbers, as decimals of the values shown, and for dates and times. Filters by column and by text in the key narrow the list, and a filtered view's address carries them in its fragment, such as `report.html#column=amount`, so a link opens the same view. `--html-max-rows` caps the values listed, and the report says when it stops short. The changed rows side by side sit in a disclosure under the list, which opens without JavaScript: one row per changed row, both values in each cell that differs, and the columns that differ named last. A value a rule made match, such as `10.0` and `10.004` within a tolerance, shows both values with no mismatch sign. A pushdown run lists the values of its sample, and without one, its keys. Every row it shows is in the page itself, and the script splits long tables into pages of 25 rows. `max_rows` caps every table, as `--html-max-rows` does:

```python
from veridelta.report import write_html, write_markdown

write_html(result, "reports/nightly.html", max_rows=1000)
write_markdown(result, "reports/summary.md")
```

## Markdown summary

`write_markdown` writes the short summary that CI posts to a job summary or a pull request, and `render_markdown` returns it as text. It holds the verdict, the report's sentence on how many rows differ against the `threshold`, a table of counts, a line naming the [run record](#run-record)'s hashes, commit, and CI run, a line naming its sides, primary keys, engine, and versions, the columns [compared and left out](#what-a-verdict-covers), and the drifting columns, up to `report_top_columns_limit`. Each list of columns names its first 20 and counts the rest. Column names are written as code, so a name from the data cannot break the table or the page it lands on. A control character in a name, such as an escape sequence, is written as its escape, such as `\x1b`, since a CI job can print the summary to its log, where a terminal would act on it.

The summary ends with the same counts as JSON, inside an HTML comment that GitHub and GitLab hide from readers. Its first line names the [run schema](schema/run.schema.json) the JSON follows:

```text
<!-- veridelta-summary https://veridelta.github.io/veridelta/schema/run.schema.json
{"total_rows_source":3,"total_rows_target":3,"added_count":1,"removed_count":1,"changed_count":1,"column_mismatches":{"status":1},"is_match":false,...}
-->
```

The JSON is what `veridelta run --json` prints, with three exceptions. `column_mismatches` holds only the columns the drift table lists. It and the four lists of column names are left out when `report_top_columns_limit` is `0`. The four lists are also left out when they would take more than 20,000 bytes, so a wide table cannot push a comment past GitHub's limit. A column name's `<`, `>`, and `&` are written as the JSON escapes `\u003c`, `\u003e`, and `\u0026`, so a name cannot close the comment, and a JSON parser reads them back as the same name. A script, or an agent that reads a pull request comment through the API, parses the line after the marker:

```python
import json
import re

found = re.search(r"^<!-- veridelta-summary \S+\n(.+)$", body, re.MULTILINE)
summary = json.loads(found.group(1))
```

The summary lists no values unless asked. With `max_rows` above 0, or `--markdown-max-rows` on the command line, a "Changed values" table follows the drift table. It has one row per differing value: the primary keys, the column, and the source and target values, lowest keys first. From Python:

```python
from veridelta.report import write_markdown

write_markdown(result, "summary.md", max_rows=20)
```

Each value is written as code. Text is quoted, so a trailing space or an empty string shows, and NULL reads as _null_. A value longer than 60 characters is cut and ends in `...`. The table stops at `max_rows` values, or earlier if the summary, its JSON comment included, would exceed 60,000 bytes. That keeps a pull request comment under GitHub's limit. When the table leaves values out, a last line says how many it showed. A pushdown run lists the values of its [row sample](pushdown.md#row-samples), so it needs `pushdown_sample_rows` too.

CI posts the summary where more people may read it than may read the data. Ask for values only where every reader of the job summary and the pull request may see them.

## OpenTelemetry metrics

`veridelta run --otel otel-metrics.json` writes the run's metrics to a file, and `--otel-send` sends them to an OTLP/HTTP endpoint. Either reaches an observability backend, such as Datadog or Grafana, through an OpenTelemetry Collector or the backend's own OTLP intake. Neither needs an OpenTelemetry package. From Python:

```python
from veridelta import DiffEngine, load_config
from veridelta.telemetry import send_otlp_metrics, write_otlp_metrics

diff, source, target = load_config("veridelta.yaml")
result = DiffEngine.run_from_configs(diff, source, target)
write_otlp_metrics(
    result, "reports/otel-metrics.json", config_path="veridelta.yaml", source=source, target=target
)
send_otlp_metrics(result, config_path="veridelta.yaml", source=source, target=target)
```

Every metric is a gauge stamped with the time of the run's export, so each run adds one point to each series:

| Metric | Unit | Attributes | Value |
| :--- | :--- | :--- | :--- |
| `veridelta.dataset.rows` | `{row}` | `veridelta.side`: `source` or `target` | Rows in each dataset. |
| `veridelta.diff.rows` | `{row}` | `veridelta.diff.kind`: `added`, `removed`, or `changed` | Rows only in the target, only in the source, or in both with a value that differs. |
| `veridelta.column.mismatched_rows` | `{row}` | `veridelta.column.name` | Changed rows whose value in that column differs. Every compared column reports, so a column that stops drifting reads `0` instead of disappearing. |
| `veridelta.diff.mismatch_ratio` | `1` | | Added, removed, and changed rows over the source rows, as `mismatch_ratio` is. |
| `veridelta.diff.match` | | | `1` when the run matched within `threshold`, `0` when it drifted. It has no unit, since a backend such as Prometheus reads a unit of `1` as a ratio. |

Resource attributes say which comparison ran:

- `service.name`, which is `veridelta` unless the environment renames it, and `service.version`;
- `veridelta.config.path`, the configuration file;
- `veridelta.source.type` and `veridelta.target.type`, such as `file` or `snowflake`;
- `veridelta.source.name` and `veridelta.target.name`: the table, or the file or lakehouse path.

A URL keeps only its scheme, host, and path, so a token in its user part or a signature in its query never leaves the run. A URL with an `@` after its host has no name, since that `@` can end a password holding an unencoded `/`, `?`, or `#`. An Azure `abfss://container@account` path keeps its container, which sits where a user would. A database `query` source has no name.

Like the Markdown summary by default, the export holds counts and column names, never row values, connection URIs, credentials, or SQL. A run that fails before it has a result writes no file and sends nothing.

The file is one line of JSON in OTLP's JSON encoding, as the [OpenTelemetry file exporter format](https://github.com/open-telemetry/opentelemetry-specification/blob/main/specification/protocol/file-exporter.md) specifies. The Collector's OTLP JSON file receiver, in its contrib distribution, can read it. The same line is the body `--otel-send` posts.

### Sending to an endpoint

`--otel-send` posts the export to an OTLP/HTTP endpoint, such as a Collector or a vendor's OTLP intake. The standard OpenTelemetry variables configure it:

| Variable | Default | Meaning |
| :--- | :--- | :--- |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | `http://localhost:4318` | Base URL. `/v1/metrics` is added to its path. |
| `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` | | Full URL, used as written in place of the base URL. |
| `OTEL_EXPORTER_OTLP_HEADERS` | | Request headers, such as an API key, as comma-separated `key=value` items. |
| `OTEL_EXPORTER_OTLP_TIMEOUT` | `10000` | Milliseconds to wait for the endpoint. |
| `OTEL_EXPORTER_OTLP_PROTOCOL` | `http/json` | The protocol. Only `http/json` is supported. |

`HEADERS`, `TIMEOUT`, and `PROTOCOL` also have a metrics form, such as `OTEL_EXPORTER_OTLP_METRICS_HEADERS`. The metrics form wins over the general one, as it does in the OpenTelemetry SDKs.

Header keys and values are percent-encoded, as in `OTEL_RESOURCE_ATTRIBUTES`, so `Bearer <token>` is written `Bearer%20<token>`. No header value appears in a log line or an error, and neither does the endpoint's query. An endpoint with a user name, a password, or any other `@` fails the run, since credentials go in headers; write a literal `@` as `%40`. An endpoint must percent-encode a space, a control character, or a character outside ASCII. Veridelta refuses one written as is, and the error names the variable, not its value. The send follows no redirect, so a header never reaches a second host. Over HTTPS, the endpoint's certificate is checked against the system's trust store.

The send is one attempt, with no retry. When it fails, such as on an unreachable endpoint, an HTTP error, or the timeout, the run exits `3` after writing its files. Under `--json`, stdout then holds the error object instead of the summary. An unusable variable, or a protocol other than `http/json`, fails the run the same way before anything is sent.

`--otel` and `--otel-send` together write and send the same export.

### Attributes from the environment

The standard OpenTelemetry variables add resource attributes, so a run can carry its environment or its team:

- `OTEL_RESOURCE_ATTRIBUTES` holds comma-separated `key=value` items, such as `deployment.environment=prod,team=data`. Percent-encode a comma, an equals sign, or a percent sign inside a key or value.
- `OTEL_SERVICE_NAME` replaces `service.name`. It wins over a `service.name` in `OTEL_RESOURCE_ATTRIBUTES`, as the OpenTelemetry specification requires.

When the environment sets a key that Veridelta also sets, Veridelta's value wins, except for `service.name`. The instrumentation scope stays `veridelta`. The values are exported as written, so keep secrets out of them.

A malformed `OTEL_RESOURCE_ATTRIBUTES`, such as an item without `=` or a `%` that starts no valid escape, is ignored whole, as the specification recommends. The `veridelta.telemetry` logger then warns without repeating the value. On the command line, `--verbose` prints that warning. Without it, the variable is dropped silently.

## Artifacts

With `output_path` set, a run writes the differing rows to that directory as `added_rows`, `removed_rows`, and `changed_rows`, in the `output_format`. An empty set writes no file. Each file is written to a new file in that directory, then moved onto its name. A link already at that name is replaced, never written through, and a failed write leaves the earlier file as it was. Pushdown writes primary keys only, under other names; see [Differences from a local run](pushdown.md#differences-from-a-local-run).

`output_format` is `parquet` (the default), `csv`, `json`, `ndjson`, or `arrow`. CSV and JSON have no type for bytes, so `csv`, `json`, and `ndjson` write a binary column, such as a MySQL `BIT`, as hexadecimal text, and refuse a column that nests binary values in a list or a struct. Excel is not offered, because writing a workbook needs a second dependency that a discrepancy file does not justify. Neither is Avro: the Polars writer cannot store several types a discrepancy frame can hold, such as `Int8`, unsigned integers, nanosecond or timezone-aware timestamps, and all-NULL columns.
