<h1 align="center">
  <img src="https://veridelta.github.io/veridelta/assets/veridelta-symbol.png" alt="" height="72" align="middle">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://veridelta.github.io/veridelta/assets/veridelta-wordmark-dark.png">
    <img src="https://veridelta.github.io/veridelta/assets/veridelta-wordmark.png" alt="Veridelta" height="44" align="middle">
  </picture>
</h1>

[![CI Pipeline](https://github.com/veridelta/veridelta/actions/workflows/ci.yml/badge.svg)](https://github.com/veridelta/veridelta/actions)
[![codecov](https://codecov.io/gh/veridelta/veridelta/graph/badge.svg)](https://codecov.io/gh/veridelta/veridelta)
[![PyPI version](https://img.shields.io/pypi/v/veridelta)](https://pypi.org/project/veridelta/)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)

Veridelta compares two datasets on their primary keys and reports every row that differs under the rules you declare. Nothing is forgiven unless a rule says so, and the exit code tells CI whether the datasets match. Use it to verify a migration, a pipeline change, or a model's new evaluation run, on a laptop, in CI, or inside a warehouse.

[![The 25-second ad's first frame: "Your migration is done. Does the data match?" over two tables, Before and After. Play it on the documentation home.](https://veridelta.github.io/veridelta/assets/ad-poster.jpg)](https://veridelta.github.io/veridelta/)

![A terminal prints a five-line veridelta.yaml and two three-row CSV files, validates the configuration, runs the comparison, shows one added, one removed, and one changed row, and prints the exit code for CI, 1, beside what 0, 1, and 3 mean.](https://veridelta.github.io/veridelta/assets/demo.gif)

[Watch the 60-second demo](https://github.com/Veridelta/veridelta-media/releases/latest): a pipeline rewrite must match one to one, every row differs, and only the real bug fails CI.

It runs on [Polars](https://pola.rs/). Read the [documentation](https://veridelta.github.io/veridelta/).

## Features

- **Declared rules.** Tolerances, null sentinels, regular expressions, value maps, date parsing, casts, and fuzzy text matching apply in nine fixed stages. Nothing is forgiven unless a rule says so, and `strict_types` fails a column whose type drifts. [What rules cannot do](https://veridelta.github.io/veridelta/rules/#what-rules-cannot-do) lists the checks they leave out, such as arithmetic and comparing two columns.
- **Comparison inside the warehouse.** Two tables in one Snowflake, Databricks, or BigQuery warehouse are compared where they are stored, as are two Postgres, SQL Server, Redshift, or DuckDB tables that set `pushdown`. The rules compile to SQL, and only counts and keys come back. The SQL has not yet run against a live Snowflake, Databricks, BigQuery, Redshift, or Synapse service. [Pushdown](https://veridelta.github.io/veridelta/pushdown/) lists the exceptions and the services the SQL has run in.
- **Many sources.** CSV, Parquet, JSON, NDJSON, Arrow, Avro, and Excel files, Delta Lake and Iceberg tables, DuckDB files and MotherDuck databases, and Postgres, MySQL, SQL Server, Oracle, SQLite, and other databases. Oracle, and reads from object storage such as `s3://`, are tested without a live service. Files and tables are scanned lazily where Polars can, and the comparison joins them in memory.
- **Built for CI.** Exit codes, a JSON summary, a standalone HTML report, a Markdown summary for pull requests, OpenTelemetry metrics, and files of the rows that differ. A GitHub Action posts the summary on each pull request, and a GitLab CI template on each merge request when it has a token.
- **Checks before a run.** `veridelta validate` reports what would stop a run without reading any rows, and a JSON Schema gives editors completion for configuration files.
- **For AI agents.** An agent runs the same checks and comparisons through the command line, or through `veridelta mcp`, a Model Context Protocol server that reads files only from the folders you name. The server is experimental, outside any stability promise, and its [threat model](https://veridelta.github.io/veridelta/agents/#threat-model) says what it protects. [AI agents](https://veridelta.github.io/veridelta/agents/) gives the steps.

## Status

Veridelta is in alpha, so a minor version can still change the configuration or the Python API. Its tests run on generated data, including a suite that seeds known drift into two datasets and checks that each run reports exactly that drift, in a local run and in pushdown. Nobody but its maintainer is known to have run it yet. Its pushdown SQL has run in DuckDB, Postgres 16, SQL Server 2022, and a live MotherDuck account, but not yet in the other cloud warehouses, as [Pushdown](https://veridelta.github.io/veridelta/pushdown/) says. If you try one, [open an issue](https://github.com/Veridelta/veridelta/issues/new/choose).

## Install

Veridelta needs Python 3.11 or later. On Python 3.10, pip installs release 0.11.1, the last one that ran there, with no warning, and these pages do not describe it. Install with pip, or run one comparison with uvx, which installs nothing:

```bash
pip install veridelta                             # in a uv project: uv add veridelta
pip install 'veridelta[snowflake]'                # extras: snowflake, databricks, bigquery, delta, iceberg, database, duckdb, excel, fuzzy, mcp, all
uvx veridelta run before.csv after.csv --key id   # one run, with nothing installed
```

## Quick start

The smallest configuration names the two files and the keys that pair their rows. The suffix of each path says what format it is:

```yaml
# veridelta.yaml
primary_keys: [id]
source:
  path: legacy.csv
target:
  path: modern.csv
```

The recording above runs this file on two three-row files. `validate` checks the file without reading any rows, and `run` compares the two files. It exits 0 when they match, 1 when rows differ, and 3 when the run could not finish:

```bash
veridelta validate -c veridelta.yaml
veridelta run -c veridelta.yaml
```

Two files that need no rules need no configuration file either. Name them and the key that pairs their rows, and each format still follows its suffix:

```bash
veridelta run legacy.csv modern.csv --key id
```

The two files must hold the same columns. A column in one file only stops the run, and the error names the column and [the ways to go on](https://veridelta.github.io/veridelta/configuration/#schema-mode).

Rules say what counts as a match, column by column. This file forgives one percent on a total and compares phone numbers on their digits alone:

```yaml
primary_keys: ["transaction_id"]
source:
  path: "legacy.parquet"
target:
  path: "modern.parquet"
rules:
  - column_names: ["grand_total"]
    relative_tolerance: 0.01
  - column_names: ["contact_number"]
    regex_replace: {"[^0-9]": ""}
```

In Python, `DiffEngine` compares two `LazyFrame`s with the same settings a file holds. It compares the frames as they are typed, so pass a CSV or JSON Lines file as a `SourceConfig` to `DiffEngine.run_from_configs`, which [types it by every value](https://veridelta.github.io/veridelta/sources/#how-csv-types-are-read), where `pl.scan_csv` reads `00123` as `123`:

```python
import polars as pl
from veridelta import DiffConfig, DiffEngine, DiffRule

result = DiffEngine(
    DiffConfig(
        primary_keys=["user_id"],
        rules=[DiffRule(pattern="^AMT_.*", absolute_tolerance=0.05)],
    ),
    pl.scan_parquet("legacy.parquet"),
    pl.scan_parquet("modern.parquet"),
).run()

if not result.summary.is_match:
    raise SystemExit(f"{result.summary.changed_count} rows differ")
```

## Documentation

- [Tutorials](https://veridelta.github.io/veridelta/examples/01_core_concepts/): six notebooks, from a first comparison in Python to a CI pipeline.
- [How-to guides](https://veridelta.github.io/veridelta/how-to/from-drift-to-rules/): one task each, such as turning a failing first run into rules.
- [User guide](https://veridelta.github.io/veridelta/cli/): the command line, configuration, rules, results, sources, pushdown, and AI agents.
- [CI integrations](https://veridelta.github.io/veridelta/ci/): the GitHub Action and the GitLab CI template.
- [API reference](https://veridelta.github.io/veridelta/api/): the public Python interface.
- [Upgrading](https://veridelta.github.io/veridelta/upgrading/): what to change when a release breaks something.
- [Roadmap](https://veridelta.github.io/veridelta/roadmap/): work that is not built yet.

## Accessibility

[ACCESSIBILITY.md](https://github.com/Veridelta/veridelta/blob/main/ACCESSIBILITY.md) states what Veridelta aims for, the barriers known today, and how to report one.

## Contributing

See [CONTRIBUTING.md](https://github.com/Veridelta/veridelta/blob/main/CONTRIBUTING.md) for the development setup and the checks a change must pass.

## License

Apache 2.0.
