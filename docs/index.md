# Veridelta

Veridelta compares two datasets on their primary keys and reports every row that differs under the rules you declare. Nothing is forgiven unless a rule says so, and the exit code tells CI whether the datasets match. Use it to verify a migration, a pipeline change, or a model's new evaluation run, on a laptop, in CI, or inside a warehouse.

<video controls muted playsinline preload="none" poster="assets/ad-poster.jpg" width="100%" aria-describedby="ad-description">
  <source src="assets/ad.mp4" type="video/mp4">
  <a href="assets/ad.mp4">Download the 25-second ad</a>.
</video>

<p id="ad-description">The 25-second ad, with music and no voice: "Your migration is done. Does the data match?" over two tables, Before and After. They glide together, and their rows pair up by key. Five pairs that differ glow orange. "Your rules forgive the noise": with a tolerance and a case rule, four of them settle. "The real bug fails CI": one cell still glows, and CI shows exit code 1. "Fix it, and CI passes": the cell turns blue and CI shows exit code 0. It ends on the Veridelta logo, pip install veridelta, and the docs address. Music: Sascha Ende, ende.app, under CC BY 4.0.</p>

![A terminal prints a five-line veridelta.yaml and two three-row CSV files, validates the configuration, runs the comparison, shows one added, one removed, and one changed row, and prints the exit code for CI, 1, beside what 0, 1, and 3 mean.](assets/demo.gif)

[Watch the 60-second demo](https://github.com/Veridelta/veridelta-media/releases/latest): a pipeline rewrite must match one to one, every row differs, and only the real bug fails CI.

Files, lakehouse tables, databases, and DuckDB files are read and compared on [Polars](https://pola.rs/). Two tables in one warehouse are compared inside it, as are two Postgres, SQL Server, Redshift, or DuckDB tables that set `pushdown`. That SQL has not yet run against a live Snowflake, Databricks, BigQuery, Redshift, or Synapse service, and Oracle and object storage are tested without a live service, as [Sources](sources.md#what-the-tests-read) says. Only counts and keys come back, unless [`pushdown_sample_rows`](pushdown.md#row-samples) asks for a sample of the changed rows.

## Status

Veridelta is in alpha, so a minor version can still change the configuration or the Python API. Its tests run on generated data, including a suite that seeds known drift into two datasets and checks that each run reports exactly that drift, in a local run and in pushdown. Nobody but its maintainer is known to have run it yet. Its pushdown SQL has run in DuckDB, Postgres 16, SQL Server 2022, and a live MotherDuck account, but not yet in the other cloud warehouses, as [Pushdown](pushdown.md) says. If you try one, [open an issue](https://github.com/Veridelta/veridelta/issues/new/choose).

## Install

Veridelta needs Python 3.11 or later. On Python 3.10, pip installs release 0.11.1, the last one that ran there, with no warning, and these pages do not describe it. Install with pip, or run one comparison with uvx, which installs nothing:

```bash
pip install veridelta                             # in a uv project: uv add veridelta
pip install 'veridelta[snowflake]'                # extras: snowflake, databricks, bigquery, delta, iceberg, database, duckdb, excel, fuzzy, mcp, all
uvx veridelta run before.csv after.csv --key id   # one run, with nothing installed
```

## Quick start

The smallest configuration names the two files and the keys that pair their rows. The suffix of each path says what format it is. The recording above runs this file on two three-row files:

```yaml
# veridelta.yaml
primary_keys: [id]
source:
  path: legacy.csv
target:
  path: modern.csv
```

`validate` checks the file without reading any rows, and `run` compares the two files. `run` exits 0 when they match, 1 when rows differ, and 3 when the run could not finish. [Command line](cli.md) lists every code and flag:

```bash
veridelta validate -c veridelta.yaml
veridelta run -c veridelta.yaml
```

Two files that need no rules need no configuration file either. Name them and the key that pairs their rows, and each format still follows its suffix:

```bash
veridelta run legacy.csv modern.csv --key id
```

The two files must hold the same columns. A column in one file only stops the run, and the error names the column and [the ways to go on](configuration.md#schema-mode).

[Configuration](configuration.md) lists every setting, and [Rules](rules.md) says what counts as a match, column by column.

## Where to start

The tutorials build a comparison step by step. Each one links to Google Colab in its first paragraph, and its first cell installs Veridelta:

1. [Core concepts](examples/01_core_concepts.ipynb): the Python API, `DiffResult`, and rules.
2. [YAML and CLI](examples/02_yaml_and_cli.ipynb): a configuration file, `--json`, and artifacts.
3. [Advanced rules](examples/03_advanced_rules.ipynb): resolving drift in real data.
4. [HTML reports](examples/04_html_reports.ipynb): a report to hand to reviewers.
5. [Validate and CI](examples/05_validate_and_ci.ipynb): a database source, `veridelta validate`, and the GitHub Action.
6. [Model evaluation runs](examples/06_model_evaluation_runs.ipynb): two runs of a model's evaluation, compared on the example ID, with a tolerance on scores and fuzzy matching on answers.

A how-to guide solves one task from start to end:

- [From drift to rules](how-to/from-drift-to-rules.ipynb): turn a failing first run into rules you review, and accept a change made on purpose.
- [Troubleshooting](how-to/troubleshooting.md): what a failed or surprising run means, and the change that fixes it.

The user guide is the reference:

- [Command line](cli.md): commands, flags, and exit codes.
- [Configuration](configuration.md): the file, its settings, and environment variables.
- [Rules](rules.md): what counts as a match, column by column.
- [Results](results.md): the summary, reports, metrics, and files a run produces.
- [Sources](sources.md): files, lakehouse tables, databases, DuckDB, and warehouses.
- [CI integrations](ci.md): the GitHub Action and the GitLab CI template.
- [Pushdown](pushdown.md): comparing two tables inside the warehouse that stores them.
- [AI agents](agents.md): running Veridelta from an agent, through the command line or the MCP server.

[Compared with other tools](compared.md) sets Veridelta beside datacompy, reladiff, dbt `audit_helper`, and Great Expectations.

## How it works

```mermaid
flowchart LR
  subgraph sources [Sources]
    files[Files]
    lakehouse[Delta Iceberg]
    databases[Postgres SQL Server Redshift MySQL SQLite]
    duckdb[DuckDB MotherDuck]
    warehouse[Snowflake Databricks BigQuery]
  end
  files --> loader[LoaderFactory]
  lakehouse --> loader
  databases --> loader
  duckdb --> loader
  warehouse --> compiler[SQLPushdownCompiler]
  databases -. pushdown .-> compiler
  duckdb -. pushdown .-> compiler
  loader --> engine["DiffEngine"]
  engine --> result[DiffResult]
  compiler --> warehouseSql[Warehouse SQL]
  warehouseSql --> result
  result --> artifacts[Artifacts]
  result --> reports["HTML JSON"]
  result --> exitCode[Exit code]
```

File, lakehouse, database, and DuckDB sources load through `LoaderFactory` into a local `DiffEngine` run. A pair of tables in one warehouse, or two Postgres, SQL Server, Redshift, or DuckDB tables that set `pushdown`, compiles to SQL and runs in place. Both paths return a `DiffResult`.
