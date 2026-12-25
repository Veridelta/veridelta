# Sources

A source block describes one side of a comparison: a file, a lakehouse table, a database or DuckDB table or query, or a warehouse table. Its `type` selects the connector, and a block without a `type` is a file.

## Connection fields

Each connector accepts the fields below and rejects any other key:

| `type` | Required | Optional |
| :--- | :--- | :--- |
| `file` (default) | `path` | `format` (from the suffix, else `csv`), `options` |
| `snowflake` | `table`, `account`, `user`, `warehouse`, `database`, `schema_name` | `password`, `private_key_path`, `private_key_passphrase`, `role` |
| `databricks` | `table`, `server_hostname`, `http_path` | `access_token`, `catalog`, `schema_name` |
| `bigquery` | `table`, `project` | `dataset`, `location`, `credentials_path`, `maximum_bytes_billed` |
| `delta` | `table_uri` | `version`, `storage_options` |
| `iceberg` | `table_uri` | `snapshot_id`, `storage_options` |
| `database` | `uri`, and exactly one of `table` or `query` | `password`, `pushdown`, `partition_on`, `partitions` |
| `duckdb` | `database`, and exactly one of `table` or `query` | `motherduck_token`, `pushdown` |

`version` and `snapshot_id` must be non-negative integers, and `maximum_bytes_billed` a positive one. A quoted number is rejected, not converted, because each value goes straight to a scan or a job. Warehouse, lakehouse, database, and DuckDB blocks cannot be changed once loaded.

## Extras

The core package reads files. Every other connector, and Excel files, needs an optional extra:

```bash
pip install 'veridelta[snowflake]'
pip install 'veridelta[databricks]'
pip install 'veridelta[bigquery]'
pip install 'veridelta[delta]'
pip install 'veridelta[iceberg]'
pip install 'veridelta[database]'
pip install 'veridelta[duckdb]'
pip install 'veridelta[excel]'
pip install 'veridelta[all]'
```

In a uv project, `uv add` takes the same name, as in `uv add 'veridelta[snowflake]'`. Each extra installed alone brings everything its reader imports, PyArrow included.

## What the tests read

Each connector is tested, but not each against the service it reads. This table says what CI connects to, from `tests/integration/` and the CI workflow:

| Source | What the tests read |
| :--- | :--- |
| Files in the seven formats, and Delta Lake and Iceberg tables | Files and tables in a local folder, on every run. |
| A file or a lakehouse table in object storage, such as `s3://`, `gs://`, or `abfss://` | No live or emulated store. The tests check the settings Veridelta passes to the reader, so `storage_options` are tested without a live service. |
| SQLite and DuckDB files | Real files, on every run. |
| Postgres, MySQL, MariaDB, ClickHouse, and SQL Server | Live servers in CI: Postgres 16, MySQL 8.4, MariaDB 11.4, ClickHouse 26.8, and SQL Server 2022. |
| Oracle, and any other scheme ConnectorX reads | No live server. Oracle is tested without a live service. |
| MotherDuck | A live account, by hand, as [MotherDuck](#motherduck) says. |
| Snowflake, Databricks, BigQuery, and Redshift | Not yet run against a live service. Their connectors are tested on mock drivers. Their SQL is held to golden files as text, and no test executes it. |
| Azure SQL and Synapse | Not yet run against a live service. They take the SQL that runs in SQL Server 2022. |

If you run one of the untested sources, [open an issue](https://github.com/Veridelta/veridelta/issues/new/choose) with what you saw, whether it worked or not.

## Files

A file source reads `path` in one of these formats: `csv`, `parquet`, `json`, `ndjson`, `arrow`, `avro`, or `excel`. Any other `format` is rejected when the configuration loads. When `format` is absent, the file's suffix decides it, in any case and before any `?` in the path. The suffixes are `.csv`; `.parquet` or `.pq`; `.json`; `.ndjson` or `.jsonl`; `.arrow`, `.ipc`, or `.feather`; `.avro`; and `.xlsx` or `.xls`. A suffix not in that list, or none, reads as `csv`. A `format` you write always wins. A file read as the wrong format seldom holds the primary keys, and the error that stops the run names the file, the format it was read as, and the columns it found. When `format` is not one of these, or the file fails to read under it, the error also names the format the suffix names, if it names one.

`options` go to the matching Polars reader. `{"separator": ";"}` reaches `scan_csv`, and `{"sheet_name": "Q3"}` reaches `read_excel`.

Most formats are scanned lazily, so no row is read before the comparison runs. The comparison then joins the two sides in memory, so the memory a run needs grows with the rows on each side. A pair too large for the machine ends when the operating system stops the process, with no message from Veridelta. For such a pair of Parquet files, see [Files larger than memory](pushdown.md#files-larger-than-memory). Three formats are read whole into memory when the run starts, because Polars has no lazy reader for them:

- `json`: a JSON document is one array, which cannot be parsed in parts. Prefer `ndjson` for anything large.
- `excel`: a spreadsheet is a random-access container. Reading one needs the `excel` extra.
- `avro`: Polars reads Avro eagerly.

Avro columns keep the types in the file's schema. Its `options` take `columns` and `n_rows`. The Avro reader takes a local path only; copy a file from object storage, such as `s3://`, before reading it.

Veridelta reads each file's schema before the comparison starts. So a missing file, a pattern that matches none, or a file that cannot be read fails at once, with a `ConnectorError` that names it.

The error for a missing local file also names the data files in its folder, up to ten, so a misspelled name shows its fix. A cloud path's bucket is not listed.

## Lakehouse tables

A Delta Lake or Iceberg table is scanned lazily, as a Polars `LazyFrame`. Install the `delta` or `iceberg` extra. The `iceberg` extra brings `polars-iceberg`, the plugin Polars 2.1 and later plan an Iceberg scan with; without it, Polars plans the scan with PyIceberg, more slowly, and warns on each one. This pair compares version 12 of a Delta table with one snapshot of an Iceberg table:

```yaml
source:
  type: delta
  table_uri: s3://lake/legacy_events
  version: 12
  storage_options:
    AWS_REGION: us-east-1

target:
  type: iceberg
  table_uri: s3://lake/iceberg/modern_events
  snapshot_id: 883142
  storage_options:
    s3.region: us-east-1

primary_keys: ["event_id"]
```

`storage_options` is a map of strings, such as credentials, the region, and other object store settings. The two table formats name their keys differently:

- A Delta Lake table takes the names deltalake reads, such as `AWS_REGION`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and `AWS_ENDPOINT_URL`.
- An Iceberg table takes PyIceberg's names, such as `s3.region`, `s3.access-key-id`, `s3.secret-access-key`, `s3.session-token`, and `s3.endpoint`, or `adls.account-name` and `adls.account-key` in Azure.

PyIceberg reads an Iceberg table's metadata with its own names alone, and ignores any other key without a message. So an Iceberg source that sets `AWS_ENDPOINT_URL` or `AWS_ACCESS_KEY_ID` reads its metadata from the default AWS endpoint, with whatever credentials the machine holds. Polars, which reads the data files, reads PyIceberg's names for the endpoint, the keys, the session token, and the region too, so those names serve both. Neither vocabulary has run against a live or emulated store, as [What the tests read](#what-the-tests-read) says.

An Iceberg `storage_options` key that starts with `py-` or ends with `impl`, such as `py-io-impl` or `s3.retry-strategy-impl`, is refused, since PyIceberg imports the class it names.

An Iceberg `table_uri` is the path or URI of the table's metadata file, or of the table's folder, where `metadata/version-hint.text` names the current metadata file. A catalog identifier, such as `sales.orders`, is refused. Veridelta reads the metadata file itself, with `storage_options` alone, so the table's own properties never choose how its files are read. A property in them that starts with `py-` or ends with `impl` is dropped.

The scan reads the table's transaction log or metadata when it opens. So a missing table, version, or snapshot fails before the comparison starts, with the table's URI in the error. Checking an Iceberg `snapshot_id` reads one row.

## Databases

A `database` source reads a table, or the result of a query, from an operational database through [ConnectorX](https://github.com/sfu-db/connector-x). Install the `database` extra. The rows are compared locally. A database pairs with any source but a warehouse, and `crosswalk` reads it too. This pair compares a Postgres table with the result of a MySQL query:

```yaml
source:
  type: database
  uri: postgresql://analyst@legacy-db.internal:5432/sales
  password: ${LEGACY_DB_PASSWORD}
  table: public.orders

target:
  type: database
  uri: mysql://analyst@modern-db.internal:3306/sales
  password: ${MODERN_DB_PASSWORD}
  query: SELECT order_id, total, status FROM orders WHERE placed >= '2024-01-01'

primary_keys: ["order_id"]
```

Two Postgres, SQL Server, or Redshift tables on one server can instead be compared inside the database; see [Postgres](pushdown.md#postgres), [SQL Server, Azure SQL, and Synapse](pushdown.md#sql-server-azure-sql-and-synapse), and [Redshift](pushdown.md#redshift).

### Connection string

`uri` is a ConnectorX connection string, such as one that starts with `postgresql://` or `postgres://`, `mysql://` (MariaDB too), `mssql://`, `oracle://`, `redshift://`, `clickhouse://`, or `sqlite://`. Oracle and Redshift are tested without a live server, as [What the tests read](#what-the-tests-read) says.

A SQLite URI is followed by a file path, as in `sqlite:///srv/data/legacy.db`, or `sqlite://C:/data/legacy.db` on Windows. The path must name an existing file. Veridelta refuses a missing one, which ConnectorX would otherwise create as an empty database. A relative path is read from the working directory. The whole path is a file name: `~` is not expanded, and text such as `file:` or `?mode=ro` is read as part of the name, not as a SQLite URI. Veridelta follows the links in the path before it opens the file, so a `..` after a link climbs from the folder the link leads to, as the operating system reads the path. On Windows, it opens a path on another machine, such as `sqlite:////host/share/x.db`, as written, and `veridelta mcp` refuses one. Write the scheme as `sqlite` alone: ConnectorX also reads a scheme such as `sqlite+pysqlite` as SQLite, and Veridelta refuses it.

A ClickHouse URI is read over ClickHouse's HTTP interface, as in `clickhouse://analyst@ch.internal:8123/sales`, and the port defaults to 8123. `?protocol=https` reads over HTTPS. ConnectorX sends a ClickHouse password as its URI holds it, without decoding it. So Veridelta writes the password into the URI as written: the `password` setting, or the URI's own password decoded. A ClickHouse password can hold letters, digits, and the characters `! $ % & ' ( ) * + , . _ ~ -`. ConnectorX would send any other character, such as `@`, `/`, `=`, a space, or a letter outside ASCII, percent-encoded, which ClickHouse refuses. So Veridelta refuses such a password with a configuration error before it connects. Give the reading user a password of those characters only.

A SQL Server URI takes connection options as parameters. `?encrypt=true` requires TLS for the whole connection. A server with a self-signed certificate, such as a development container, also needs `trust_server_certificate=true`, which accepts the certificate without checking it.

### Table or query

Set exactly one of `table` and `query`:

- `table` is one to three identifier segments, such as `public.orders`. Each segment is quoted for its database: double quotes for Postgres, Redshift, Oracle, and SQLite, backticks for MySQL and ClickHouse, and brackets for SQL Server. Quoting keeps case: write names as they are stored. Any other scheme needs `query`.
- `query` is sent to the database as written. Veridelta cannot tell a read from a write: connect with a role that can only read. A `query` is expanded like any other `source` string. Write a literal `${` in it as `$${`.

### Password

`password` is percent-encoded into the URI. It can contain `@`, `:`, `/`, or any other character, and needs a user name in `uri`.

A password written into `uri` itself must already be percent-encoded, which an expanded `${VAR}` is not. Setting both fails when the file loads. A `uri` with an `@` after its host fails when the file loads too: an unencoded `/`, `?`, or `#` in a password puts it there, where the password cannot be masked. Logs and errors print the URI without its query. Where a driver's message repeats a parameter named like a credential, such as `?password=`, its value is masked. Set the password in `password`, not in `uri`.

### Reading and types

The rows are read into memory once, before the comparison starts, because Polars has no lazy database reader. Select columns and filter rows in `query` instead of reading a whole table.

Column types come from the database driver. For SQLite, that means the declared types:

| Declared type | Polars type |
| :--- | :--- |
| `INTEGER` | `Int64` |
| `REAL` | `Float64` |
| `TEXT` | `String` |
| `DATE` | `Date` |
| `DATETIME` | `Datetime` |
| `BOOLEAN` | `Boolean` |
| `NUMERIC` | `Float64` |

A SQLite column declared without a type cannot be typed when its first rows are NULL, and the read fails.

A Postgres `table` keeps the declared precision and scale of each `numeric` column, so `numeric(10, 2)` arrives as `Decimal(10, 2)` with every stored digit. Veridelta reads the declarations from the `pg_attribute` catalog before the rows, so a Postgres-compatible server without that catalog needs a `query`. A `NaN` has no decimal form and fails the read; leave it out with a `query`.

Any other Postgres `numeric` arrives as `Decimal(38, 10)`. Its values are rounded to ten decimal places, and a value with more than 18 digits before the decimal point fails the read. That applies to every column of a `query`, to a `numeric` declared without a precision, and to one with a precision above 38 or a negative scale.

A MySQL or SQL Server `DECIMAL` arrives as `Decimal(38, 10)` too, with the same limits, whether a `table` or a `query` reads it.

MySQL has no boolean type, so a flag arrives as a number. These MySQL types arrive as follows:

| MySQL type | Polars type |
| :--- | :--- |
| `TINYINT(1)`, which `BOOLEAN` stands for | `Int8` |
| `BIT` | `Binary` |
| `INT UNSIGNED` | `UInt32` |
| `DATETIME`, `TIMESTAMP` | `Datetime`, with no time zone |
| `JSON` | `String` |

A `cast_to` rule cannot turn `Binary` into a number or a boolean, and a run refuses one before it reads a row. To compare a `BIT` column as a number, read it with `CAST(column AS UNSIGNED)` in a `query`.

These ClickHouse types arrive as follows. A column is `Nullable` only when declared so, and each type below reads the same either way:

| ClickHouse type | Polars type |
| :--- | :--- |
| `Int32` | `Int32` |
| `UInt32` | `UInt32` |
| `Float64` | `Float64` |
| `Bool` | `Boolean` |
| `Decimal(P, S)` with `P` up to 18 | `Decimal(38, 10)` |
| `String` | `String` |
| `Date` | `Date` |
| `DateTime64` | `Datetime` in UTC |

ConnectorX returns no rows, and no error, for a ClickHouse table or query that includes a `Decimal` with a precision above 18. So when a ClickHouse read comes back empty, Veridelta counts the rows ClickHouse holds for the same statement, and refuses the read if there are any, rather than compare an empty table. Read such a column with a `query` that casts it: to a `Decimal` with a precision of 18 or less when its values fit, or with `toString()` or `toFloat64()`. Only an empty read costs the extra count.

SQL Server has a boolean type, `BIT`. These SQL Server types arrive as follows:

| SQL Server type | Polars type |
| :--- | :--- |
| `INT`, `TINYINT` | `Int64` |
| `BIT` | `Boolean` |
| `DATETIME2` | `Datetime`, with no time zone |
| `DATETIMEOFFSET` | `Datetime` in UTC |

ConnectorX applies the offset of a `DATETIMEOFFSET` twice, which shifts any value with a nonzero offset. A `table` read corrects for it. Veridelta reads the table's columns and no rows first, then selects each `DATETIMEOFFSET` column as `SWITCHOFFSET(column, '+00:00')`. So every value arrives at the instant it holds.

A `query` is sent as written, so its values shift: `12:00 +02:00` arrives as `08:00` in UTC instead of `10:00`. To read the instant each value holds, select the column as `SWITCHOFFSET(column, '+00:00')` in the `query`.

### Parallel reads

A large `table` reads faster in ranges, each over its own connection. Name an integer column to split on, and how many ranges to read:

```yaml
source:
  type: database
  uri: postgresql://analyst@legacy-db.internal:5432/sales
  password: ${LEGACY_DB_PASSWORD}
  table: public.orders
  partition_on: order_id
  partitions: 4
```

Veridelta reads the column's lowest and highest values, and ConnectorX splits that span into `partitions` ranges and reads them in parallel. Each range opens its own connection, so the database must accept that many more connections.

The column must hold integers and no NULL. A NULL falls in no range, so ConnectorX would leave its row out. Veridelta counts the column's NULLs first and fails the read if it finds any. An empty table is read in one piece.

ConnectorX writes the column name into each range's statement without quotes, so the database folds its case as it does for any unquoted name. On Postgres, partition on a column whose name is all lowercase.

On SQL Server, a table with a `DATETIMEOFFSET` column reads through a select that names every column. ConnectorX loses the escape of a `]` in a name when it splits that select. So a split read of such a table fails when a column name holds `]`. Read that table in one piece instead.

Only a `table` read splits. A `query` runs as written, and a `pushdown` table reads no rows. A schema check with `validate --schemas` reads the columns in one statement.

## DuckDB and MotherDuck

A `duckdb` source reads a table, or the result of a query, from a DuckDB file or a MotherDuck database. Install the `duckdb` extra. The rows are compared locally, so a DuckDB source pairs with any source but a warehouse. Two tables in one database can instead be compared inside DuckDB; see [DuckDB and MotherDuck](pushdown.md#duckdb-and-motherduck). This pair compares a DuckDB file with a Parquet export:

```yaml
source:
  type: duckdb
  database: warehouse.duckdb
  table: main.orders

target:
  path: exports/orders.parquet

primary_keys: ["order_id"]
```

`database` is a file path, which resolves from the working directory, or a MotherDuck database written as `md:name` or `motherduck:name`. Set exactly one of `table` and `query`:

- `table` is one to three identifier segments, such as `main.orders` or `warehouse.main.orders`. Each segment is double-quoted, which keeps its case.
- `query` is sent to DuckDB as written, so it can also read files in the database file's folder, as in `SELECT * FROM read_parquet('orders/*.parquet')` beside `warehouse.duckdb`. A relative path resolves from the working directory. A `query` whose last statement returns no result, such as `SET`, or writes, such as `INSERT`, `UPDATE`, `DELETE`, `CREATE`, or `COPY`, fails the read before it runs. A write with `RETURNING` fails too. The last statement must read rows: a `SELECT`, which includes `FROM`, `VALUES`, `SHOW`, `DESCRIBE`, and `SUMMARIZE`, or a `PIVOT`, `PRAGMA`, `EXPLAIN`, or `CALL`.

### DuckDB files

A file opens read-only, so a `query` that writes fails and the file never changes. A missing file fails the read rather than leaving an empty database behind.

`database` is a path on this machine, and the file opens as a DuckDB database, whatever it holds, so a SQLite file fails the read. Veridelta refuses a `file:` URI, since DuckDB reads its host and its `%` escapes as part of the path, so write the path itself. A leading `~/` is your home folder. Veridelta refuses `~` followed by a name, as in `~analyst/x.duckdb`, which DuckDB reads as your home folder followed by `analyst` rather than as that user's. It also refuses a path that starts with `//` once `~` is expanded, which DuckDB does not open as the file it names, so start the path with one `/`. The [MCP server](agents.md#mcp-server) resolves such a path on Linux and macOS instead, and opens the file it resolves to. A URL that needs an extension, such as `s3://` or `https://`, fails the read, since the connection loads none. DuckDB opens a scheme it does not know, such as `lakefs://r/x.duckdb`, as a path from the working directory. DuckDB reads two or more letters, digits, or underscores before a colon as an extension to open the database through, such as `sqlite:` in `sqlite:legacy.db`. Veridelta refuses such a `database`, other than MotherDuck's `md:` and `motherduck:`. Read a SQLite file through a [database source](#connection-string) with a `sqlite://` URI. Write a file whose name holds a colon from its folder, as in `./data:2026/warehouse.duckdb`.

A file's views and macros run as their author wrote them, so a file from someone else is code as well as data. Before any statement runs, the connection is held to the folder that holds the file:

- A view, a macro, or a `query` reads other files and attaches other databases only from that folder and the folders under it. Anything outside it, such as `~/.ssh` or a URL, fails the read with a `Permission Error`.
- On Windows, DuckDB's own check of the folder does not hold. A drive-relative path with a lowercase letter, such as `c:..\x.csv`, passes the check, and DuckDB then reads it from the parent of the working directory. A share path, such as `\\host\share\x.csv`, makes DuckDB contact that machine before it refuses the path. So on Windows, treat a file from someone else as code you run, or read it through the [MCP server](agents.md#mcp-server), which lets such a file open no other file there.
- No extension installs or loads by itself, so a URL, which needs DuckDB's `httpfs` extension, fails too. `LOAD` and `INSTALL` fail as well.
- DuckDB's persistent secrets are off, so a view or a `query` cannot read, store, or drop a secret in your home folder. `CREATE PERSISTENT SECRET` fails, while `CREATE SECRET` keeps a secret in memory for the read.
- The settings lock, so a `query` cannot change them. `SET threads = 1` fails, while `SET VARIABLE` still works.

Put the files a view or a `query` reads beside the database file, or in a folder under it. The [MCP server](agents.md#mcp-server) holds a file to its roots instead, and on Windows lets it open no other file.

DuckDB replays the write-ahead log beside the file as it opens it, such as `warehouse.duckdb.wal`, so rows a writer has not yet checkpointed are read. The read fails when a log lies outside the file's folder, or is a link that leads out of it, since DuckDB would replay rows from elsewhere. The check looks at the folder once, as the read starts, so it holds against a file that arrives with such a link, not against another process that changes the folder while DuckDB opens the file.

A query that needs more memory than the machine gives it spills to disk, into a folder the read creates in the system's temporary folder and removes when it ends. Set `TMPDIR`, or `TEMP` on Windows, to move it. A read never spills beside the file, so a `warehouse.duckdb.tmp` folder that arrives with the file is left alone.

DuckDB lets one process write to a file, or several read it, but not both at once. Close a notebook's read-write connection before a run reads the same file.

### MotherDuck

MotherDuck's extension supports DuckDB 1.5 but not 2.0, so the `duckdb` extra installs a DuckDB below 2.0. A project that pins DuckDB 2.0 itself cannot reach MotherDuck until MotherDuck supports it.

A MotherDuck database needs a token. Set `motherduck_token`, or the `MOTHERDUCK_TOKEN` or `motherduck_token` environment variable. Without one, MotherDuck opens a browser sign-in, which a CI job cannot finish, so Veridelta refuses to connect. Write `motherduck_token: ${MOTHERDUCK_TOKEN}` rather than the token itself, and never put the token in `database`, which is printed and logged.

The connection opens read-write, because a read-only MotherDuck connection needs a read-scaling token. A `query` therefore runs with all of the token's permissions. The read refuses a `query` that ends with a write, but a write before its last statement still runs, so the token is what keeps the database unchanged. Use a read-scaling token for a source, as you would give a database `query` a role that can only read.

Connecting downloads MotherDuck's DuckDB extension, so the machine needs network access to DuckDB's extension repository. The connection has run against a live account: the parity suite passed there on 2026-10-16 ([run](https://github.com/Veridelta/veridelta/actions/runs/38974225978)).

### DuckDB types

Column types come from DuckDB: `INTEGER` arrives as `Int32`, `DECIMAL(10, 2)` as `Decimal(10, 2)`, and `TIMESTAMPTZ` as a `Datetime` in UTC. The session reads time in UTC, so a timestamp with a time zone, or a date cast in a `query`, does not depend on the machine.

Polars has no type for `INTERVAL` or `UNION`, alone or inside a `STRUCT`, list, or map. A column holding one fails the read with its name. Cast it in a `query`, as in `CAST(span AS VARCHAR)`, or in a view when the source sets `pushdown`.

## Warehouses

A Snowflake, Databricks, or BigQuery source names a `table` in that warehouse. Two tables on one connection are compared inside the warehouse, and a warehouse table pairs with nothing else; see [Pushdown](pushdown.md). None of the three has yet run against a live service, as [What the tests read](#what-the-tests-read) says.

For Snowflake and Databricks, `table` is one to three unquoted identifier segments: `EVENTS`, `schema.table`, or `catalog.schema.table`. This pair compares two Snowflake tables:

```yaml
source:
  type: snowflake
  table: ANALYTICS.PUBLIC.LEGACY_EVENTS
  account: xy12345
  user: SVC_VERIDELTA
  private_key_path: ${SNOWFLAKE_KEY_FILE}
  private_key_passphrase: ${SNOWFLAKE_KEY_PASSPHRASE}
  warehouse: COMPUTE_WH
  database: ANALYTICS
  schema_name: PUBLIC

target:
  type: snowflake
  table: ANALYTICS.PUBLIC.MODERN_EVENTS
  account: xy12345
  user: SVC_VERIDELTA
  private_key_path: ${SNOWFLAKE_KEY_FILE}
  private_key_passphrase: ${SNOWFLAKE_KEY_PASSPHRASE}
  warehouse: COMPUTE_WH
  database: ANALYTICS
  schema_name: PUBLIC

primary_keys: ["event_id"]
```

Snowflake requires strong sign-in for scripted users, so a password alone may be refused. A service user signs in with a key pair instead:

- `private_key_path` names the PEM file of the user's private key.
- `private_key_passphrase` decrypts that file, if it is encrypted.
- A programmatic access token also works in `password`, but by default it needs a network policy that allows the client's address.

Set either `password` or `private_key_path`, not both. In GitHub Actions, write the key from a secret to a file before the step that runs Veridelta:

```yaml
- name: Write the Snowflake key
  run: printf '%s\n' "$SNOWFLAKE_PRIVATE_KEY" > "$RUNNER_TEMP/snowflake_key.p8"
  env:
    SNOWFLAKE_PRIVATE_KEY: ${{ secrets.SNOWFLAKE_PRIVATE_KEY }}
```

Then give the step that runs Veridelta `SNOWFLAKE_KEY_FILE: ${{ runner.temp }}/snowflake_key.p8` in its `env`.

This pair compares two Databricks tables:

```yaml
source:
  type: databricks
  table: main.default.legacy_events
  server_hostname: adb.azuredatabricks.net
  http_path: /sql/1.0/warehouses/abc
  catalog: main
  schema_name: default

target:
  type: databricks
  table: main.default.modern_events
  server_hostname: adb.azuredatabricks.net
  http_path: /sql/1.0/warehouses/abc
  catalog: main
  schema_name: default

primary_keys: ["event_id"]
```

### BigQuery

A `bigquery` source names a `project` and a `table`. The project runs the queries and holds the data. It never appears in SQL, so a project id with hyphens works. The table is `dataset.table`, or `table` alone when `dataset` names the default dataset:

```yaml
source:
  type: bigquery
  project: analytics-prod
  table: legacy.events
  location: US
  maximum_bytes_billed: 50000000000

target:
  type: bigquery
  project: analytics-prod
  table: modern.events
  location: US
  maximum_bytes_billed: 50000000000

primary_keys: ["event_id"]
```

Credentials come from Application Default Credentials, such as `gcloud auth application-default login` on a workstation or the attached service account on Google Cloud. Set `credentials_path` to a service account key file to use that instead.

`maximum_bytes_billed` makes BigQuery refuse any statement that would bill more bytes, which caps what a run can cost.

Project ids follow Google's rules: six to thirty lowercase letters, digits, or hyphens. Older domain-scoped ids, such as `example.com:project`, are refused.

## Credentials

Do not commit a `password`, a `private_key_passphrase`, an `access_token`, or a `motherduck_token` in YAML. Write `${NAME}` so the loader reads the value from the environment; see [Environment variables](configuration.md#environment-variables). Or build the connection in Python, as in `SnowflakeConfig(..., password=os.environ["SNOWFLAKE_PASSWORD"])`, and pass it to `DiffEngine.run_from_configs`.

Printing a connection config, or formatting one into a log line, leaves out its credentials:

- `password`, for Snowflake and databases;
- `private_key_path` and `private_key_passphrase`, for Snowflake;
- `access_token`, for Databricks;
- `credentials_path`, for BigQuery;
- `motherduck_token`, for MotherDuck;
- `storage_options`, for Delta Lake and Iceberg;
- a `storage_options` map inside a file source's `options`. The other reader options still print.

A database `uri` prints with its password as `***` and without its query. The credentials stay readable as attributes and in `model_dump()`, because the connectors and readers need them. Remove them before logging a dump.

## Logging

Connectors log under `veridelta.connectors.warehouse`, `veridelta.connectors.lakehouse`, `veridelta.connectors.database`, and `veridelta.connectors.duckdb`. Each logger has a `NullHandler` and prints nothing until you configure logging, or pass `--verbose` on the [command line](cli.md#logging):

```python
import logging

logging.basicConfig(level=logging.INFO)
logging.getLogger("veridelta.connectors").setLevel(logging.INFO)
```

- `INFO` records a session or scan opening and closing. It also records each database read, pushdown statements included, with its row count and the URI with its password masked. Each DuckDB read, pushdown statements included, is recorded with its row count and `database`.
- `INFO` also records each warehouse pushdown statement by its kind, with its duration. The kinds are `schema`, `duplicates`, `count`, `mismatch`, `added`, `missing`, `columns`, and `samples`.
- `WARNING` records a connection, a read, or a statement that fails, before the error reports it. A warehouse session that does not close cleanly is recorded with the error's type only.
- `DEBUG` adds the driver's traceback for a session that does not close cleanly.

At `INFO` and `WARNING`, log lines never contain SQL text, row values, `storage_options`, passwords, or tokens. The `DEBUG` traceback holds the driver's own text, which can echo connection details. A warehouse session closes when the run finishes, whether the run succeeded or raised.
