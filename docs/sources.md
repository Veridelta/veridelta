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

`options` go to the matching Polars reader. `{"separator": ";"}` reaches `scan_csv`, and `{"sheet_name": "Q3"}` reaches `read_excel`. [Reader options](#reader-options) lists the ones that matter and the three that are refused.

A Parquet or Arrow file is scanned lazily, so no row is read before the comparison runs. A CSV or JSON Lines file is read through once before the comparison, to decide its columns, and is then scanned lazily too. The comparison then joins the two sides in memory, so the memory a run needs grows with the rows on each side. A pair too large for the machine ends when the operating system stops the process, with no message from Veridelta. For such a pair of Parquet files, see [Files larger than memory](pushdown.md#files-larger-than-memory). Three formats are read whole into memory when the run starts, because Polars has no lazy reader for them:

- `json`: a JSON document is one array, which cannot be parsed in parts. Prefer `ndjson` for anything large.
- `excel`: a spreadsheet is a random-access container. Reading one needs the `excel` extra.
- `avro`: Polars reads Avro eagerly.

Avro columns keep the types in the file's schema. Its `options` take `columns` and `n_rows`. The Avro reader takes a local path only; copy a file from object storage, such as `s3://`, before reading it.

Veridelta reads each file's schema before the comparison starts. So a missing file, a pattern that matches none, or a file that cannot be read fails at once, with a `ConnectorError` that names it.

The error for a missing local file also names the data files in its folder, up to ten, so a misspelled name shows its fix. A cloud path's bucket is not listed.

### How CSV types are read

A CSV file holds text and no types, so the reader decides each column's type. Veridelta reads the whole file to decide, and a column is a number only when no value in it loses text by becoming one:

| The column holds | It is read as |
| :--- | :--- |
| Whole numbers written as a number writes itself, such as `7`, `-12`, and `0` | `Int64`, or `Int128` past 64 bits |
| Decimals such as `10.50`, `.5`, and `1.5e3`, with whole numbers among them or not | `Float64` |
| `true` and `false`, in any case | `Boolean` |
| A value with a leading zero before another digit, such as `00123` | Text |
| A value with a leading plus sign, such as `+5` | Text |
| Numbers with more digits than a 64-bit float holds, such as `0.12345678901234567891`, each written with digits, a minus sign, and a point alone | `Decimal`, of up to 38 digits |
| Such a number beside an exponent or a zero with a minus sign, or with more than 38 digits before and after the point together | Text |
| A whole number past 128 bits, or a decimal past the range of a float, such as `1e400` | Text |
| Digits around a capital `E` alone, such as the part number `1E5` | Text |
| Anything else, in any one value | Text |

An empty field is a missing value and decides nothing. A column with no value at all is text.

A column kept as text is compared as text, so `00123` against `123` is a difference. A column read as a decimal is compared as the exact number, so a twentieth digit is a difference, and `162.590000000000000000` equals `162.59`. Two things stay as Polars reads them. Zeros after a decimal point are not kept: `10.50` and `10.5` are one number. The case of a boolean is not kept: `TRUE` and `true` are one value.

An exponent is a way to write a number, so `1.5e3`, `1e5`, and `1.0E+5` are numbers. No program writes a float as digits around a capital `E` alone, so `1E5` is taken for a code, and its column stays text.

A CSV column is read as text where the other side holds text in that column, whether the other side is a CSV file, a file of another format, or a table. Each file's own values type its columns, so one `00123` makes a column text in that file alone, and a Parquet file or a table can store text that reads as numbers, such as `250.00`. Compared across the two types, the CSV file's numbers would be converted: a `10.50` there would no longer equal the `10.50` here, and a `250.0` there would equal the text `250.00`. Read as text on both sides, cells with the same characters match, and a cell that differs in any character is reported, whichever side holds it. So a text column matches its own export to CSV, and `20` in the file differs from the text `20.0`. Columns pair by the names the comparison gives them, after `normalize_column_names` and each `rename_to`. A type you give a column with `schema_overrides` or `schema` stays as you gave it. A date that `try_parse_dates` reads comes from the column's values, as a number does, so against text it is read as the text the file holds. It stays a date where a rule on the column reads the other side's text as dates: a `datetime_format`, or a `cast_to` of `Date` or `Datetime`. Without such a rule, a file that writes `05/01/2026` differs on every row from the same dates as the ISO 8601 text `2026-01-05`, and a run warns that it read the column as text. A `datetime_format` reads the other side alone, since the option read the file's dates first, and day first: a run and `validate --schemas` warn of it. Where the file writes its dates in the format, name the column as `String` under `schema_overrides`, so the format reads both sides. A primary key that the option read stays a date too, so against a key of text the run stops and names the `cast_to` that reads both. That cast reads text in ISO 8601 form alone. For a key of text in another form, such as `05/01/2026`, the error names two more ways: set `datetime_format` in the rule too, or, where both sides write the date the same way, name the key as `String` under `schema_overrides`, so both sides hold text. As text, a date that the two sides write two ways pairs no row, and no warning says so. A key that a rule casts to `String` is read as the text the file holds, like any other column, and a run warns of it. A time of day is read as text beside text, and a `datetime_format` then reads it on both sides. To compare it as a time, have both sides hold times: set `try_parse_dates` on the other CSV file too. A CSV column against a number, a date, or any other type that is not text keeps the type its own values give it.

A primary key follows the same rule. Where one of two CSV files writes a key that is no plain number, such as `00123` or a key after a space, both files read the key as text, and rows pair only where both write it with the same characters. A run warns when it reads a key that way, and names the rule that pairs such keys, such as [`pad_zeros`](rules.md#zero-padding) or `whitespace_mode`.

All of this holds for a file Veridelta loads: with `veridelta run`, `load_config`, or `DiffEngine.run_from_configs`. A `LazyFrame` you scan yourself and pass to `DiffEngine` keeps the types and the columns Polars gave it, so `pl.scan_csv` reads `00123` as `123` there, and `pl.scan_ndjson` leaves out a field that first appears past its first 100 lines. Pass each side as a `SourceConfig` to `DiffEngine.run_from_configs`, or scan a CSV file with `infer_schema=False`.

A decimal is a number when the float it parses to is written back with the same digits, zeros at either end aside. So a float printed in full, such as `0.30000000000000004`, stays a number.

Deciding the types reads the file once before the comparison, which then scans it with every type named. `validate --schemas` and the MCP server's `describe_schema` read the file the same way, so each takes as long as that one read. A run takes about a third longer than under Polars' own inference from 100 rows. Measured on pairs of files, each as the median of three runs: 2.2 s became 2.6 s on 1,000,000 rows of 8 mixed columns, 2.2 s became 2.7 s on 1,000,000 rows of 7 amounts written with two decimals, and 3.1 s became 4.1 s on 50,000 rows of 400 whole-number columns.

`run --verbose` logs each column whose values all read as numbers and that was read as text, and each column read as text because the other side holds text there. A numeric rule setting, such as `absolute_tolerance`, has no effect on a text column. A run and `validate --schemas` warn about a tolerance there, and the warning says why each CSV file reads the column as text. Give such a column a type with [`cast_to`](rules.md#casts) in a rule, or with `schema_overrides` in the file's options, when the lost text does not matter.

### How JSON, JSON Lines, and Excel types are read

A JSON Lines or JSON file names its fields in each record, and Veridelta reads every record to find them. A field that first appears on the last line is a column, with no value in the records before it. Finding the fields of a JSON Lines file is one more reading of the whole file, on one thread, before the comparison, which uses every core. So a run takes two to three times as long as one that takes the fields from the first 100 lines, as Polars does alone, and the share grows with the cores of the machine. On four cores, that reading took 1.1 s for each file of 1,000,000 records and 141 MB, and a run on a pair of them took 4.3 s where Veridelta 0.44.0 took 1.6 s.

A field is read as one type. A field that holds two kinds of value, such as a number in one record and `true`, a list, or an object in another, stops the run with a `ConnectorError` that names the file and quotes no value, in the field or in a list or an object inside it. Write the field as one kind of value, or name its type in the file's options, as `schema_overrides` does with `String`. Text is the exception: a field that holds text in one record and a number or a boolean in another is read as text, so `1` there is the text `1`. A list or an object beside text stops a JSON file. A JSON Lines file reads that list or object as text that spells it, so `[1, 2]` there matches the text `"[1, 2]"` on the other side. Polars' reader of a JSON array reads `true` as `1` among numbers, with no error. So Veridelta reads each field of a JSON file that holds a number once more, as text, and stops on a boolean there, in the field or in a list or an object inside it. That error names the field. The second reading takes from half as long as the first to as long, by the file. On four cores, it took 1.7 s after a first reading of 1.8 s on a file of 1,000,000 records and 141 MB, and a run on a pair of such files took 9.0 s where Veridelta 0.44.0 took 4.3 s.

JSON has one number type, and Polars reads it as two. A field that holds whole numbers alone is read as integers, exactly. A field that holds a fraction in any record is read as 64-bit floats, whole: each number there with more than about 17 significant digits becomes the nearest float, and so does a whole number past 2**53, such as `9007199254740993` beside a `2.5`. Two such numbers that differ past that digit match. Write an amount with that many digits, or an identifier in a field that also holds fractions, as a string.

An Excel sheet's types come from every row of the sheet. A text cell under a column of numbers makes the column text. That holds for the cells the Excel reader alone would read as empty: `N/A`, `NA`, `n/a`, `null`, `NULL`, `None`, and `#N/A`. It holds for `nan` too, which the reader alone would read as the float NaN. To read such a cell as empty, clear it in the workbook. A sheet with an empty cell in a column of numbers, dates, or booleans is read once more as text to find such cells.

### Reader options

Veridelta checks each option's name against the installed Polars reader when the configuration loads. A name the reader does not take is a `ConfigError` that lists the names it takes. An option of another tool gets its Polars name: `delimiter` is answered with `separator`.

These options matter most:

| Option | Formats | What it does |
| :--- | :--- | :--- |
| `separator` | `csv` | The character between fields. The default is a comma. |
| `encoding` | `csv` | The file's text encoding. The default is `utf8`. Any other name Python knows, such as `windows-1252` or `latin-1`, reads a local file whole into memory and decodes it first. |
| `has_header` | `csv`, `excel` | Whether the first row names the columns. The default is `true`. |
| `null_values` | `csv` | The text, or list of texts, read as a missing value, such as `NA`. |
| `quote_char` | `csv` | The character around a quoted field. `null` turns quoting off. |
| `decimal_comma` | `csv` | Reads `1,5` as the number 1.5. The separator is then another character. |
| `schema_overrides` | `csv`, `ndjson`, `json`, `excel` | The type of each column you name. The other columns keep the type the file gives them. |
| `schema` | `csv`, `ndjson`, `json` | The type of every column, in the file's order. |
| `infer_schema` | `csv` | `false` reads every column as text. |
| `infer_schema_length` | `csv`, `ndjson`, `json` | The number of rows that decide the types. A later row that does not fit them stops the run. Leave it out to read the whole file. |
| `try_parse_dates` | `csv` | Reads a text column of dates, timestamps, or times of day as that type. Polars reads a date written year first, as in `2026-01-05`, or day first, as in `05/01/2026`, with `-`, `/`, or `.` between its parts, alone or before a time. It never reads the month first: `01/05/2026` is 5 January, and a column that holds `01/13/2026` stays text. A timestamp is read to the microsecond, so two timestamps that differ only past the sixth digit after the second match. A column's first 100 values decide whether it is one of these types, and the whole column is then held to that type: a column with a later value that the type does not read stays text. A column of numbers stays as it is. |
| `truncate_ragged_lines` | `csv` | Reads a line with too many fields without the extra ones, which are then compared with nothing. |
| `sheet_name`, `sheet_id` | `excel` | The worksheet to read. |
| `n_rows` | most | The number of rows to read. |
| `columns` | `avro`, `excel` | The columns to read. |
| `storage_options` | lazy formats | Settings for object storage, as Polars takes them. |

A configuration file cannot hold a Polars type, so `schema` and `schema_overrides` name each type as [`cast_to`](rules.md#casts) does: `Int64`, `Float64`, `String`, `Boolean`, `Date`, or `Datetime`. This side reads its account numbers as text and its amounts as numbers:

```yaml
source:
  path: data/legacy_export.csv
  options:
    separator: ";"
    encoding: windows-1252
    schema_overrides:
      account: String
      amount: Float64
```

A type you give wins for its column. A value that the type cannot hold stops the run as the file loads, with an error that names the column. In an Excel file, that covers a type from `schema_overrides` and from the `dtypes` of `read_options`: a cell the type cannot hold is never read as empty. In a JSON file, that covers a value Polars would read under the type as empty or as another value, such as text that is no date under `Datetime`, `1.5` under `Int64`, or `true` under a number. A timestamp written with a UTC offset under `Datetime`, such as `2026-01-01T10:00:00+02:00`, is read as its instant, 08:00 UTC, on Polars 2. Polars 1.x drops the offset there, which would match two different instants, so the run stops instead: leave the type out, or compare the field as `String`. A name under a CSV file's `schema_overrides` that the file's header does not hold is a `ConfigError`.

Under `infer_schema_length`, the first rows give the types, and the rest of the file is held to them. A CSV value past those rows stops the run when it does not fit its column's type, or would lose a leading zero, a plus sign, or digits as that type. A JSON Lines or JSON record past them stops the run when it holds a field or a type the first records did not. The file is still read whole, so the option saves no time: leave it out unless you want the run to stop on such a file.

Three options are refused when the configuration loads:

- `ignore_errors`. It reads each value that does not fit its column's type as missing, on both sides. Two missing values match, so the difference between them would pass.
- `infer_schema_length` on an Excel file. A cell past those rows that does not fit its column's type is read as missing, with no error.
- `encoding: utf8-lossy`. It reads every byte that is not UTF-8 as one replacement character, on both sides, so two different characters would match. Name the encoding the file was written in, or `latin-1`, which reads every byte as a character of its own.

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
- An Iceberg table takes PyIceberg's names, such as `s3.region`, `s3.access-key-id`, `s3.secret-access-key`, `s3.session-token`, and `s3.endpoint`, or `adls.account-name` and `adls.account-key` in Azure. PyIceberg reads an `abfs://` or `abfss://` table through the `adlfs` package, which the `iceberg` extra does not bring: install `adlfs` beside the extra, or the read stops with an error that names the module. No reader takes a `wasbs://` URI, so write the table's URI as `abfss://`.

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

ConnectorX has no type for a Postgres `interval` or `money` column, and stops on a table that holds one. The run ends with a `ConnectorError` and exit code 3, whether or not the column is ignored, since every column is read. Leave the column out or cast it to text in a `query`, or in a view when the source sets `pushdown`.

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

DuckDB hands a `HUGEINT` or a `UHUGEINT` column to Polars as a decimal of 38 digits, so a value of 39 digits stops the read. A `UHUGEINT` of 2**127 or more wraps first: it arrives as the value less 2**128, and stops the read only where that has 39 digits too. So `340282366920938463463374607431768211455`, the largest `UHUGEINT`, is read as `-1`, and matches a `-1` on the other side. Cast such a column in a `query`, as in `CAST(total AS VARCHAR)`, to compare its digits as text.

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
- `INFO` also records each warehouse pushdown statement by its kind, with its duration. The kinds are `schema`, `unparsed`, `duplicates`, `count`, `mismatch`, `added`, `missing`, `columns`, and `samples`.
- `WARNING` records a connection, a read, or a statement that fails, before the error reports it. A warehouse session that does not close cleanly is recorded with the error's type only.
- `DEBUG` adds the driver's traceback for a session that does not close cleanly. It also adds the database's own message for a pushdown statement that fails, which the error leaves out; see [Statements](pushdown.md#statements).

At `INFO` and `WARNING`, log lines never contain SQL text, row values, `storage_options`, passwords, or tokens. The `DEBUG` traceback holds the driver's own text, which can echo connection details, and the database's message can quote a value from the data or part of the statement. A warehouse session closes when the run finishes, whether the run succeeded or raised.
