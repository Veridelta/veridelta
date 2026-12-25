# Upgrading

Upgrading moves a project to a newer Veridelta release. Most releases ask nothing of you. This page lists each release that does, newest first, and what to change.

Veridelta is below 1.0, so a release that breaks something raises the minor version, such as 0.27.1 to 0.28.0. A patch release, such as 0.31.0 to 0.31.1, needs no change to your configuration or code, though a fix can change a verdict that was wrong. The [changelog](changelog.md) lists every change in every release.

## How to upgrade

Read the section below for each release between yours and the new one. Then move the version in a uv project:

```bash
uv lock --upgrade-package veridelta
uv sync
```

Check each configuration file against the new release, which reports any setting it now refuses:

```bash
veridelta validate -c veridelta.yaml
```

Then run a comparison whose verdict you already know, and confirm the new release agrees. In CI, move the GitHub Action's `@v` ref, and the tag in the GitLab template's `remote` URL, to the new release, as [CI integrations](ci.md) shows.

## 0.45.0

<!-- merge: count sentence -->

- `schema_mode` defaults to `exact`. Before, it defaulted to `intersection`, and a run left out every column on one side only without saying so. Two files whose headers differed only in case, such as `Amount` and `amount`, printed `PASSED (Perfect Match)` with no value compared. A run with a column on one side only now stops with a `ConfigError` and exit code 3, and `validate --schemas` reports the same error. The error names the columns on each side, the pairs that differ only in case or spacing, and the ways to go on. Set `normalize_column_names: true` or a rule with `rename_to` to pair two names, or a rule with `ignore: true` to leave a column out. To compare as before, set `schema_mode: intersection`, or pass `--schema-mode intersection` to `veridelta run` with two files. [Schema mode](configuration.md#schema-mode) has the table.
- A schema error says more. It still opens with `EXACT schema match failed`, `Target is missing required source columns`, or `Target contains unauthorized additional columns`, and then names the ways to go on. A script that matched the whole message needs the new text.
- A run that would compare nothing stops. Under `intersection`, `allow_additions`, or `allow_removals`, a run with a column on one side only and no shared column besides the primary keys raises `ConfigError`: `No column would be compared`. Before, it passed. To compare the keys alone, give each column the error names a rule with `ignore: true`. Two tables that hold only their keys compare as before.
- `DiffSummary` carries `compared_columns`, `ignored_columns`, `source_only_columns`, `target_only_columns`, and `is_complete_match`. `veridelta run --json` and the MCP server's `run_comparison` print five more keys, and the Markdown summary's JSON comment holds them too. A script that rejects unknown keys needs the new [run schema](schema/run.schema.json). `is_perfect_match` means what it meant: no row was added, removed, or changed. A script that took it for "the two datasets are the same" reads `is_complete_match`, which is false when a column was left out or a baseline accepted drift.
- The text report gains a `Columns` section, and its `Match Rate` line ends with the counts behind the rate, such as `66.67% (1 issue over 3 source rows)`. A script that reads the report's lines by position needs a change, and `--json` is the output to parse. The Markdown summary gains a `Columns` section too, and the HTML report a list under its columns table.
- `(Perfect Match)` follows `PASSED` only when `is_complete_match` is true. A run where nothing mismatched, with a column left out or drift accepted by a baseline, prints `PASSED (2 columns not compared)` or `PASSED (4 rows of drift accepted)`. The HTML report and the Markdown summary say `Every row matches.` under the same condition, and otherwise `Every compared value matches.` with the count of columns left out. [What a verdict covers](results.md#what-a-verdict-covers) lists each wording.
- `match_rate_percentage` is at most `99.99` while any row differs. Before, one row in a million rounded to `100.0` beside a `FAILED` status. When rows only in the target push the issues past the source rows, the reports say `more than the 3 source rows` in place of a share above 100%.
- A CSV column is a number only when no value in it loses text by becoming one. Before, `00123` was read as `123`, so a ZIP code or an account number that lost its zeros matched. A column with a leading zero before another digit, a leading plus sign, more digits than a 64-bit float holds, or digits around a capital `E` alone, such as `1E5`, is now text, and such values are compared as written. With two CSV files, a column that is text on one side is read as text on the other too, so the difference is reported whichever side holds the zeros. A primary key that is zero-padded on one side pairs no row with the plain key on the other. A numeric rule setting, such as `absolute_tolerance`, has no effect on a column that is now text: name its type under `schema_overrides`, or cast it with `cast_to`. [How CSV types are read](sources.md#how-csv-types-are-read) gives the rule.
- A CSV file's types come from the whole file. Before, the first 100 rows decided them, and a later value of another type stopped the run with advice to set `ignore_errors`. A column of numbers with one `N/A` on a later row is now text, and a whole number past 64 bits is read as `Int128`. A run reads each CSV file once more than before, which takes about a third longer: 2.2 s became 2.6 s on a pair of 1,000,000 rows.
- A JSON Lines, JSON, or Excel file's schema comes from every record or row. Before, a JSON Lines field that first appeared past line 100 was dropped on both sides, and an Excel text cell past row 100 under numbers was read as empty, so neither was compared. An Excel cell that holds `N/A`, `NA`, `null`, `#N/A`, or `nan` under numbers was read as empty on any row, and now makes its column text. A run on two JSON Lines files reads each file once more, which took 6.6 s in place of 3.9 s on a pair of 1,000,000 records.
- `infer_schema_length` holds the whole file to the types its first rows give. Before, a CSV value past those rows could lose a leading zero with no error, and a JSON Lines field past them was dropped on both sides. Such a file now stops the run with a `ConnectorError` that names the option. Remove `infer_schema_length`, so that the whole file decides.
- The `ignore_errors` reader option is refused, and so is `infer_schema_length` on an Excel file, with a `ConfigError` when the configuration loads. Each reads a value that does not fit its column as empty on both sides, where two empty values match. Remove the option. To read a text such as `N/A` as empty, list it under `null_values`.
- `encoding: utf8-lossy` is refused the same way. It reads every byte that is not UTF-8 as one replacement character on both sides, so two different characters matched. Name the file's encoding, such as `windows-1252`, or `latin-1`.
- An Excel cell that does not fit the type `schema_overrides` or the `dtypes` of `read_options` give its column stops the run with a `ConnectorError` that names the column. Before, the cell was read as empty on both sides. Give the column a type every cell fits, such as `String`.
- A CSV file's `schema_overrides` that names a column the file does not hold is a `ConfigError`. Before, Polars passed over the name, and a misspelled one left its column typed as if the option were not set.
- A reader option that the format's Polars reader does not take is a `ConfigError` when the configuration loads, in `validate` too. Before, it stopped `run` with `Unexpected System Error` and `validate` called the file valid. The error lists the reader's options, and answers `delimiter` with `separator`.
- `schema` and `schema_overrides` take type names in a configuration file: `Int64`, `Float64`, `String`, `Boolean`, `Date`, or `Datetime`. A CSV file takes an `encoding` such as `windows-1252`, which reads a local file whole and decodes it.
- A file that fails to read gives a `ConnectorError` in Veridelta's words where it knows the cause: a CSV file that is not UTF-8, a line with more fields than the header, a field with broken quotes, an empty file, and a value its declared type cannot hold. The message names the file, the column where Polars gives one, and the option to set, and holds no row value. A script that matched Polars' text for these needs the new text.
- No error holds the query of a signed link. Before, a failed read of an `https://` file printed the SAS token or the pre-signed signature as Polars quoted it, in the path and query after `location:`. A Delta Lake or Iceberg scan error loses the query the same way, and its colour codes, and neither is chained to the driver's own error.
- A configuration file with a key written twice in one mapping is refused, with a `ConfigError` that names the key and both lines, in `run` and in `validate`. Before, YAML kept the second and dropped the first, so a second `rules:` block replaced the first without a word. Merge the two blocks into one. Two `<<` merge keys in one mapping are refused too: write one, as `<<: [*first, *second]`.
- A local run stops on a column whose name ends in `__veridelta_original`, with a `ConfigError`. The comparison names the columns it adds that way, and left such a stored column out with no word in the summary. Rename the column, or give it a rule with `ignore: true`.
- `veridelta mcp` started without `--allow-row-values` takes a CSV side's `encoding` only as `utf8`. Another encoding decides which bytes end a line, so a row could come back as column names.

## 0.44.0

Seven things change:

- `veridelta mcp` refuses a file side whose `path` names a folder when a link under that folder, at any depth, leads outside the roots. Polars reads every file under a folder and follows each link there, so a tool read rows from outside the roots through such a link, though it refused the link named on its own or matched by a pattern. Remove the link, name the files with a pattern that does not match it, or start the server with `--root` for the folder the link leads to. `veridelta run` reads the folder as before; see [the MCP server](agents.md#mcp-server).
- `veridelta mcp` started without `--allow-row-values` refuses a file side with a reader option that could make a row its column names. Before, `skip_rows`, `skip_lines`, `comment_prefix`, `eol_char`, `quote_char`, or an Excel reader's `read_options` made any row the header, and `describe_schema`, `run_comparison`, and `validate_config` with `schemas` returned it as column names. A tool now passes on only the options [the MCP server](agents.md#mcp-server) lists, and names the option it refuses. Such a server also reads a file as CSV only when its `path` ends in `.csv`, pattern or not, with no `?` or `#` in it, and reads no folder as CSV, so write a folder of CSV files as `data/*.csv`. To read a file with another option or under another name, start the server with `--allow-row-values`, or run the configuration with `veridelta run`, which reads it as before.
- `veridelta mcp` started without `--allow-row-values` names the columns of a CSV, Excel, JSON, or JSON Lines file only when no name could be a value. Before, a CSV file with no header row gave its first row to every tool that returns column names. A tool now refuses a file with a name that is not words that each start with a letter or an underscore, such as a number, a date, an address, or a row the reader did not split. It also refuses a name that repeats another, reads as a boolean or a missing value, or is a value among the first 100 rows of its column. For a file with no header row, set `has_header: false` in its `options`. A file whose real header fails a test, such as a column named `2024` or `Address Line 1`, needs `--allow-row-values` or `veridelta run`.
- `veridelta mcp` started without `--allow-row-values` refuses a configuration that sets `output_path`. Before, `run_comparison` wrote the rows that differ under the roots on any server, where an agent that reads the roots with tools of its own read them. Remove `output_path` from a configuration an agent runs, or write the files with `veridelta run`. To keep the files, start the server with the new `--output-dir` and a folder outside the roots, and point `output_path` into it, or start the server with `--allow-row-values`.
- `veridelta mcp` does not start with `--allow-queries` and without `--allow-row-values`, and exits with code 3. A query names its own columns, so it returned values as column names, as DuckDB's `PIVOT` does, and it can count the rows that hold a value. Add `--allow-row-values` to a server that runs queries.
- On `veridelta mcp`, a DuckDB file's `query` runs only as `SELECT` statements, and a SQLite or MotherDuck `query` never runs. Before, with `--allow-queries`, `COPY`, `EXPORT DATABASE`, `EXPLAIN ANALYZE`, and `CALL enable_logging` wrote files anywhere under the roots, over a project file or another configuration, and a SQLite `VACUUM INTO` wrote a copy of the database outside them. A query that holds `SET`, `CREATE`, `ATTACH`, or a `PIVOT` with no `IN` list is refused too. Write the query as `SELECT` statements, read a `table`, or run the configuration with `veridelta run`, which runs a query as before.
- On `veridelta mcp`, a MotherDuck connection runs in MotherDuck's SaaS mode on Linux and macOS, and with DuckDB's file system on this machine disabled on Windows. Before, a view in a MotherDuck database read any file the server's user could, since MotherDuck runs part of a statement on the machine that sends it. A view there that reads a file on this machine, attaches a local database, or loads an extension now fails with a `Permission Error`. Read such a view with `veridelta run`, which reads MotherDuck as before.

## 0.43.0

Fifteen things change:

- `DiffSummary` carries `threshold`, the configuration's threshold the verdict was held to, so `veridelta run --json` prints one more key, and the Markdown summary's JSON comment holds it too. A script that compares the JSON's keys exactly sees one more.
- The HTML report's tables change shape. One columns table replaces the column-level drift and rules applied tables, the metric cards become a bar of the rows with its counts, and the disclosure under the mismatched values lists the changed rows side by side, one cell per compared column with both values, in place of the `<column>_source`, `<column>_target`, and `<column>_is_match` columns. The mismatched values table is unchanged. A script that reads the report's tables reads the mismatched values, or the JSON summary.
- A DuckDB file's connection reads other files only from the file's own folder and the folders under it, and installs or loads no extension by itself, outside the MCP server too. A view or a `query` that reads a file elsewhere, or a URL, fails with a `Permission Error`, and a `query` that changes a setting with `SET` fails. Persistent secrets are off, so `CREATE PERSISTENT SECRET` fails, and no secret stored in your home folder is read. Move the files it reads beside the database file; see [DuckDB files](sources.md#duckdb-files). A write-ahead log of the file that lies outside its folder, or is a link that leads out of it, fails the read too. On Windows, DuckDB's own check of the folder lets a drive-relative path with a lowercase letter, such as `c:..\x.csv`, read outside it, and contacts the machine a share path names before it refuses the path. So on Windows, treat a DuckDB file from someone else as code you run, or read it through `veridelta mcp`, which lets such a file open no other file there. The file opens as a DuckDB database, whatever it holds, so a SQLite file fails. A `database` that starts with two or more letters, digits, or underscores and a colon, such as `sqlite:legacy.db`, is refused, since DuckDB would open it through an extension. So is a `file:` URI, such as `file:///data/x.duckdb`: write the path itself, as in `/data/x.duckdb`. So is a path that starts with `~` and a name, such as `~analyst/x.duckdb`, which DuckDB opened as your home folder followed by `analyst`: write the path itself. So is a path that starts with `//`, such as `//data/x.duckdb`, outside the MCP server: start it with one `/`. On Linux and macOS, the MCP server resolves such a path and opens the file it resolves to. Read a SQLite file through a [database source](sources.md#connection-string) with a `sqlite://` URI, and write a DuckDB file whose name holds a colon as `./name`.
- An Iceberg source's `table_uri` names the table's metadata file or folder. A catalog identifier, such as `sales.orders`, is refused, and so is a `storage_options` key that starts with `py-` or ends with `impl`, such as `py-io-impl` or `s3.retry-strategy-impl`. Point `table_uri` at the table's current metadata file, which the catalog's `metadata_location` names, and remove any such key.
- `veridelta mcp` connects to no host that a configuration names unless the server is started with `--allow-host` for it. A server that reads a database, a warehouse, an object store, or a URL needs one `--allow-host` for each host, such as `--allow-host db.internal`. A tool also refuses a BigQuery `credentials_path`, a `storage_options` key other than a credential, a region, an endpoint, a bucket, or an account name, a MotherDuck option other than `attach_mode`, `saas_mode`, and `session_name`, a MotherDuck name with a character other than a letter, a digit, `_`, `-`, and `/`, and a host written other than as DNS labels or an IP address in ASCII with at most a port, such as an endpoint with a login or an `abfss://container@account` location. Write such an Azure location as `az://container/t`, with the account in `storage_options`. The refused keys include `aws_allow_http`, and a tool refuses an endpoint written with a scheme unless it starts with `https://` in lowercase, such as `http://minio.internal:9000`, on every host, this machine's too. So a file, a Delta Lake table, or an Iceberg table at an endpoint that serves plain HTTP, as a local MinIO often does, no longer opens on the server: serve it over HTTPS. A tool also refuses an endpoint with anything after its host and port but a single `/`, such as `https://minio.internal/other`. Polars, Delta Lake, and PyIceberg put an endpoint's path before the bucket, so the endpoint could reach another bucket on the same host. A store served under a path, such as one behind a reverse proxy, no longer opens on the server: serve it at its host's root, or read it with `veridelta run`. A tool refuses a database `uri` that ConnectorX reads as BigQuery or Redshift IAM, such as `bigquery:///sa.json` or `redshift-iam://`, and a `uri` parameter that names a TLS file, such as `sslrootcert`, `ssl-ca`, or `trust_server_certificate_ca`. Use a source of `type: bigquery`, or `redshift://` with a password, instead. A tool also refuses an Oracle `uri` with `alias`, or with a path other than a service name with at most a server type and an instance, as in `/sales:dedicated/sales1`, and a Trino `uri` whose decoded user or password holds a character such as `@`, `/`, `#`, or a space. It also refuses a Snowflake `private_key_path` outside the roots, a `file:` location that names a host other than `localhost`, a `file:`, `fs:`, or `opendal+fs:` location whose path starts with `//`, such as `file:////data/t`, and on Windows a path that starts with two separators, such as `\\host\share\x.csv`, which names another machine. Write a local location with three slashes after the scheme's `:`, as in `file:///data/t`, or as a plain path. [AI agents](agents.md#mcp-server) lists the hosts a side names. The same rule holds each file that a Delta Lake log or Iceberg metadata names, so a table whose files lie in another bucket or on another endpoint needs that host given with `--allow-host` too, and a file named as `abfss://container@account.dfs.core.windows.net` needs its container and that host given too. A Delta Lake table is refused when a deletion vector that any version records lies outside the roots, on a host the server does not allow, or at a relative path whose folder holds other characters than letters and digits, and when a checkpoint in its log names a sidecar. A Delta Lake `table_uri` written as a URI, such as a `file:`, `fs:`, or `s3:` one, is refused when its path holds a `.` or `..` segment, since deltalake removes it before it reads the table. An `fs:` or `opendal+fs:` `table_uri` with a `%` escape is refused too, since deltalake decodes its path twice. Write such a table as a path or a `file:` URI. A tool also refuses a location on another machine, and a file that a Delta Lake log or Iceberg metadata names there, whose path holds a `.` or `..` segment in any spelling, such as `%2e%2e`, since the store could remove it with the bucket or container before it. Write the location without the segment. A tool also refuses a bucket or a container with a capital letter, such as `s3://Lake/t` or `aws_bucket: Lake`, after any scheme but `http`, `https`, `ftp`, `ws`, and `wss`, whose host a URL parser lowercases, and in each file that a Delta Lake log or Iceberg metadata names. A reader keeps the bucket's case, so it would read another bucket than the one allowed. Write the name in lowercase, or read a legacy S3 bucket with capital letters with `veridelta run`. `--allow-host` takes a host only in lowercase, and the server does not start with one that holds a capital letter, such as `--allow-host DB.Example.com`. Write each host in lowercase. A tool also refuses a DuckDB file whose write-ahead log is a link, even one inside a root, and a server on Linux without `/proc` mounted opens no DuckDB file; see [AI agents](agents.md#mcp-server).
- `veridelta mcp` reads an Iceberg table through PyIceberg alone, which opens a file only on this machine, or in S3, Google Cloud Storage, Alibaba Cloud OSS, or Azure at an `abfs://`, `abfss://`, `wasb://`, or `wasbs://` location. A table fails on the server if it, or a file it names, lies anywhere else, even with its host allowed. Such locations include `hf://`, `hdfs://`, `viewfs://`, `http://`, `https://`, and `az://`. Write an Iceberg table in Azure as `abfs://container/t`, with the account's name alone in `adls.account-name`, 3 to 24 lowercase letters and digits, and an account key in base64 as `adls.account-key` or a SAS token as `adls.sas-token`. The server refuses a table in Azure with another account name, with neither credential, with a key that is not base64, or with a `#` in its SAS token, and one that signs in with `adls.client-id`, `adls.client-secret`, and `adls.tenant-id`, which `veridelta run` still reads. It reads a file named `abfss://container@account.dfs.core.windows.net/...`, as Spark and Java Iceberg write them, only in the account `adls.account-name` names.
- `veridelta mcp` holds more of the data on this machine to its roots. Before it reads a Delta Lake or Iceberg table, a tool lists each file the scan reads, and refuses the table if one lies outside every root or the files cannot be listed. The server copies the log of a Delta Lake table on this machine into the system's temporary folder for deltalake to read, so it refuses every such table when that folder lies under a root, or when the folder's path holds a `%`, or on Linux and macOS a `\`. On Windows the temporary folder lies in your home folder, so a server started with `--root` at your home folder, or at a folder above it, reads no local Delta Lake table. Start the server with `TMPDIR` set to a folder outside the roots whose path holds neither. A tool also refuses a local Delta Lake table whose log holds a commit, checkpoint, or other file deltalake reads that is not a regular file, such as a named pipe, and one whose copy of the log files deltalake reads and of the deletion vectors would hold more than 10,000 files and folders, or take more than 1 GiB, counting a block for each, the most the server copies. The copy holds each commit, checkpoint, and checksum from version 0 to the version read, so a table with more than about 10,000 of them up to that version is refused. On Linux and macOS, a tool also refuses a local Delta Lake table whose log holds a name with a `\`, which deltalake reads as `/`. A tool also refuses a local Delta Lake table whose log stores a deletion vector at a path of its own, as a shallow clone does, since deltalake would read it where the log says, after the check. Read such a table with `veridelta run`. A tool also refuses a Delta Lake `table_uri` that readers read as more than one folder when more than one of them holds a log, such as `file:///data/events` while the working folder holds a folder named `file:`, and a `dbfs:` location, whatever host it names, since deltalake opens its path on this machine. A tool also refuses a glob `path` that holds `..` or a name such as `.*`, and a `file:` URI with a glob character. Without `--allow-row-values`, a failed call or a `validate_config` finding leaves out a message that Polars, a file reader, a Delta Lake or Iceberg reader, or a database driver wrote, and returns the error's type and a hint. A refusal of a file that a table's log or metadata names leaves out its path too. On any server, a URL in a failed call's message or a finding comes back without its query. Run `veridelta run` or `veridelta validate` to see the whole message. On Windows, a DuckDB file's connection on the server opens no other file, since DuckDB's own check of the roots lets some paths out there. A `query`, a view, or a comparison in place that reads a file, attaches a database, or needs more memory than DuckDB has fails with a `Permission Error`. Read such a file as a side of its own.
- A run replaces a link already at the name of a file it writes to `output_path`, such as `added_rows.csv`, instead of writing to the file the link points to. A script that keeps such a link reads the new file in `output_path`; see [Artifacts](results.md#artifacts).
- A SQLite `uri` must start with `sqlite://`, on the command line and on the MCP server. ConnectorX also reads a scheme such as `sqlite+pysqlite` as SQLite, and Veridelta now refuses it. The path after `sqlite://` is a file name: `~` is not expanded, and text such as `file:` or `?mode=ro` is part of the name. Write the file's path after `sqlite://`; see [Connection string](sources.md#connection-string).
- A ClickHouse `uri` password is decoded before ConnectorX sends it, as every other reader decodes one, since ConnectorX sends a ClickHouse password as the `uri` holds it. A password written with an escape such as `%41` in the `uri` now reaches ClickHouse as `A`, so write a literal `%` as `%25`. A ClickHouse password, in `password` or in the `uri`, with a character other than a letter, a digit, and `! $ % & ' ( ) * + , . _ ~ -` is refused before Veridelta connects. ClickHouse refused such a password before too, since ConnectorX sent it percent-encoded; see [Connection string](sources.md#connection-string).
- `veridelta mcp` takes a `${NAME}` only as the whole value of a credential setting, as [the MCP server](agents.md#mcp-server) lists them, and refuses any other before it reads data. Write such a value in the file, or run the configuration with `veridelta run`. A configuration that worked on the server before can now meet each of these refusals:

    - A `${NAME}` in a `path` or a `table_uri`, such as `s3://${LAKE_BUCKET}/...`, in a Snowflake `account`, `role`, or `private_key_path`, in a reader option, or in a `query`.
    - A whole `uri: ${DATABASE_URL}`, or a host, port, database, or query in a `uri` from the environment.
    - A `${NAME}` with other text around it in a credential setting, such as a SAS token written as `"?${SAS}"`.
    - A value of 1 to 3 characters in any credential setting: a `password`, a token, an account key, a Snowflake `user`, an access key id, a client id, a tenant id, a SAS token, or a `uri` user or password. Write a login this short in the file.
    - A SAS token whose `sig` holds fewer than 4 characters once decoded, an empty `sig=` included.
    - A `uri` user or password with a character other than a letter, a digit, `.`, `_`, `~`, and `-`. That refuses `!`, `$`, and `*` too, which need no encoding. Move such a password into the side's `password` setting.
    - A `uri` user of more than 32 characters. Write it in the file, or put a token in the side's `password` setting.
    - A Snowflake `user`, an access key id, a client id, or a tenant id with a character other than a letter, a digit, `.`, `_`, `@`, and `-`, or that does not start with a letter or a digit.
    - A secret key or a token, such as `aws_session_token`, with a character other than a letter, a digit, `+`, `/`, `=`, `.`, `_`, `~`, and `-`.
    - An account key that is not base64 as an encoder writes it.
    - A SAS token that is not `name=value` parameters joined by `&`, each an Azure SAS parameter named once.
    - A value with a byte outside UTF-8 in any credential setting.
    - A `${NAME}` in the `password` of a SQLite side.
    - A `${NAME}` in the `password` of a database side, or as its `uri` user or password, when ConnectorX reads the `uri` as none of PostgreSQL, Redshift, MySQL, SQL Server, Oracle, and ClickHouse. That refuses `mariadb://` and `cockroach://`, which ConnectorX cannot read either. Write MariaDB as `mysql://`. It refuses a `trino://` uri too, since the Trino reader sends the user and the password as base64 and repeats a service's whole refusal. Run a Trino configuration that takes its user or password from the environment with `veridelta run`.

    `veridelta.mcp_server.environment_values` is removed, since the server now masks the values it expanded as it loaded the file. `veridelta.mcp_server.check_configuration` no longer takes `secrets`. A direct Python call to it masks nothing, since the server masks values only inside a tool call.
- `veridelta validate --allow-missing-env` now warns about an unset `${NAME}` that comes before a malformed reference, such as `${}`, in the same `source` or `target` block. Before, it printed only the error. `load_config` with `unset_env` adds that name to the list before it raises, too. `veridelta run` is unchanged.
- `veridelta mcp` does not start when a credential variable a reader takes from its environment lacks the shape a `${NAME}` in the same setting needs. The error names the variable. That refuses a dummy of 1 to 3 characters, such as `AWS_ACCESS_KEY_ID=foo`, a SAS token whose `sig` holds fewer than 4 characters, a secret key with a space or a `\r`, a legacy Azure client secret with `[` or `@`, an account key that is not base64 as an encoder writes it, a SAS token with an unknown parameter, and a byte outside UTF-8. It also refuses a URL in any variable, such as `AWS_ENDPOINT_URL_STS` or `HTTPS_PROXY`, with an `@` after a `/`, `?`, `#`, or `\`. A client cuts such a login at that character and writes part of it back, as botocore does with a base64 password that holds a `/`. That includes an `@` in a URL's path or query, and a `://` in the password of a proxy written with no scheme, as in `user:pa://ss@proxy:3128`. In a variable that is no proxy or endpoint, a URL counts after any `://`, as in a quoted `"https://..."`. It runs to the next scheme after whitespace, a `,`, or a `|`, and ends at whitespace after the first `/`, `?`, `#`, or `\` past that `://`. So `https://a.example see b@c.example` passes, and `https://a.example and x/y@z` is refused. A proxy, or a variable whose name starts with `AWS_ENDPOINT`, holds one URL, which runs to the end of the value. An endpoint counts in quotes, after a scheme with no `//`, or with no scheme, as in `user:pa/ss@sts.internal`. A proxy counts from its first character, so a proxy in quotes with a login is refused. Docker's `--env-file` keeps such quotes, as in `HTTPS_PROXY="http://user:pass@proxy:3128"`, so remove them. Percent-encode those characters and `@`. A URL login is refused too when the server would mask it in a form that holds `://` or `?`, starts with `/`, or ends with `:` or `:/`. A password does so once decoded in `pa%3A%2F%2Fss`, `tps:`, `%2F%2Fstore`, or `%3Fsv%3D`, and so does a `sig=` in it once its value is decoded. A host does so when it runs into another URL's scheme, as after a `;`, though a host ends at a `,` or a `|`, as in a `GOPROXY` list. `GOOGLE_SERVICE_ACCOUNT_KEY` is not read for URLs. Correct the value, or leave the variable out of the `env` the host starts the server with. [The MCP server](agents.md#mcp-server) lists the variables.
- `veridelta mcp` now holds each endpoint, region, and account a reader takes from its environment to the rules the same setting meets in `storage_options`. An endpoint needs a host given with `--allow-host`, `https://`, and no path. A configuration that worked on the server before can now fail for each of these:

    - On every S3, Azure, or Google Cloud Storage side, an endpoint from `AWS_ENDPOINT_URL`, `AWS_ENDPOINT`, `AWS_ENDPOINT_URL_S3`, a profile's `endpoint_url`, `AZURE_ENDPOINT`, `AZURE_STORAGE_ENDPOINT`, `AZURE_AUTHORITY_HOST`, `AZURE_STORAGE_AUTHORITY_HOST`, `GOOGLE_BASE_URL`, `CLOUD_STORAGE_EMULATOR_ENDPOINT`, or `CLOUD_STORAGE_TESTBENCH_ENDPOINT`. So a local MinIO, LocalStack, or Azurite reached over plain HTTP fails.
    - On a BigQuery side, `BIGQUERY_EMULATOR_HOST`.
    - On every Google Cloud Storage side, the `gcs_base_url` of a service account key that `GOOGLE_SERVICE_ACCOUNT`, `GOOGLE_SERVICE_ACCOUNT_PATH`, `GOOGLE_SERVICE_ACCOUNT_KEY`, or `SERVICE_ACCOUNT` gives. Delta Lake reads it, and so does Polars on a side with `skip_signature`. A key file with a byte outside UTF-8 counts too.
    - On a Delta Lake side only, `ENDPOINT`, `ENDPOINT_URL`, or `AWS_S3_ENDPOINT`, and `ALLOW_INVALID_CERTIFICATES` turned on. No other reader takes these names, so a file or an Iceberg table reads as before with one set.
    - On every side of its store, `AWS_ALLOW_INVALID_CERTIFICATES`, `AZURE_ALLOW_INVALID_CERTIFICATES`, or `GOOGLE_ALLOW_INVALID_CERTIFICATES` turned on, and `AZURE_STORAGE_USE_EMULATOR` on an Azure side.
    - On every S3 side, an `AWS_REGION`, an `AWS_DEFAULT_REGION`, or a profile's `region` other than letters, digits, and hyphens, such as `us-east-1`. On a Delta Lake side, `REGION` and `DEFAULT_REGION` count too.
    - On every Azure side, an `AZURE_STORAGE_ACCOUNT_NAME` not given with `--allow-host`, as an `azure_storage_account_name` must be.
    - On every Google Cloud Storage side, a `GOOGLE_CLOUD_UNIVERSE_DOMAIN` whose host, `storage.` followed by the universe, is not given with `--allow-host`. On a BigQuery side, the host is `bigquery.` followed by the universe.
    - On every S3 side, `AWS_CSM_ENABLED` turned on, or `csm_enabled` in any profile of the AWS config file. With boto3 installed, also an `endpoints.json` that `AWS_DATA_PATH`, a profile's `data_path`, or `~/.aws/models` gives botocore.
    - On a MotherDuck side, a `motherduck_*` variable other than the token, `attach_mode`, `saas_mode`, and `session_name`.
    - On a Delta Lake side at a `uc://` location, a workspace from `DATABRICKS_HOST`, `DATABRICKS_WORKSPACE_URL`, or `UNITY_WORKSPACE_URL`.
    - On a Delta Lake side at an `hdfs://` or `viewfs://` location, `HADOOP_CONF_DIR` or `HADOOP_HOME`, even when empty, since Hadoop's configuration can name any namenode.

    An Iceberg side counts as a side of every object store, even with its metadata on this machine. So does a side at a location whose store the server cannot tell from its scheme, such as `opendal+s3://`, and a `uc://` table. A file at an `https://` location is checked for none, since Polars reads it with its own HTTP client. A side whose configuration names its own allowed endpoint, region, or account is checked too. So an unrelated plain-HTTP `AWS_ENDPOINT_URL` in the server's environment refuses an S3 side whose `aws_endpoint_url` is allowed. An HTTPS endpoint from the environment, such as R2, a sovereign cloud's `AZURE_AUTHORITY_HOST`, or a production MinIO, needs its host given with `--allow-host`. Serve the store over HTTPS and give its host with `--allow-host`, or read it with `veridelta run`; see [the MCP server](agents.md#mcp-server).
- `veridelta mcp` refuses a Delta Lake `table_uri` in WebHDFS, written as `webhdfs://` or `opendal+webhdfs://`, even with its host given with `--allow-host`. deltalake's WebHDFS reader never connects to the URI's host. It connects to port 9870 on the server's own machine over plain HTTP, or to the namenode an `opendal.endpoint` storage option names, and the namenode sends each read to a datanode at any host. Read such a table with `veridelta run`, which reads it as before; see [the MCP server](agents.md#mcp-server).

## 0.42.0

Four things change:

- The `duckdb` extra installs DuckDB below 2.0, since MotherDuck's extension refuses 2.0. A project that pins DuckDB 2.0 itself keeps it, and cannot reach MotherDuck until MotherDuck supports 2.0.

- A DuckDB source's `query` is refused before it runs when its last statement does not read rows, such as `INSERT`, `UPDATE`, `DELETE`, `CREATE`, or `COPY`. A write with `RETURNING` is refused too, where 0.41 read its rows. Read with a `SELECT`, and make any change to the data before the run.
- `veridelta run --json` prints a `provenance` object, the [run record](results.md#run-record), and the Markdown summary's JSON comment holds it too. A script that compares the JSON's keys exactly sees one more.
- The HTML report opens on a verdict banner, and its changed rows open on their mismatched values. The full changed rows, every column side by side, sit in a disclosure under them. A script that reads the report's tables finds the mismatched values first.

## 0.41.0

Veridelta runs on Polars 2.0 as well as on 1.x, and no longer holds Polars below 2.0. Three things change, on every Polars:

- A categorical column refuses `cast_to: Int64` before a row is read, as it refused `Float64`. Before, the cast returned the dictionary codes, not the values. Convert the column where it is read, such as in a database query.
- A text column cast to `Datetime` reads `2026-01-01T10:30:00`, with optional fractional seconds, as before. Text that ends in `Z` or an offset, such as `2026-01-01T10:30:00+02:00`, which the cast read while dropping the offset, now needs `datetime_format`. [Casts](rules.md#casts) lists the forms a cast reads.
- An optional extra that is installed but fails to import counts as not installed, and a warning names the error. Before, `import veridelta` failed for everyone, whether they used the extra or not.

## 0.40.0

Pushdown refuses a primary key whose two sides hold types a local run cannot pair, as a local run has since 0.33.2. A key pairs only when both sides hold one type, two integer types, or two float types. Any other pair raises `ConfigError` before a row is read, naming each such key with both of its types. Before, a database converted one side and paired the rows. The text `"007"` met the integer `7`, and an integer key met a float key, where a local run refused both.

Give each named key a rule with `cast_to`, so both sides hold one type:

```yaml
rules:
  - column_names: ["id"]
    cast_to: "Int64"
```

A local run compares as before.

## 0.33.0

Pushdown refuses a compared column whose two sides hold different types, unless both are numeric. It raises `ConfigError` before reading a row, and names each such column with both of its types. Before, a database converted one side by its own rules, so pushdown could reach another verdict than a local run. The text `"007"` against the integer `7` matched in DuckDB, where a local run reports drift.

Give each named column a rule with `cast_to`, so both sides hold one type:

```yaml
rules:
  - column_names: ["code"]
    cast_to: "Int64"
```

Or set `strict_types: true` to fail every row of such a column instead. A local run compares as before.

## 0.32.0

`veridelta.config` no longer re-exports the seven source models. Importing `BigQueryConfig`, `DatabaseConfig`, `DatabricksConfig`, `DeltaLakeConfig`, `DuckDBConfig`, `IcebergConfig`, or `SnowflakeConfig` from it raises `ImportError`. Import them from the package root, or from `veridelta.models`:

```python
from veridelta import SnowflakeConfig
```

`veridelta.config` still exports `load_config`, `files_config`, `config_json_schema`, `referenced_variables`, `SCHEMA_URL`, and `SourceRef`.

## 0.28.0

The `compile_` methods of `SQLPushdownCompiler` that read both sides no longer take `source_alias` or `target_alias`. They are `compile_query`, `compile_column_predicate`, `compile_changed_sample_query`, `compile_missing_query`, `compile_added_query`, `compile_column_mismatch_query`, and `compile_value_map_query`. A call that passes either raises `TypeError`. Drop the argument: the aliases were always `src` and `tgt`.

Only code that calls the compiler itself is affected. Configuration files and the command line are not.

## 0.15.0

`DataIngestor` no longer exists. `DiffEngine.run_from_configs` loads, aligns, and compares both sides in its place:

```python
from veridelta import DiffEngine, load_config

diff, source, target = load_config("veridelta.yaml")
result = DiffEngine.run_from_configs(diff, source, target)
```

`fetch_schema()` no longer exists on a connector. Read a reader's schema with `lazyframe().collect_schema()`. Probe a warehouse table with `compile_schema_probe_query(table)`, run through `execute_pushdown(sql, query_type="schema")`.

A connector of your own now subclasses one of two bases. A connector that the local engine reads subclasses `ReaderConnector`. A connector that runs compiled SQL subclasses `PushdownSession`, and defines `compiler` and `execute_pushdown()`. A reader has no `execute_pushdown`.

## 0.14.0

`run`, `validate`, and `crosswalk` exit with `3`, not `1`, when they cannot finish, such as when a file is missing. With `--json`, such a failure prints `{"error": {"type": ..., "message": ...}}` on stdout, where it printed nothing.

A CI step that read every nonzero exit as drift still fails, which is right. A script that tells drift from a failure reads `1` as drift and `3` as a comparison that did not run. The [command line](cli.md#exit-codes) page lists every exit code.

## 0.12.0

Veridelta requires Python 3.11 or later.

## 0.11.0

Four comparisons became stricter. A run can report a difference that the release before it missed:

- `%f` in `datetime_format` reads `.5` as 500 milliseconds, not 5 nanoseconds.
- A local integer tolerance uses the true difference, so a pair whose difference overflowed into a match now mismatches.
- `strict_types: true` fails a warehouse column whose type differs after normalization.
- The crosswalk thresholds must be an `int` or a `float`, and not a boolean. `min_support` must be an `int`.

## 0.10.0

- A literal `${` inside `source` or `target` is written `$${`. A single `${` names an environment variable.
- Integer and float columns compare by value, so a pair that differs only in the fraction now mismatches in a local run.
- `load_nyc_taxi` raises `DatasetError`, which `except RuntimeError` no longer catches. Catch `DatasetError`, or `VerideltaError` for every error Veridelta raises.
- The tutorial notebooks were renamed, so their old URLs return 404.

## 0.7.0

`DiffEngine.run()` and `DiffEngine.run_from_configs()` return a `DiffResult`, where they returned a `DiffSummary`. The summary is on its `summary` attribute:

```python
summary = DiffEngine(config, source_frame, target_frame).run().summary
```

`SourceType` and `output_format` accept only the formats Veridelta reads and writes. A removed name, such as `sql` or `xml`, never worked, and now fails when the configuration loads.

## 0.6.0

`cast_to` accepts only `Int64`, `Float64`, `String`, `Boolean`, `Date`, and `Datetime`. Any other name fails when the configuration loads. Before, an unknown name left the column uncast, so a typo could hide a difference.
