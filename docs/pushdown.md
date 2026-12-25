# Pushdown

Pushdown compares two tables inside the database that stores them. Veridelta compiles the comparison to SQL, runs it there, and reads back counts and primary keys instead of rows.

Every rule gives the same verdict in place as in a local run, on the cases the parity suite covers. The suite runs each case both ways, on written cases and on generated ones, and compares the two results. [Differences from a local run](#differences-from-a-local-run) lists every difference known, and a difference it leaves out is a bug to report.

The suite runs in DuckDB, Postgres 16, and SQL Server 2022 on every change, and it has passed in a live MotherDuck account. It has not yet run in live BigQuery, Databricks, Redshift, Snowflake, Azure SQL, or Synapse services. There the SQL is compiled and checked as text, and no verdict has been compared with a local one. The maintainer tests those as time allows. If you use pushdown on one of them, [open an issue](https://github.com/Veridelta/veridelta/issues/new/choose) with what you saw, whether it worked or not, and that warehouse moves to the front.

## When a comparison is pushed down

A pair of warehouse tables is always compared in place. Both sides must use the same warehouse and the same connection, and name two different tables:

| `type` | Fields that must match on both sides |
| :--- | :--- |
| `snowflake` | `account`, `user`, `warehouse`, `database`, `schema_name`, `role`, `password` |
| `databricks` | `server_hostname`, `http_path`, `access_token`, `catalog`, `schema_name` |
| `bigquery` | `project`, `dataset`, `location`, `credentials_path`, `maximum_bytes_billed` |

Naming the same table on both sides raises `ConfigError`, since a table compared with itself always matches. A warehouse paired with any other kind of source, or with a different warehouse, raises `ConnectorError`.

Database and DuckDB sources are read into memory and compared locally. Two Postgres, SQL Server, or Redshift tables on one server, or two tables in one DuckDB database, are compared in place when both set `pushdown`; see [Postgres](#postgres), [SQL Server, Azure SQL, and Synapse](#sql-server-azure-sql-and-synapse), [Redshift](#redshift), and [DuckDB and MotherDuck](#duckdb-and-motherduck).

## Statements

A pushdown run issues these statements:

1. A zero-row column probe, a duplicate key check, and a `COUNT(*)` for each side. A side that parses a column with `datetime_format` gets one more: a count of the values the format does not fit. In DuckDB and Postgres, the same statement counts the values a `cast_to` cannot convert; see [Casts](#casts).
2. The changed rows: an inner join that finds mismatches.
3. The added rows, found only in the target, and the removed rows, found only in the source.
4. A tally of mismatches per column. It is skipped when no column is compared.

With `pushdown_sample_rows` set, one more statement fetches a sample of the changed rows with their values; see [Row samples](#row-samples). With `--baseline`, one more statement per 200 accepted changed rows fetches a match flag per compared column for those rows, and no values; see [Baselines](#baselines).

These counts fill every `DiffSummary` field, `column_mismatches` included. `threshold`, `match_rate_percentage`, and the drift report mean what they mean in a local run.

A statement the database refuses stops the run with a `ConnectorError`, exit code 3. The probe and the check of the server read no row, so their error carries what the database said, such as a missing table or a refused login. Every other statement reads rows, and a database can quote a value or part of the statement in its message: DuckDB names the text a cast cannot convert. That error names the statement and leaves the message out, as a local run names a column and a count and never a value. To read the message, set the `veridelta.connectors` logger to `DEBUG`; see [Logging](sources.md#logging).

The duplicate key check costs one grouped scan of each table over its normalized keys. A key that repeats raises `DataIntegrityError` before any count or join runs, as a local run refuses repeated keys.

The count of values a `datetime_format` does not fit costs one scan of the table. It runs first, and a count above zero raises `DataIntegrityError` with the column, the side, and the count, as a local run does. The warehouse parse reads such a value as NULL, and two NULLs match, so without the count a wrong format would pass the column.

## Columns

The column probes check [`schema_mode`](configuration.md#schema-mode) and the primary keys before any comparison runs, and raise `ConfigError` on a violation. The default mode, `exact`, stops a run when a column is on one table only. A looser mode stops it when no column is left to compare besides the primary keys. Rules that select columns by `pattern` match against the probed names before any SQL is compiled. The summary names the columns compared and the ones left out, as [a local run's does](results.md#what-a-verdict-covers).

A statement holds a column's name only when the name is ASCII letters, digits, and underscores, and starts with no digit. A primary key or a compared column with any other name, such as `order date`, raises `ConnectorError` before any statement runs. The error names each such column and its side. Give the column `ignore: true`, compare a view that renames it, or compare locally. A column that a rule ignores, or that only one side holds, can have any name.

Probed names are compared exactly as the compiler quotes them, with no case folding. Write names in the case the warehouse stores them; Snowflake stores unquoted names in uppercase. `normalize_column_names` cannot change that: pushdown raises `ConfigError` if the setting would rename a stored column. For two columns that differ only in case, the schema error names the pair, and a rule with `rename_to` on the source column compares them.

## Rules in SQL

All nine transform stages compile for compared columns, and stages 1 to 7 for primary keys. One setting is refused everywhere: `min_jaro_winkler_similarity` raises `ConfigError` before any comparison runs. Snowflake's `JAROWINKLER_SIMILARITY` ignores case and returns a whole number from 0 to 100, and Databricks has no Jaro-Winkler function. Neither can reproduce a local verdict. Postgres and Redshift also refuse `datetime_format` and `max_levenshtein_distance`, SQL Server refuses those two and `regex_replace`, and DuckDB refuses `max_levenshtein_distance`; see [Postgres](#postgres), [SQL Server, Azure SQL, and Synapse](#sql-server-azure-sql-and-synapse), [Redshift](#redshift), and [DuckDB and MotherDuck](#duckdb-and-motherduck).

### Edit distance

`max_levenshtein_distance` compiles to Snowflake's `EDITDISTANCE`, Databricks' `levenshtein`, or BigQuery's `EDIT_DISTANCE`, which count characters as a local run does. A warehouse run needs no `fuzzy` extra. Postgres, SQL Server, Redshift, and DuckDB refuse the setting, each for its own reason.

### Text in SQL

Write `regex_replace` patterns, `value_map` entries, and text `null_values` as you would for a local run. Each is escaped for the warehouse's string literals, so a backslash in `\.` or `\N` and the apostrophe in `O'Brien` arrive intact. Do not double them yourself. On Databricks, each `$` is written as `\u0024`, so Spark cannot replace text such as `${env:HOME}` with a variable's value.

Escaping keeps the text, but each warehouse runs its own regular expression engine. Capture group references in a replacement, written as Polars reads them, are rewritten in the warehouse's spelling, such as `\1` on Snowflake, BigQuery, DuckDB, and Postgres. Refer to groups by number, 0 to 9. No warehouse can refer to a group by name in a replacement, so a named reference raises `ConfigError`. That includes `$1a`, which Polars reads as the group named `1a`.

A pattern that holds `\d`, `\w`, `\s`, `\b`, or the capital form of one raises `ConfigError` before any statement runs. A local run reads these over every script: `ü` is a word character, a full-width `１` is a digit, and a no-break space is a space. DuckDB reads each as ASCII, so `\W` removed the `ü` of `Müller` there and matched text a local run reports. Write the characters out instead, which both read alike:

| Class | Write |
| :--- | :--- |
| `\d` | `[0-9]` |
| `\w` | `[A-Za-z0-9_]` |
| `\s` | `[ \t\n\r\f\v]` |
| `\D`, `\W`, `\S` | The same class after `^`, as in `[^0-9]`. |
| `\b`, `\B` | The characters beside the word, such as a space or the start of the text. |

Add the letters your data holds to the class, as in `[A-Za-zÀ-ÿ0-9_]`. To keep the Unicode reading, compare locally.

A class named inside a bracket class, such as `[[:alpha:]]`, raises `ConfigError` the same way, in every database but DuckDB. A local run reads each name over ASCII, so `ü` is no letter there. Postgres reads most of them by the database's locale, so `[[:alpha:]]+` removed the `ü` of `Müller` there and matched text a local run reports. DuckDB reads each name over ASCII too, so it takes the pattern as written. Elsewhere, write the characters out:

| Class | Write | Class | Write |
| :--- | :--- | :--- | :--- |
| `[:alpha:]` | `A-Za-z` | `[:alnum:]` | `0-9A-Za-z` |
| `[:digit:]` | `0-9` | `[:word:]` | `0-9A-Za-z_` |
| `[:lower:]` | `a-z` | `[:upper:]` | `A-Z` |
| `[:space:]` | ` \t\n\r\f\v` | `[:blank:]` | ` \t` |
| `[:xdigit:]` | `0-9A-Fa-f` | `[:punct:]` | ``!-/:-@\[-`{-~`` |
| `[:print:]` | ` -~` | `[:graph:]` | `!-~` |
| `[:cntrl:]` | `\x00-\x1F\x7F` | `[:ascii:]` | `\x00-\x7F` |

So `[[:alpha:]_]` becomes `[A-Za-z_]`, and `[[:^digit:]]` becomes `[^0-9]`.

A class inside a class, such as `[a-z[0-9]]`, raises `ConfigError` in every database, DuckDB included. So does `&&`, `--`, or `~~` inside a class. A local run reads a class inside a class as a set of its own, and those three as the intersection, the difference, and the symmetric difference of two sets. A database reads the characters themselves, so `[a[bc]]` there removes `c]` from `abc]` where a local run removes `abc`. Write one class that lists its characters. Put a backslash before a `[`, `&`, `-`, or `~` that stands for itself, as in `[\[\]]`.

A `.` reads any character but a line break, as in a local run. Postgres reads a `.` as any character, so pushdown writes each one there as `[^\n]`, unless the pattern sets the `s` flag.

Any other syntax goes to the warehouse as written, and its engine reads less of it than Polars: Postgres has no `\z`, and DuckDB no `\u00e9`. A pattern the engine cannot read fails the statement with a `ConnectorError`.

Postgres, SQL Server, Redshift, and DuckDB compare text character by character, whatever collation a column or the database declares. Snowflake, Databricks, and BigQuery compare text with their own `=`. A column there under a collation that ignores case or accents can match text that a local run reports. No run has checked those three services for it. Compare such a column locally until one has.

`whitespace_mode` strips the same characters in every warehouse as in a local run: spaces, tabs, line breaks, no-break spaces, and the rest of Unicode's whitespace.

`pad_zeros` compiles to an expression that keeps the sign in front and never truncates. A bare `LPAD` would pad in front of a minus sign, giving `0-12` where a local run gives `-012`, and would cut characters past the width.

### Dates and timezones

`datetime_format` is translated directive by directive into the warehouse's own format language, from a fixed table. `%Y-%m-%d` becomes `YYYY"-"MM"-"DD` on Snowflake and `yyyy'-'MM'-'dd` on Databricks, whose parser reads Java `DateTimeFormatter` patterns.

The table covers `%Y`, `%m`, `%d`, `%H`, `%M`, `%S`, `%f`, `%z`, and `%%`, separated by spaces or any of `-` `/` `:` `.` `,` `_` `T`. Any other directive raises `ConfigError`, since an untranslated directive would fit no value.

Each database parses with its own function, which can read other text than Polars does. DuckDB reads no sign before a year, no space in place of a leading zero, and no second `60`, all of which a local run reads. Under a format that starts or ends with a space, DuckDB also reads less than a local run: nothing under one that starts with a space, and only a value with whitespace at its end under one that ends with a space. Such a value stops a pushdown run as one the format does not fit, where a local run compares it. DuckDB's parser also reads whitespace after the date, which Polars reads only under a format that ends with a space. Under any other format, Veridelta counts such a value as one the format does not fit, on both paths. What the Snowflake, Databricks, and BigQuery parsers read beyond the format has not been compared in a live run.

`timezone` emits no SQL. In a local run it rewrites only a column's timezone label, and every later cast and comparison reads the underlying UTC instant, so it cannot change a verdict. Warehouses have no per-column label to rewrite, and Spark's `TIMESTAMP` is a bare instant. Functions that look equivalent shift the value to a wall clock time instead, which would make pushdown disagree with a local run. The rule's precondition still holds: a column that is not a timezone-aware timestamp once `pad_zeros` and `datetime_format` apply raises `ConfigError`, as it does locally. Text parsed with a `%z` format is aware, and text parsed without one is naive.

A local run reads the day and the hour of a timestamp with a timezone in UTC. In place, a cast reads them in the time zone of the session, which a user, a role, or an account sets. DuckDB's session is set to UTC, and Postgres moves the timestamp to UTC inside the statement. The time zone of a Snowflake, Databricks, or Redshift session is not set and not checked: no run has reached those services, so no setting of theirs is known to give the local result. There, a `cast_to: Date` or `cast_to: Datetime` on a timestamp with a timezone follows the session's zone, as does text a rule writes from one. Set the session's time zone to UTC for the user that runs the comparison, or compare such a column locally.

### Casts

`cast_to` meets the same checks in place as in a local run. A cast the column's type cannot take, such as text to `Boolean`, raises the same `ConfigError` before any statement runs. A value the cast cannot convert stops the run with the same `DataIntegrityError`, which counts the values and quotes none.

A database's own cast reads more than Polars does. DuckDB rounds the text `1.5` to the integer `2`, and DuckDB and Postgres both read `7` between two spaces as `7`. So DuckDB and Postgres count the values that do not convert before they compare. The count covers text, and a float, a decimal of more than 18 digits, or an unsigned 64-bit integer cast to `Int64`. It costs one scan of the table.

The count reads text as a number or a date in fewer forms than a local cast does:

| `cast_to` | Text pushdown reads | Text only a local run reads |
| :--- | :--- | :--- |
| `Int64` | Digits with an optional sign, within 64 bits. | None. |
| `Float64` | Digits with an optional sign, a decimal point, and an exponent of up to three digits. | `inf`, `NaN`, and a longer exponent. In Postgres, also a number past `1e308` or nearer zero than `1e-307`, which Polars reads as infinity or zero. |
| `Date` | `2026-01-05`. | A day or month without its zero, as in `2026-1-5`, and a leading space or `+`. |
| `Datetime` | `2026-01-05T10:30:00`, with up to six fraction digits. | A seventh to ninth fraction digit, the second `60`, and a leading space. |

Text in the last column stops a pushdown run with the `DataIntegrityError`, since each database reads it another way or not at all. Map it to null with `null_values`, or compare locally.

Snowflake, Databricks, BigQuery, SQL Server, and Redshift raise `ConfigError` for a `cast_to` that turns text into `Int64`, `Float64`, `Date`, or `Datetime`. No run has shown which text their casts read. Cast the column to `String` instead, which compares the text as written, or compare locally. On those five, a number past the 64-bit range fails the statement instead of being counted.

Every backend refuses a cast that a database converts another way than Polars, with a `ConfigError` before any statement runs:

- A date, a timestamp, or a time of day cast to `Int64` or `Float64`, and a number or a boolean cast to `Date` or `Datetime`. Polars reads a date as a count of days and a timestamp as a count of microseconds. A database refuses the cast or counts another unit.
- A time of day or binary data written as text, by `cast_to: String` or `pad_zeros`. Polars writes a time of day without its fraction, and binary data as the text its bytes spell.
- A float or a timestamp written as text, by `cast_to: String` or `pad_zeros`, unless both sides hold that one type. Polars writes the float one as `1.0` and Postgres as `1`, and Polars writes a timestamp with every fraction digit where a database drops the zeros. Each value still has one text, so two columns of one such type reach the local verdict. Beside text or another type they would not.

Convert such a column in a view, or compare locally.

## Differences from a local run

- **Artifacts hold primary keys only**, since the comparison SQL never selects whole rows. They are written as `added_rows_pks_only`, `removed_rows_pks_only`, and `changed_rows_pks_only`, so they cannot be mistaken for local artifacts, which hold whole records. A [row sample](#row-samples), when requested, is written as `changed_rows_sample`.
- **A column of two different types is refused unless both are numeric.** A local run converts the target to the source type, and counts a value only when it converts back to itself. A database converts one side by its own rules, so the text `"10.0"` against the integer `10`, or a date against a timestamp, could reach another verdict. Pushdown raises `ConfigError` before reading a row, naming each such column. Give it a `cast_to` that brings both sides to one type, or set `strict_types` to fail it; [Upgrading](upgrading.md#0330) shows both, and [Casts](#casts) says what a cast reads. Two numeric types still compare by value. A list, an array, a struct, or a map counts as two types where a value inside does, numbers included. A database converts the whole value by its own rules, where a local run compares each value inside: DuckDB takes the integer list `[9007199254740993]` for the float list `[9007199254740992.0]`. No `cast_to` names a nested type, so compare such a column locally. A list against an array of one type still compares in place.
- **A decimal against a float is refused unless the column has a tolerance.** So is an integer that 64 signed bits cannot hold, such as an unsigned 64-bit one. A local run matches a decimal with the float that writes as it, and such an integer only when the float holds the exact number. A database rounds the decimal or the integer to a float first, by its own rules. Give the column a tolerance or a `cast_to`, set `strict_types`, or compare locally. Any other integer is compared with a float as a 64-bit integer, so `9007199254740993` differs from the float `9007199254740992.0`, as in a local run.
- **A timestamp with a timezone against one without is refused**, as a local run refuses it; see [Column types](configuration.md#column-types).
- **`--save-baseline` is refused**, since the run holds keys alone and cannot say which columns differ on a changed row. `--baseline` works; see [Baselines](#baselines).
- **A decimal at the very edge of a `relative_tolerance` can match in place and differ locally.** A database computes the limit as an exact decimal, so `0.77` is within a tenth of `0.70`. A local run computes the limit in floating point, where a tenth of `0.70` is `0.06999999999999999`, and reports the pair. One step further from the edge, both agree.
- **`case_insensitive` lowercases with the database's own `lower`**, which differs from Polars for a few letters. In DuckDB and Postgres, `İ` becomes `i` where Polars writes `i` and a combining dot, and a final `Σ` becomes `σ` where Polars writes `ς`. So `İ` against `i` matches in place and differs locally, and `ΟΔΟΣ` against `οδος` differs in place and matches locally.
- **Some values only one path reads.** A `datetime_format` reads the text its parser reads; see [Dates and timezones](#dates-and-timezones). Only pushdown reads a Postgres `numeric` that holds `NaN`, or a DuckDB `HUGEINT` of 39 digits, and a local read stops on either. Each of these stops one path with an error and changes no verdict.
- **A text-to-number or text-to-date `cast_to` is refused outside DuckDB and Postgres**, and `regex_replace` refuses the classes each database reads its own way, by letter, by name, or as a set inside a class; see [Casts](#casts) and [Text in SQL](#text-in-sql).
- **Each database's section adds its own.** [BigQuery](#bigquery), [Postgres](#postgres), [SQL Server](#sql-server-azure-sql-and-synapse), [Redshift](#redshift), and [DuckDB](#duckdb-and-motherduck) each list what differs there.
- **Where no live run has compared the two paths, a difference may be unlisted.** On Snowflake, Databricks, and BigQuery, text compares with the database's own `=`, so a column's collation or trailing spaces can decide a match. A session's time zone follows the account there and on Redshift. A numeric `null_values` entry against a 32-bit float column, and text a date parser reads beyond its format, are checked in DuckDB and Postgres only.
- **`strict_types` compares the types the driver reports** for each side, after normalization. It fails every row of a column whose two types differ, as a local run does. These are the driver's types, not the declared ones. Snowflake's `NUMBER(38,0)`, for one, arrives as a decimal, so `strict_types` passes it against a `NUMBER(38,0)` column and fails it against a `FLOAT`.

## BigQuery

The SQL has not yet run in a live BigQuery. BigQuery differs from the other warehouses in three ways a comparison can notice:

- `datetime_format` cannot use `%f`, since BigQuery spells fractional seconds only as part of the seconds. A format with `%z` parses to an aware timestamp, and one without it to a naive one, as in Polars.
- Comparing columns of different types fails the statement instead of converting one side. Give such a pair a `cast_to`, or set `strict_types`.
- `GEOGRAPHY` and `JSON` columns cannot be compared. Mark them `ignore`.

## Postgres

Two Postgres tables on one server can be compared where they are stored, instead of being read into memory. Set `pushdown: true` on both sides:

```yaml
source:
  type: database
  uri: postgresql://analyst@sales-db.internal:5432/sales
  password: ${SALES_DB_PASSWORD}
  table: legacy.orders
  pushdown: true

target:
  type: database
  uri: postgresql://analyst@sales-db.internal:5432/sales
  password: ${SALES_DB_PASSWORD}
  table: modern.orders
  pushdown: true

primary_keys: ["order_id"]
```

Veridelta then runs each statement inside Postgres through ConnectorX, as in a warehouse, and only counts and primary keys come back. Everything above applies, with these additions:

- Both `uri` values start with `postgresql://` or `postgres://` and match, as do both `password` values, so one connection reaches both tables. Each side names a `table`; a `query` cannot be compared in place. SQL Server and Redshift have their own sections below. Other databases are always read and compared locally.
- Set `pushdown` on both sides or on neither. A pair where only one side sets it raises `ConfigError` instead of reading both.
- Text is compared character by character, whatever the column's type or collation. Postgres' own `=` compares a `citext` column without case, a `character(n)` column without its padding, a `jsonb` column by its parsed value, and text under a nondeterministic collation by that collation's rules. Veridelta reads each text column as the text a local run reads, and compares it under the `C` collation, for values and for keys. `case_insensitive` and `whitespace_mode` still forgive what they name.
- A `character(n)` column keeps its padding, with `pushdown` and without. A local read returns `a` in a `character(5)` column as `a` and four spaces, and pushdown compares the same five characters. So `character(5)` against `character(10)`, or against `varchar`, differs on every padded value. Give the column `whitespace_mode: right` to forgive the padding.
- A `jsonb` column compares as the text Postgres writes it as, so `{"a": 1.0}` differs from `{"a": 1}`, as in a local run. A `json` column compares as the text it stores. A local read parses each `json` document and writes it again, so it forgives spacing and key order that pushdown reports.
- A `numeric` column that holds `NaN` compares in place, where Postgres counts one `NaN` as equal to another and different from every number. A local read stops on it, since a decimal has no `NaN`; see [Reading and types](sources.md#reading-and-types).
- A `regex_replace` pattern that sets `(?i)` pairs each letter with its upper and lower case, by the database's locale. A local run folds case as Unicode does, so `(?i)k` there also reads the Kelvin sign `K`, which Postgres leaves.
- A `regex_replace` pattern that can match in more than one way at one place takes the longest match in Postgres, and the first one in a local run. A local run tries each alternative, and each count of a repetition, in the order written. So `Inc|Inc\.` removes `Inc` from `Acme Inc.` locally and `Inc.` in Postgres, where the pair then matches `Acme ` and a local run reports it. `x*(xy)?` removes `xx` from `xxy` locally and all of it in Postgres. A pattern whose first quantifier is lazy, such as `a+?b*`, takes the shortest match in Postgres instead. Veridelta does not detect such a pattern. Write the longer alternative first, as in `Inc\.|Inc`, or an optional ending, as in `Inc\.?`, and a class in place of a lazy quantifier, as in `<[^>]*>` for `<.*?>`. Those read alike in both. DuckDB takes the first match, as a local run does.
- The server must read string literals by the SQL standard, which is the Postgres default (`standard_conforming_strings` on). Veridelta checks before the first statement and raises `ConnectorError` if it is off, since a backslash in a value would otherwise be read as an escape.
- Two more session settings are checked with it, since a role or a database can change either. `extra_float_digits` must be 1 or more, the default since Postgres 12: at 0, Postgres writes `0.1 + 0.2` as the text `0.3`. `DateStyle` must be `ISO`, the default, so a date written as text reads `2026-01-05`. Veridelta raises `ConnectorError` otherwise.
- The session's time zone changes no verdict. A `cast_to: Date` or `cast_to: Datetime` reads a `timestamptz` in UTC, as a local run does, whatever zone the role or the server sets.
- `datetime_format` and `max_levenshtein_distance` raise `ConfigError` before any statement runs. Postgres has no date parse that returns NULL for text it cannot read, so one bad value would fail the whole statement, where a local run counts such values. Its `levenshtein` needs the `fuzzystrmatch` extension and refuses text longer than 255 characters. Leave `pushdown` off to compare such columns locally; `veridelta validate` warns about both.
- After the column probes, one catalog query per table reads the declared precision and scale of each `numeric` column, which a local read also keeps. `strict_types` tells `numeric(10, 2)` from `numeric(12, 4)`, and `pad_zeros` or `cast_to: String` writes seven in a `numeric(20, 0)` column as `7` with or without `pushdown`.
- A `numeric` declared without a precision, with one above 38, or with a negative scale has the type ConnectorX reads it as: `Decimal(38, 10)`. Turned into text, seven in such a column is `7` with `pushdown` and `7.0000000000` without it.
- Primary keys and row samples come back through ConnectorX too. A `numeric` value among them is rounded to ten decimal places, and one with more than 18 digits before the decimal point fails the statement.

## SQL Server, Azure SQL, and Synapse

Two tables on one SQL Server, Azure SQL, or Azure Synapse connection can be compared where they are stored. Set `pushdown: true` on both sides of an `mssql://` source:

```yaml
source:
  type: database
  uri: mssql://analyst@sales-db.internal:1433/sales?encrypt=true
  password: ${SALES_DB_PASSWORD}
  table: legacy.orders
  pushdown: true

target:
  type: database
  uri: mssql://analyst@sales-db.internal:1433/sales?encrypt=true
  password: ${SALES_DB_PASSWORD}
  table: modern.orders
  pushdown: true

primary_keys: ["order_id"]
```

An `mssql://` URI cannot tell the three apart, so Veridelta writes one dialect for all of them. It uses only the T-SQL that a Synapse dedicated SQL pool runs. Everything above applies, with these additions:

- The server is SQL Server 2022 or later, Azure SQL Database, Azure SQL Managed Instance, or a Synapse dedicated SQL pool. The SQL has run in SQL Server 2022 only. Sign-in uses a user and a password; Microsoft Entra ID sign-in is not supported yet.
- Both `uri` values match, as do both `password` values, so one connection reaches both tables. Each side names a `table`; a `query` cannot be compared in place.
- Text is compared character by character, whatever the columns' collation. The default collation ignores case and accents, and `=` ignores trailing spaces under every collation. So Veridelta compares text under a binary collation, with one character appended to keep trailing spaces. `case_insensitive` and `whitespace_mode` still forgive what they name.
- Before the first statement, Veridelta checks that the server reads its SQL as written. A string literal must come back unchanged. `NULL` joined with text must stay `NULL`, as it does while `CONCAT_NULL_YIELDS_NULL` is on. The binary collation must tell case, accents, and trailing spaces apart. `LTRIM` and `RTRIM` must take the characters to strip, as they do from SQL Server 2022. A failed check raises `ConnectorError`.
- `regex_replace`, `datetime_format`, and `max_levenshtein_distance` raise `ConfigError` before any statement runs. Synapse and SQL Server before 2025 have no `REGEXP_REPLACE` and no edit distance function. `TRY_CONVERT` reads a fixed list of numbered styles, not a format string. Leave `pushdown` off to compare such columns locally; `veridelta validate` warns about all three.
- `pad_zeros` and `cast_to: String` raise `ConfigError` on a `FLOAT` or `REAL` column. SQL Server writes a float as text with six significant digits, so two different numbers could become the same text. `veridelta validate` warns about both.
- A value with a backslash before a line break, in `value_map` or `null_values`, raises `ConfigError`. Inside a string literal, SQL Server reads that pair as a line continuation and drops both.
- ConnectorX reads every `DECIMAL` as `Decimal(38, 10)`, with or without `pushdown`, so `strict_types` cannot tell `DECIMAL(10, 2)` from `DECIMAL(12, 4)`. Turned into text by `pad_zeros` or `cast_to: String`, seven in a `DECIMAL(10, 2)` column is `7.00` with `pushdown` and `7.0000000000` without it. Two columns of different scales can then differ with `pushdown` and match without it, never the other way round.
- A local read rounds each `DECIMAL` to ten decimal places, as ConnectorX reads it, while `pushdown` compares the stored values. Two values that differ only past the tenth place differ with `pushdown` and match without it.
- A `DATETIMEOFFSET` value is compared at the instant it holds, with or without `pushdown`.
- Primary keys and row samples come back through ConnectorX too, so a `DECIMAL` key arrives as `Decimal(38, 10)`.

## Redshift

Two tables on one Redshift cluster or Serverless workgroup can be compared where they are stored. Set `pushdown: true` on both sides of a `redshift://` source:

```yaml
source:
  type: database
  uri: redshift://analyst@analytics.123456789012.us-east-1.redshift-serverless.amazonaws.com:5439/dev
  password: ${REDSHIFT_PASSWORD}
  table: legacy.orders
  pushdown: true

target:
  type: database
  uri: redshift://analyst@analytics.123456789012.us-east-1.redshift-serverless.amazonaws.com:5439/dev
  password: ${REDSHIFT_PASSWORD}
  table: modern.orders
  pushdown: true

primary_keys: ["order_id"]
```

The SQL has not yet run in a live Redshift. Everything above applies, with these additions:

- Sign-in uses a database user and a password. To sign in with IAM, pass temporary credentials from `aws redshift get-cluster-credentials`, or `aws redshift-serverless get-credentials`, as the user and `password`.
- Both `uri` values match, as do both `password` values, so one connection reaches both tables. Each side names a `table`; a `query` cannot be compared in place.
- Redshift stores names in lowercase unless `enable_case_sensitive_identifier` is on. Write column names and keys in lowercase.
- Text is compared character by character, under `COLLATE(…, 'case_sensitive')` with one character appended. Redshift ignores trailing spaces when it compares text, and a database can be created to ignore case. `case_insensitive` and `whitespace_mode` still forgive what they name.
- Before the first statement, Veridelta checks that the server reads its SQL as written. A string literal holding a backslash must come back unchanged, since Redshift reads backslash escapes and Veridelta doubles each backslash. `NULL` joined with text must stay `NULL`. Exact text must tell case and trailing spaces apart. NaN must equal NaN. Each trim must strip the whitespace a local run strips. A failed check raises `ConnectorError`.
- `datetime_format` and `max_levenshtein_distance` raise `ConfigError` before any statement runs. Redshift's `TO_TIMESTAMP` fails on a value it cannot read, where a local run counts such values, and Redshift has no edit distance function. Leave `pushdown` off to compare such columns locally; `veridelta validate` warns about both.
- `regex_replace` reads its pattern as PCRE, the closest Redshift has to a local run's regular expressions. Its replacement must be plain text. One that refers to a group, or holds `$` or a backslash, raises `ConfigError`, since Redshift documents no syntax for either.
- `pad_zeros` and `cast_to: String` raise `ConfigError` on a `REAL` or `DOUBLE PRECISION` column. Redshift writes a float as text with 15 significant digits unless `extra_float_digits` says otherwise, so two different numbers could become the same text.
- A `CHAR` column keeps its padding when read locally, and drops it when Redshift turns it into text. Compare a `CHAR` column with `whitespace_mode: right`, or keep `pushdown` off.
- A local read rounds each `DECIMAL` to ten decimal places, as ConnectorX reads it, while `pushdown` compares the stored values. Primary keys and row samples come back through ConnectorX too, rounded the same way.

## DuckDB and MotherDuck

Two tables in one DuckDB file or MotherDuck database can be compared inside DuckDB, instead of being read into memory. Set `pushdown: true` on both sides:

```yaml
source:
  type: duckdb
  database: warehouse.duckdb
  table: legacy.orders
  pushdown: true

target:
  type: duckdb
  database: warehouse.duckdb
  table: modern.orders
  pushdown: true

primary_keys: ["order_id"]
```

Veridelta opens one connection, the same way a local read does, and runs each statement there. A file opens read-only and reads other files only from its own folder, except on Windows, where DuckDB's own check of the folder does not hold; see [DuckDB files](sources.md#duckdb-files). Every session reads time in UTC; see [DuckDB and MotherDuck](sources.md#duckdb-and-motherduck). Everything above applies, with these additions:

- Both sides name a `table`, and their `database` and `motherduck_token` values match, so one connection reaches both tables. Write `database` the same way on both sides, since `./warehouse.duckdb` and `warehouse.duckdb` count as different. A `query` cannot be compared in place.
- Set `pushdown` on both sides or on neither. A pair where only one side sets it raises `ConfigError` instead of reading both.
- `max_levenshtein_distance` raises `ConfigError` before any statement runs. DuckDB's `levenshtein` counts UTF-8 bytes, not characters, so `é` against `e` is two edits where a local run counts one. MotherDuck runs the statement in its own service, which counted two edits in a live run on 2026-11-25 and one on 2026-12-03. Leave `pushdown` off to compare such columns locally; `veridelta validate` warns about it.
- Text is compared character by character, under `COLLATE C`. A column declared `COLLATE NOCASE` or `COLLATE NOACCENT`, or a `default_collation` setting, makes DuckDB's own `=` ignore case or accents, and the collation follows a value through every function. `case_insensitive` still forgives case.
- A `UUID` or a `JSON` column is text to a local run, so pushdown reads it as `VARCHAR` before any rule or comparison, for values and for keys. A `JSON` column compares as the text it stores.
- A `HUGEINT` value of 39 digits compares in place. A local read stops on it, since DuckDB hands the column to Polars as a decimal of 38 digits. Under a tolerance, the statement stops where a step of the comparison passes a `HUGEINT`: two integers further apart than its range, its least value, or a `UHUGEINT` past it beside another `UHUGEINT`. Two `UHUGEINT` columns under a tolerance stop on any row whose target value is the smaller one too, since DuckDB subtracts no unsigned integer below zero. Beside a decimal, a `HUGEINT` of 39 digits stops the statement with or without a tolerance. A local run of two files measures each of these.
- A `HUGEINT` column beside a `UHUGEINT` column is compared as `DOUBLE`, with or without a tolerance, since DuckDB converts the two to a float to compare them. So two values that differ only past 2**53 match in place, as `9007199254740993` and `9007199254740992` do, and a local run reports them. Under a tolerance, a `UHUGEINT` past a `HUGEINT` stops the statement only where the source holds it. Cast one of the columns in a view, so both hold one type, or leave `pushdown` off.
- The column probe reads the type of every column, ignored ones included. A column that Polars cannot read, such as an `INTERVAL`, fails the probe. Compare a view that casts it, such as to `VARCHAR`.
- The parity suite passed against a live MotherDuck account on 2026-10-16, every case reaching the local run's verdict ([run](https://github.com/Veridelta/veridelta/actions/runs/38974225978)).

### Files larger than memory

A local run joins the two sides in memory, so the memory it needs grows with their rows. DuckDB writes the part of a join that does not fit into a temporary folder. So two Parquet files too large for a local run can be compared inside DuckDB, through two views in one DuckDB file. This route needs the `duckdb` extra.

Create the DuckDB file once, in the folder that holds the Parquet files or above it, with one view for each file:

```python
import duckdb

with duckdb.connect("/data/compare.duckdb") as connection:
    connection.execute(
        "CREATE VIEW legacy AS SELECT * FROM read_parquet('/data/legacy.parquet')"
    )
    connection.execute(
        "CREATE VIEW modern AS SELECT * FROM read_parquet('/data/modern.parquet')"
    )
```

Then name each view as a `table`, and set `pushdown: true` on both sides:

```yaml
source:
  type: duckdb
  database: /data/compare.duckdb
  table: legacy
  pushdown: true

target:
  type: duckdb
  database: /data/compare.duckdb
  table: modern
  pushdown: true

primary_keys: ["id"]
```

`veridelta run` then compares the two files inside DuckDB, under the rules and the limits of this section:

- Write each file's whole path in its view. A relative path in a view, like a relative `database`, resolves from the folder the command runs in.
- The Parquet files sit in the DuckDB file's folder or under it, since the file reads no other folder.
- DuckDB uses up to 80% of the memory it finds before it writes to disk, and Veridelta sets no other limit. The temporary folder sits in the system's temporary folder, and needs room for what did not fit.
- The route lowers the memory a comparison needs. It does not remove the limit.

This route was measured on 2026-12-25, on generated Parquet files of 40 million rows and four columns a side, with 4% of the rows changed. Without a limit, the local run used 4.6 GB and this route 3.7 GB. Under a memory limit of 3 GB, and again of 2 GB, the operating system stopped the local run, and this route finished and reported the drift the files were generated with. Under 1 GB, it stopped both. These are one machine's figures for one shape of data, and no limit to plan by: wider rows and more drift need more.

## Baselines

`veridelta run --baseline accepted.json` works on a pair compared in place as it does on a local run: the drift the file lists leaves the counts, the verdict, the artifacts, and the reports, and `accepted_count` says how many rows it accepted. Added and removed rows are accepted from the keys the run already reads back. A changed row needs one more fact, which columns differ on it, so one more statement per 200 accepted changed rows fetches a match flag per compared column for those rows alone. No value leaves the warehouse, and a row the file names that does not differ returns nothing.

Each key in the file reaches SQL as an operand of the key's stored type: an integer as itself, text as a quoted literal through the dialect's escapes, and a date or a timestamp, written as text in the file, as a `CAST` of that text. A baseline with a key column of any other type, such as a decimal, raises `ConnectorError`.

`--save-baseline` still needs a local run, since a pushdown run holds no differing columns to write; see [Accepting drift](cli.md#accepting-drift).

## Row samples

A pushdown run reads back counts and keys, so its report can say which rows changed but not how. Set `pushdown_sample_rows` to see values for some of them:

```yaml
primary_keys: ["order_id"]
pushdown_sample_rows: 50
```

After the counts, one more statement fetches up to that many changed rows, lowest keys first, so the same tables give the same sample. Each row holds its keys and, for every compared column, `{column}_source`, `{column}_target`, and `{column}_is_match`, as a local run's changed rows do. The values are the ones the comparison saw, after every rule up to the comparison itself, and each flag is the result that decided the row. The counts do not change, because the sample comes from the same changed rows.

The sample reaches these places:

- the HTML report, whose changed rows table shows it in place of the bare keys;
- `DiffResult.changed_sample`;
- with `output_path` set, a `changed_rows_sample` artifact;
- with `--markdown-max-rows` above 0, the [Markdown summary](results.md#markdown-summary), which the [CI integrations](ci.md) post as a pull request comment.

It never reaches a log line or the `--json` summary. Values do leave the warehouse, though, and the GitHub Action uploads the HTML report as a workflow artifact. Set `pushdown_sample_rows` only where everyone who can open the report may read the data. `0`, the default, fetches nothing.
