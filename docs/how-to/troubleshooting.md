# Troubleshooting

Each section starts from what you see, then gives the cause and the change that fixes it. A command that cannot finish exits `3`. It prints the error's type and message on stderr, and with `--json`, as one object on stdout; see [Exit codes](../cli.md#exit-codes).

## Find the cause first

- `veridelta validate -c veridelta.yaml` checks the file without reading a row. With `--schemas`, it also reads each side's columns and checks every rule against them.
- The error's type says where to look. A `ConfigError` is in the configuration, a `ConnectorError` comes from a source, and a `DataIntegrityError` comes from the data. Any other type is a bug: please [report it](https://github.com/Veridelta/veridelta/issues).
- `-v` logs each file opened, each connection, and each statement on stderr.

## An extra is not installed

```text
Reading the source needs the optional 'snowflake' extra, which is not installed. Install it with: pip install 'veridelta[snowflake]', or with uv: uv add 'veridelta[snowflake]'
```

The core package reads files. Every other kind of source, and Excel files, reads through an optional extra. Install the one the message names, with `pip install 'veridelta[snowflake]'`, or with `uv add 'veridelta[snowflake]'` in a uv project. `veridelta validate` reports every missing extra without connecting. When an extra is installed and one module it reads through is not, the message names that module, as in `could not import the module 'pyarrow'`, and the same command installs it. [Sources](../sources.md) names the extra for each kind of source.

## A primary key repeats

```text
DataIntegrityError
Primary keys ['id'] are not unique in SOURCE dataset. Found 2 duplicate rows. Clean your data before diffing.
```

The keys together must name one row on each side. Two causes are common:

- The key is incomplete. An order line needs `order_id` and `line_no`, not `order_id` alone. List every key column in `primary_keys`.
- A rule on a key column made two keys one. `case_insensitive` reads `A1` and `a1` as the same key, and the check runs after the rules.

To see the repeated keys, read the side with Polars:

```python
import polars as pl

frame = pl.read_csv("legacy.csv")
print(frame.filter(frame["id"].is_duplicated()))
```

## Every row is added and removed

```text
Added:         2
Removed:       2
Changed:       0
```

No key pairs, since each side spells its keys another way, such as `A1` against `a1`, or `7` against `007` in text. Rules on a key column apply before rows are paired. Give the key the rule that makes both sides spell it one way, such as `case_insensitive: true`, `whitespace_mode: both`, or `pad_zeros: 3`. See [Primary keys](../configuration.md#primary-keys).

Two CSV files get there when one writes its keys as plain numbers and the other writes any key with a leading zero or a space. Both files then read the key as text, and the run warns:

```text
WARNING veridelta.engine: Read the primary key 'id' of the csv file 'legacy.csv' as text, since the other csv file writes a key there that is no plain number, such as one with a leading zero or a space. Rows pair only where both files write a key with the same characters. A rule on the key, such as pad_zeros or whitespace_mode, makes both sides write it one way.
```

## A row with an empty key is added and removed

A row whose primary key is NULL pairs with no row, since a NULL equals nothing. A file compared with itself then reports one row removed and one added for each such row. This is a known limit: the run does not stop on a NULL key, as it stops on a repeated one. Leave the rows out where the side is read, such as with a database `query`, or fill the key there. See [Primary keys](../configuration.md#primary-keys).

The match rate reads 0% in this case. The mismatch ratio counts added and removed rows over the source rows, so it can exceed 1. The rate never goes below 0%.

## A key holds two types

```text
Configuration Error
Rows pair only on keys of one type, or of two integer or two float types, and these primary keys hold two other types: 'id' (String in the source, Int64 in the target). Give each a rule with cast_to, such as cast_to: Int64, so both sides hold one type.
```

Two exports often type one key differently. A CSV with padded keys, such as `" 1"`, reads them as text, where a Parquet file stored integers. Give the key a rule with `cast_to`, and trim it first if it is padded. The error names the type to cast to, which is the type of the side that is not text, such as `Date` for a date key against text:

```yaml
rules:
  - column_names: [id]
    whitespace_mode: both
    cast_to: Int64
```

Pushdown refuses the same keys with the same message, an integer key against a float key among them.

## Most values in a column differ

One systematic difference is the usual cause: rounding, case, padding, a placeholder for NULL, or a code for each value. `veridelta suggest` and `veridelta crosswalk` find these, with the evidence for each rule they propose. [From drift to rules](from-drift-to-rules.ipynb) walks through both.

A column stored as two types compares as [Column types](../configuration.md#column-types) says: two numbers by exact value, and any other pair by converting the target to the source type, where a value matches only when it converts back to itself. So text that writes a number another way than a float writes itself differs from it, such as the text `20` against the float `20.0` in two Parquet files: give the column a `cast_to: Float64`. A CSV file is spared this against a text column, where its own column is read as text.

## A value does not fit a date format

```text
Column 'placed_at' sets datetime_format='%d/%m/%Y', but 3 values do not fit it in the source dataset. Correct the format, or map such values to null with null_values.
```

A `datetime_format` reads every value of the column that is not NULL, and stops on one it does not fit. Read as NULL, such values would match each other, and a format that swaps the day and the month would pass the column. The error counts the values and quotes none, so look at the column in the dataset it names.

Where the format is wrong, correct it. Where the column holds a placeholder such as `N/A` beside its dates, list the placeholder in the rule's `null_values`, which compares it as null. Values in two formats need one format in the data, or a `regex_replace` that rewrites one form into the other before the parse.

When each side writes its dates its own way, such as `2026-01-05` in the source and `01/05/2026` in the target, one format fits one side alone, and correcting it moves the stop to the other side. The error then says that every value of the other side fits. Keep the format for the side it fits, and read the other side as dates where it is read. A format applies only to a side that holds the column as text, so a side read as dates skips it:

```yaml
source:
  path: legacy.csv
  options:
    schema_overrides:
      placed_at: Date
target:
  path: modern.csv
primary_keys: [order_id]
rules:
  - column_names: [placed_at]
    datetime_format: "%m/%d/%Y"
```

## Only one side of a timestamp carries a timezone

When one side stores a time zone and the other does not, the run stops with a `ConfigError` that names the column and both types. Veridelta assumes no zone for the side without one, since a wrong guess shifts every value by whole hours.

If the side without a zone holds UTC, give the column a `cast_to: Datetime`. It reads the zoned side in UTC and drops the zone, so a `09:00` without a zone matches `09:00` UTC, and differs from `09:00` in New York, which is `14:00` UTC.

If the side without a zone holds local time, export it with its zone. Where it is text, parse it with a `datetime_format` that reads the offset, such as `%Y-%m-%dT%H:%M:%S%z`. A `timezone` rule converts zoned timestamps only, and refuses a column without a zone; see [Dates and timezones](../rules.md#dates-and-timezones).

## Two long numbers in a JSON file match

A JSON or JSON Lines field that holds a fraction in any record is read as 64-bit floats, whole. Each number there with more than about 17 significant digits becomes the nearest float, and so does a whole number past 2**53 in such a field. Two numbers that differ past that digit then match, such as `0.12345678901234567891` against `0.12345678901234567892`, or `9007199254740993` against `9007199254740992` beside a `2.5`. This is a known limit: the same values in two CSV files are compared exactly. Write such a number as a string in the file, as [How JSON, JSON Lines, and Excel types are read](../sources.md#how-json-json-lines-and-excel-types-are-read) says.

## A SQLite read fails, or its numbers drift

- `sqlite:///legacy.db` names `/legacy.db`, at the root of the file system. Write the full path after `sqlite://`, such as `sqlite:///srv/data/legacy.db`.
- `Cannot infer type from null for SQLite` names a column declared without a type, whose first rows are NULL. Declare its type, or select it with a `CAST` in a `query`.
- A column declared `NUMERIC` arrives as `Float64`. A value a float cannot hold exactly, such as one computed as `0.1 + 0.2`, then differs from the same decimal on the other side. A small `absolute_tolerance`, such as `0.000001`, forgives that and nothing a person would see.
- `validate --schemas` reads no rows, so it shows such a `NUMERIC` column as `String`, where a run reads `Float64`.

[Databases](../sources.md#databases) lists how each declared type arrives.

## A CSV file reads as one column

The symptom is a missing primary key whose error lists one column, such as `'id;status'`. The file separates its fields with another character than a comma. Name it in the file's options:

```yaml
source:
  path: data/legacy_export.csv
  options:
    separator: ";"
```

The Polars name is `separator`. An option from another tool, such as `delimiter`, stops the load with an error that names the right one.

## A CSV file is not UTF-8

The run stops with `is not UTF-8 text`. Exports from Excel on Windows and from older systems are often written in Windows-1252 or Latin-1. Name the encoding in the file's options:

```yaml
source:
  path: data/legacy_export.csv
  options:
    encoding: windows-1252
```

Such a file is read whole into memory and must be on this machine. For a large file, or one in object storage, convert it first: `iconv -f WINDOWS-1252 -t UTF-8 legacy_export.csv > legacy_utf8.csv`.

## Codes with leading zeros differ

A ZIP code or an account number written `00123` on one side and `123` on the other is a difference, and the report lists it, whichever side holds the zeros. A CSV column that holds a leading zero is read as text, and a CSV column is read as text wherever the other side holds text there, so nothing is lost before the comparison. In a primary key, `00123` and `123` are two keys, so the row is reported once as removed and once as added. [How CSV types are read](../sources.md#how-csv-types-are-read) gives the whole rule.

When the zeros carry no meaning, say so in a rule. [`pad_zeros`](../rules.md#zero-padding) pads both sides to one width:

```yaml
rules:
  - column_names: [zip]
    pad_zeros: 5
```

## A numeric column holds text on some rows

A CSV column of numbers with one `N/A` far down the file is read as text, whole. Each value is then compared as text, and a tolerance on the column has no effect. `veridelta run` and `validate --schemas` warn about such a tolerance, and the warning says why the file reads the column as text: a value that is no number, or one that would lose a leading zero, a plus sign, or digits as a number.

Declare the text that stands for a missing value, and the column is a number again:

```yaml
source:
  path: data/legacy_export.csv
  options:
    null_values: ["N/A"]
```

The `ignore_errors` reader option is refused. It reads every value that does not parse as missing, on both sides, and two missing values match.

## A tolerance stops the run on a long decimal

```text
Unexpected System Error
ComputeError: overflow in decimal subtraction: result doesn't fit Decimal(38, 20)
```

A tolerance subtracts the two values. Two decimals, or a decimal and an integer, are subtracted as a decimal of 38 digits at the longer of their two scales. A value with more digits before the point than that leaves room for does not fit: a whole number of 20 digits beside a `decimal(38, 20)` is such a pair. Polars 2 stops the run with this error, or with `division by zero Decimal`. Polars before 2.0 reports the pair as a difference, or stops too. Give the column a `cast_to: Float64`, which measures both sides as floats, to about 16 digits:

```yaml
rules:
  - column_names: [amount]
    cast_to: Float64
    absolute_tolerance: 0.01
```

Two integers never stop a run this way: their difference is measured at any width. Without a tolerance, the two columns compare by exact value, and nothing is subtracted.

## A column is on one side only

```text
EXACT schema match failed: only the source has 'Amount' and 'tax_code'; only the target has 'amount'. These would pair if case and spacing were ignored: 'Amount' with 'amount'. Set normalize_column_names: true to compare them, or give each of these source columns a rule with rename_to. To leave a column out, give it a rule with ignore: true. To compare only the columns both sides have, set schema_mode to intersection in the configuration, or pass --schema-mode with two files. Either way the report names each column left out.
```

The default [`schema_mode`](../configuration.md#schema-mode), `exact`, stops a run when a column is on one side only, since no value in such a column can be compared. Decide for each column the error names:

- **The same data under two names.** For names that differ only in case or spacing, set `normalize_column_names: true`. For any other pair, give the source column a rule with `rename_to`.
- **A column the comparison does not need**, such as a load timestamp. Give it a rule with `ignore: true`.
- **A column the migration adds or drops on purpose.** Set `schema_mode` to `allow_additions`, `allow_removals`, or `intersection`. With two files and `--key`, pass `--schema-mode`.

The summary and every report then name each column left out, under [What a verdict covers](../results.md#what-a-verdict-covers).

## No column would be compared

```text
No column would be compared: besides the primary keys, no column is left to compare, since only the source has 'AMOUNT' and 'NAME'; only the target has 'amount' and 'name'. These would pair if case and spacing were ignored: 'AMOUNT' with 'amount', 'NAME' with 'name'. Set normalize_column_names: true to compare them, or give each of these source columns a rule with rename_to. To compare the primary keys alone, give each of these columns a rule with ignore: true.
```

A looser `schema_mode` leaves out each column on one side only. Here that leaves only the primary keys, so a run would pass without comparing a value. The usual cause is headers that differ in case or spacing, which the error names pair by pair and `normalize_column_names: true` pairs. To compare the keys alone on purpose, give each column the error names a rule with `ignore: true`.

## A rule does nothing

```text
warning: Neither side has a column named 'vv', so the rules that name it do nothing. Check the spelling.
```

`veridelta validate --schemas` warns about a rule that names a column neither side has. Without `--schemas`, it reads no columns, so it cannot tell. With `normalize_column_names`, write the names in lower case.

```text
warning: rules[0] sets absolute_tolerance on 'placed_at', which holds Date in the source and Date in the target, so the setting does nothing there. It loosens only a column whose source holds numbers, or one that cast_to turns into numbers.
```

`validate --schemas` also warns about a setting the column's types skip, where the rule names the column. A tolerance applies to numbers, and `case_insensitive`, `whitespace_mode`, `regex_replace`, and `value_map` to text. Remove the setting, or give the column the `cast_to` the warning names. One warning is given under a rule with a `pattern` too: a `datetime_format` that reads one side alone, since `try_parse_dates` read the other side's dates first. [How CSV types are read](../sources.md#how-csv-types-are-read) says what to change.

```text
warning: rules[2] names 'amount', which rules[0] governs, so its settings do nothing for that column. One rule governs each column: merge the two.
```

`validate` warns about a second rule for one column, with or without `--schemas`. The first rule that names the column governs it, so move the settings of the other into it.

`veridelta run` prints both warnings on stderr, as lines that start with `WARNING veridelta.engine:`.

## Pushdown refuses a column of two types

A comparison inside a database refuses a column whose two sides hold two types, unless both are numeric, since the database would convert one side by its own rules. Give the column a `cast_to`, or set `strict_types`; [Upgrading](../upgrading.md#0330) shows both. It refuses a decimal against a float too, unless the column has a tolerance. A list, an array, a struct, or a map whose values hold two types takes no `cast_to`: compare such a column locally, with `pushdown: false`. See [Differences from a local run](../pushdown.md#differences-from-a-local-run).
