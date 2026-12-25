---
type: Decision
title: A CSV column is read as text where the other side holds text
description: Why a CSV column whose values read as numbers or booleans is read as text when the paired column of the other side is text, in a file of any format or a table, instead of converting one side for the comparison.
status: stable
decided: 2026-12-25
generated: { by: claude-code, at: 2026-12-25T15:03:00Z }
---

**Claim:** In a local comparison, `settle_csv_types` reads a CSV column as text where the paired column of the other side holds text, whether that side is a CSV file, a file of another format, or a table. It applies to each column `CSVLoader` typed by its own rule, with names paired as the comparison pairs them. A type that `schema`, `schema_overrides`, or `infer_schema` gives stays, and so does a date that `try_parse_dates` reads. A CSV column against a number or any other type keeps the type its own values give it. This extends [the rule for two CSV files](two-csv-files-settle-a-columns-type-together.md) to every side that holds text.

**Evidence:** `settle_csv_types` in `src/veridelta/_reading.py`, with `TestTextThatACsvFileWouldReadAsNumbers` in `tests/integration/test_cross_format.py` and `TestCsvTypesInAComparison` in `tests/unit/test_reading.py`. Before it, a Parquet file with the text `250.0` passed as a perfect match against a CSV file with `250.00`, in both directions, since the CSV column was read as a float and the text converted to it. A Parquet file with the text `250.00`, `true`, or `1e5` failed against the CSV file Polars wrote from it, since the float `250.0` is written back as other text. Both pairs now give the verdict the characters give, for Parquet, Arrow, Avro, JSON Lines, JSON, Excel, DuckDB, and SQLite against CSV. The other side's type comes from its schema, so the rule reads no row of it, and a CSV file with no such column is scanned as before.

**Alternative considered:** Keep the CSV column's own type, and stop with a `ConfigError` that names `schema_overrides` when it pairs with a text column.

**Why rejected:** It would stop a text column against its own export, the pair a migration check starts with, until the user typed each such column by hand. The file holds the characters, and the other side says they are text, so nothing is guessed by reading them as text. Converting either side instead cannot tell `250.0` from `250.00` once one is a float.

**How to reverse:** In `settle_csv_types`, apply the settlement only when both sides are CSV files, as `_is_csv` tells, and restore the sentence in `docs/sources.md` that a CSV file against another format keeps its own types. Remove `TestTextThatACsvFileWouldReadAsNumbers` and the tests of `TestCsvTypesInAComparison` that pair a CSV file with another format.
