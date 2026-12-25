---
type: Decision
title: A CSV column is a number only when no value loses text as one
description: Why Veridelta decides each CSV column's type itself, from every value in the file, instead of reading every column as text or keeping Polars' inference from 100 rows.
status: stable
decided: 2026-12-25
generated: { by: claude-code, at: 2026-12-25T06:36:00+00:00 }
---

**Claim:** `CSVLoader` reads a CSV file once as text and gives a column a numeric type only when every value in the whole file is written back unchanged by that type. A leading zero before another digit, a leading plus sign, or a digit past what the type holds keeps the column text. Trailing zeros after a decimal point and the case of a boolean are not kept. A type the user gives through `schema`, `schema_overrides`, `infer_schema`, or `infer_schema_length` wins for the columns it covers.

**Evidence:** `column_types` in `src/veridelta/_csv_types.py` holds the rule, and `tests/unit/test_reading.py` holds it to each case and to a property test with Python's decimal arithmetic as the oracle. Under Polars 2.2.0's own inference, `00123` is read as `123`, so two files that differ only in leading zeros printed `PASSED (Perfect Match)`. The rule reports zeros the source holds and the target lost. Zeros only the target holds still match, since the engine converts a target value to the source column's type, which this record does not settle. `0.12345678901234567891` and `0.12345678901234567899` are read as one float. A column that turns to text past row 100 stops the run, with advice to set `ignore_errors`, under which both sides read as empty and match. On a pair of files with 1,000,000 rows and 8 columns, `veridelta run` took 2.6 to 3.3 seconds before and 3.6 to 3.9 seconds after, over four interleaved runs on one machine.

**Alternative considered:** Read every CSV column as text, and compare numbers only where a rule casts the column with `cast_to`.

**Why rejected:** Every amount would be compared as text, so `10.50` against `10.5` would differ, and a tolerance would apply to nothing until the user wrote a cast for each numeric column. A first run on two CSV files would report drift that is not there, which costs trust in the same way a false match does. The other option, keeping Polars' inference and describing it in the docs, leaves the false match in place for a user who has not read that page.

**How to reverse:** In `CSVLoader.load` in `src/veridelta/_reading.py`, return `pl.scan_csv(config.path, **options)` with `infer_schema_length` unset, and remove `src/veridelta/_csv_types.py`, `TestCsvTypes` in `tests/unit/test_reading.py`, and the section "How CSV types are read" in `docs/sources.md`.
