---
type: Decision
title: Two CSV files settle a column's type together
description: Why a column that one CSV file's values make text is read as text in the other file too, instead of each file keeping its own type and the engine converting one side.
status: stable
decided: 2026-12-25
generated: { by: claude-code, at: 2026-12-25T08:23:13+00:00 }
---

**Claim:** When both sides of a local comparison are CSV files, `settle_csv_types` reads a column as text on both sides where it is text on one, for each column `CSVLoader` typed by its own rule, with names paired as the comparison pairs them. A type that `schema`, `schema_overrides`, or `infer_schema` gives stays.

**Evidence:** `settle_csv_types` in `src/veridelta/_reading.py`, called by `DiffEngine._on_sources` and by the schema check of `validate --schemas`. Before it, `printf 'id,zip\n1,123\n' > a.csv; printf 'id,zip\n1,00123\n' > b.csv; veridelta run a.csv b.csv --key id` printed `PASSED (Perfect Match)`, since the engine converted the target's text to the source's `Int64`. With `+1.00`, `10.50`, and `3` against `1.00`, `10.50`, and `3`, it reported 3 changed rows, since the float `10.5` is written `10.5`. Both now report the one cell that differs, from either side: `TestCsvTypesInAComparison` in `tests/unit/test_reading.py` runs each pair both ways. The second scan types no value again, so a pair with no such column costs nothing more.

**Alternative considered:** Leave each file its own types, and make the engine compare a text column with a number column without converting either, so the loader stays one file at a time.

**Why rejected:** A number has lost its text by the time the engine holds it: `10.50` and `10.5` are one float, so the engine cannot say whether the cell matched the text `10.50` on the other side. It could only report every such row or none, and the first is drift that is not in the files.

**How to reverse:** In `DiffEngine._on_sources` and `DiffEngine._local_schema_findings` in `src/veridelta/engine.py`, pass the loaded frames on without `settle_csv_types`, and remove the function, `CSVLoader.with_text`, and the tests of `TestCsvTypesInAComparison` that run a pair both ways.
