---
type: Decision
title: A JSON file is read once more to find a boolean among numbers
description: Why the JSON loader reads each field that holds a number a second time, as text, and stops on a boolean there, instead of trusting Polars' one reading or checking only files that hold a boolean.
status: stable
decided: 2026-12-25
generated: { by: claude-code, at: 2026-12-25T19:25:00Z }
---

**Claim:** `JSONLoader` reads each field of a JSON file that holds a number once more, with its numbers as text, and stops with a `ConnectorError` where one of them reads `true` or `false`. It does so in the field, or in a list or an object inside it at any depth, with or without a type from `schema` or `schema_overrides`. A field read as `String` passes, since it holds both kinds as text. The error names the field and no value.

**Evidence:** `_hold_json_numbers` in `src/veridelta/_reading.py`, with `TestFieldsOfTwoKinds` in `tests/unit/test_reading.py`. On Polars 1.39.3 and 2.2.0, `pl.read_json` types a field that holds `5` in one record and `true` in another as `Int64` and reads `[5, 1]`, with no error. It does the same for a float, for an integer past 64 bits, in a field of an object, and in a list. Two files, one with `true` and one with `1`, passed as a perfect match. `pl.scan_ndjson` stops on the same records. Read with `schema={"v": pl.String}`, the field gives `"5"` and `"true"`, so a boolean is the one value that reads as `true` or `false` there. On a file of 1,000,000 records and 97 MB, the second reading took 0.7 s to 0.9 s after a first of 1.5 s, on four cores. On another of 1,000,000 records and 141 MB, where four fields of eight hold numbers, it took 1.6 s to 1.8 s after a first of 1.7 s to 2.0 s, so the cost runs from half of the first reading to all of it. A run on a pair of the larger files took 9.0 s to 9.1 s, where the release before took 4.3 s to 4.7 s.

**Alternative considered:** Read the file's bytes first, and take the second reading only where they hold `true` or `false`.

**Why rejected:** A file with one real boolean column, which is the common case, pays the second reading all the same. The loader would also open the file itself, and so word a missing or unreadable file another way than the reader does. Reading fewer fields saves little: one field alone took 0.67 s of the 0.76 s that three took, since parsing the file is the cost.

**How to reverse:** Remove the call to `_hold_json_numbers` in `JSONLoader.load`, and the tests of `TestFieldsOfTwoKinds` that read a JSON array. Then restore the sentences on the second reading in `docs/sources.md` and `docs/upgrading.md`. A boolean among numbers in a JSON array then reads as `1` or `0` again.
