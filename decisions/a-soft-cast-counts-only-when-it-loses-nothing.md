---
type: Decision
title: A soft cast counts only when it loses nothing
description: Why a column stored as two types matches a target value only when it converts to the source type and back to itself, and why a timestamp without a timezone is refused against one with a zone, where the engine once took whatever a lenient cast returned.
status: stable
decided: 2026-12-25
generated: { by: claude-code, at: 2026-12-25T16:59:00Z }
---

**Claim:** With `strict_types: false`, a target value of another type matches the source only when it converts to the source type and back to the value it was, and a NULL matches only a NULL. A timestamp with a timezone against one without, or against a date, raises `ConfigError`, and an integer matches a float only when the float holds the exact number. Two later records hold a decimal against a float, and text against a timestamp. A list, an array, or a struct of two types follows all of these for each value inside, and pushdown refuses such a column.

**Evidence:** `soft_cast` and `exact_match` in `src/veridelta/_matching.py`, `reject_zone_guess` in `src/veridelta/_resolution.py`, and `DiffEngine._build_match_expr` in `src/veridelta/engine.py`. `tests/unit/test_type_drift.py` holds each pair in both directions, and the `number-as-text`, `date-as-timestamp`, `empty-source-column`, and `integer-as-float` cases of `tests/integration/test_seeded_drift.py` fail on the engine before the change. Before it, a run with no rule passed the text `"n/a"` against a missing number, a timestamp against its date, `9007199254740993` against the float `9007199254740992.0`, and `09:00` without a zone against `09:00` UTC. The maintainer accepted the rule on 2026-12-25, after an audit of the engine reproduced each of these. A nested column was first converted whole, by Polars' own casts, and compared with its round trip. Polars 2 casts no text to a date, so a Parquet file's list of dates against its JSON Lines export ended in an unexpected error, and a list of `decimal(38,18)` matched a list of floats that hold other digits. `nested_match` now forms each side value by value, by the rule a column of the value's type follows. `TestNestedValues` in `tests/unit/test_type_drift.py` compares every pair of 25 plain types as two columns and inside a list, an array, a struct, and a list of structs of lists, and requires one verdict, on Polars 1.39.3 and 2.2.0. DuckDB compares a list of integers with a list of floats as floats, so `refuse_mixed_pushdown_types` refuses a nested column whose values hold two types.

**Alternative considered:** Keep the lenient cast and report each value it turned into NULL or changed as a warning beside the verdict.

**Why rejected:** The verdict would still pass, and CI reads the exit code, not a warning. The README says nothing is forgiven unless a rule says so, and a cast the user never declared forgave a whole column.

**How to reverse:** In `DiffEngine._build_match_expr`, compare the source with the converted target alone, drop the `lossless` condition and the call to `reject_zone_guess`, and pass the converted target to `null_equality`. Then restore the paragraphs under "Column types" in `docs/configuration.md`. To convert a nested column whole again, remove the call to `nested_match` there, and let `_converts` pass a list, an array, or a struct to its own shape.
