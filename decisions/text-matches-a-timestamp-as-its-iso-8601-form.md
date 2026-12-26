---
type: Decision
title: Text matches a timestamp as its ISO 8601 form
description: Why text against a timestamp with no timezone matches only as the ISO 8601 text of that timestamp, whichever side holds it, where the round trip of a soft cast matched no text and comparing parsed instants would match any spelling the parser reads.
status: stable
decided: 2026-12-25
generated: { by: claude-code, at: 2026-12-25T15:03:00Z }
---

**Claim:** With `strict_types: false`, text matches a timestamp with no timezone when the text is that timestamp in ISO 8601 form, `2026-01-05T10:30:00` with a `T` or a space after the date and an optional fraction whose trailing zeros do not count. Any other spelling differs, and text never matches a timestamp that carries a timezone. Text matches a time of day the same way, as `10:30:00` with an optional fraction.

**Evidence:** `written_match` in `src/veridelta/_matching.py`, and `test_text_matches_the_timestamp_it_writes_out` and `test_text_that_writes_a_timestamp_another_way_differs` in `tests/unit/test_type_drift.py`. Polars writes a timestamp to a CSV file as `2026-01-05T10:30:00.000000`, casts one to text as `2026-01-05 10:30:00.000000`, and reads one from text only with the `T`, so the round trip of `soft_cast` matched no text: a Parquet file of three rows failed against the CSV file Polars wrote from it on every row, in both directions. Both directions now pass. pandas 3 writes `2026-01-05 10:30:00` to a CSV file, and DuckDB 1.5.6 casts a timestamp to that text. Polars writes a time of day as `10:30:00.000000000` and reads none from text since 2.0, so a time column failed against its own CSV file on every row until `test_text_matches_the_time_of_day_it_writes_out` held it. Text with a second fraction, such as `10:30:00.5.0`, matches nothing.

**Alternative considered:** Parse the text with the fixed format and compare the two instants, counting every text that parses as lossless.

**Why rejected:** The parser reads `2026-1-5T10:30:00` and drops the digits of `.1234567` past the timestamp's unit, so text that holds another instant, or the date in another form, would match, which is the loss a soft cast refuses for `0010` against the integer `10`. Reading text in the zone of a timestamp that carries one would be the guess `reject_zone_guess` refuses.

**How to reverse:** Remove the call to `written_match` in `DiffEngine._build_match_expr`, which leaves the pair to `soft_cast`, and restore the paragraph under "Column types" in `docs/configuration.md`.
