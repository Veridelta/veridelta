---
type: Decision
title: Pushdown refuses a set inside a class of a regular expression
description: Why a regex_replace pattern with a named class outside DuckDB, a class inside a class, or a set operator raises ConfigError in a pushdown run, where each could have been rewritten as the ASCII characters Polars reads.
status: stable
decided: 2026-12-25
generated: { by: claude-code, at: 2026-12-25T10:31:32+00:00 }
---

**Claim:** A pushdown run raises `ConfigError` for a `regex_replace` pattern whose bracket class names a class, such as `[[:alpha:]]`, in every database but DuckDB, and in every database for a class inside a class or for `&&`, `--`, or `~~` inside a class. The error names the characters to write instead.

**Evidence:** `_NAMED_CLASSES`, `_sets_in_classes`, and `SQLPushdownCompiler._refuse_sets_in_classes` in `src/veridelta/connectors/sql.py`. Polars reads `[[:alpha:]]` over ASCII, and Postgres 16.16 read it by the database's locale: with `"[[:alpha:]]+": ""` it turned `Müller 12` into ` 12` and matched that text, where a local run reports the row. With `[a[bc]]`, DuckDB 1.5.6 and Postgres both removed `c]` from `abc]x`, where Polars removes `abc`. `test_pushdown_refuses_a_named_class_that_a_database_reads_by_its_locale` and `test_pushdown_refuses_a_set_inside_a_class_that_a_local_run_reads` in `tests/integration/test_pushdown_parity.py` hold those cases. `test_duckdb_reads_a_named_class_over_ascii_as_a_local_run_does` shows DuckDB reading all 14 names as Polars does, and `test_it_agrees_on_the_characters_a_named_class_stands_for` shows the written characters reading alike in DuckDB, in Postgres, and in a local run.

**Alternative considered:** Rewrite each named class to its ASCII characters before the pattern reaches the database, since that is what Polars reads, and let the pattern run.

**Why rejected:** A rewrite must parse a class as Polars does, with its negation, its ranges, and its nesting, and a mistake there changes a verdict without a word, where a refusal cannot. The rewrite would also run unchecked in the five services no run here reaches, and it has no answer for a set operator, which no database's class syntax can express.

**How to reverse:** Remove the call to `_refuse_sets_in_classes` in `SQLPushdownCompiler._apply_regex_replace`, or add a dialect to `_NAMED_CLASS_READERS` once a parity test shows it reads every named class over ASCII.
