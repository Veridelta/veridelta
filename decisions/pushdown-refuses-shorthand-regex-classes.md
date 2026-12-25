---
type: Decision
title: Pushdown refuses the shorthand classes of a regular expression
description: Why a regex_replace pattern with \d, \w, \s, or \b raises ConfigError in a pushdown run, where the pattern once went to the database as written or could have been rewritten as a Unicode class.
status: stable
decided: 2026-12-25
generated: { by: claude-code, at: 2026-12-25T08:09:45+00:00 }
---

**Claim:** A pushdown run raises `ConfigError` for a `regex_replace` pattern that holds `\d`, `\w`, `\s`, `\b`, or the capital form of one, and the error names the explicit class to write, such as `[0-9]`. A local run still reads them.

**Evidence:** `_SHORTHAND_CLASSES` and `SQLPushdownCompiler._refuse_shorthand` in `src/veridelta/connectors/sql.py`. Polars reads these classes over every script, and DuckDB 1.5 reads them as ASCII: with `"\\W": ""`, DuckDB turned `Müller` into `Mller` and matched `M?ller`, where a local run reports the row. `test_pushdown_refuses_a_shorthand_class_that_a_local_run_reads` in `tests/integration/test_pushdown_parity.py` holds that case and three more, and `test_it_agrees_on_explicit_classes_over_text_outside_ascii` shows that the explicit classes read accented letters, digits of other scripts, and a no-break space alike in DuckDB 1.5.6, in Postgres 16.16, and in a local run.

**Alternative considered:** Rewrite each class for the database, as `[\p{L}\p{N}_]` for `\w` where the engine has Unicode properties, so that the pattern keeps its Unicode reading in place.

**Why rejected:** Postgres has no `\p{...}`, its own `\w` follows the database's locale, and no run can reach the five other services, so the rewrite would be checked on one engine of seven. A class inside brackets and a word boundary also have no rewrite that a test here could hold to the local result.

**How to reverse:** Remove the call to `_refuse_shorthand` in `SQLPushdownCompiler._apply_regex_replace`, or drop a letter from `_SHORTHAND_CLASSES` once a parity test shows a dialect reads it as Polars does.
