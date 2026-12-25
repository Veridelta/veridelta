---
type: Decision
title: Pushdown casts only what a database converts as Polars does
description: Why pushdown counts the values a cast cannot read in DuckDB and Postgres, and refuses every cast no run has checked, where it once ran the database's own cast and took its result.
status: stable
decided: 2026-12-25
generated: { by: claude-code, at: 2026-12-25T07:58:24+00:00 }
---

**Claim:** A pushdown run applies `cast_to` only where the database reaches the value Polars reaches. DuckDB and Postgres count the values that do not convert and stop on them, as a local run does. Snowflake, Databricks, BigQuery, SQL Server, and Redshift refuse to cast text to a number or a date. Every backend refuses a cast that a database converts another way than Polars, such as a date to a number, or a float to text beside a column of another type.

**Evidence:** `_CAST_TEXT_CHECKS` and `_conversion_test` in `src/veridelta/connectors/sql.py`, and `_enforce_cast_preconditions` in `src/veridelta/_pushdown.py`. Before the change, DuckDB 1.5 rounded the text `1.5` to the integer `2`, DuckDB and Postgres 16 read `7` between spaces as `7` and the text `yes` and `true` as one boolean, and a timestamp cast to text matched text a local run reports. Each is a case of `TestCastParity` in `tests/integration/test_pushdown_parity.py`, which runs in DuckDB and Postgres. The fuzzed cases in `tests/integration/parity_strategies.py` cast every column type, and 2,000 of them reached the local verdict in DuckDB 1.5.6 and in Postgres 16.16 on 2026-12-25. No such run exists for the five other backends.

**Alternative considered:** Validate text on every backend with its own safe cast, such as `TRY_CAST` on Snowflake, Databricks, and SQL Server and `SAFE_CAST` on BigQuery, and keep each database's own writing of a float or a timestamp as text.

**Why rejected:** A safe cast returns NULL only for text the database cannot read, and each database reads other text than Polars, so a column of `1.5` or of padded numbers would still pass. A pattern beside the cast closes that gap only where a run has checked it, and no run can reach those five services from this repository yet.

**How to reverse:** Add the dialect to `_CAST_TEXT_CHECKS` in `src/veridelta/connectors/sql.py` with a test that a live run has passed, and drop `cast_to` from its `REFUSED_RULES` in the test harness. To allow a refused pair of types, add it to `_sql_casts` in `src/veridelta/_pushdown.py` with a case in `TestCastParity`.
