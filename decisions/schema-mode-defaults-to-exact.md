---
type: Decision
title: A column on one side only stops a run unless the configuration allows it
description: Why schema_mode defaults to exact, so a run stops on a column only one side has and names it, where the old default left the column out and a warning was the other choice.
status: stable
decided: 2026-12-25
generated: { by: claude-code, at: 2026-12-25T05:24:09+00:00 }
---

**Claim:** `schema_mode` defaults to `exact`: a column on one side only stops the run with an error that names it. A looser mode is a choice the configuration writes down, or `--schema-mode` with two files.

**Evidence:** Under the old default, `intersection`, `veridelta run upper.csv lower.csv --key id` on the headers `id,NAME,AMOUNT` and `id,name,amount` compared no value and printed `PASSED (Perfect Match)`. `test_headers_that_differ_only_in_case_stop_the_run` in `tests/unit/test_cli.py` holds the new default, and `test_columns_that_differ_only_in_case_stop_both_paths_by_default` in `tests/integration/test_pushdown_parity.py` holds it for a pair compared where it is stored. With only the default changed, four tests failed: the published schema, one promotional transcript, and two engine tests, so few uses leaned on the old one. The recipe of [DR-01](../product/metrics/DR-01.md) still passes with three keys. The maintainer accepted the default before the change was written.

**Alternative considered:** Keep `intersection` as the default, and print a warning that names each column left out.

**Why rejected:** A warning goes to stderr, which `--json`, the MCP tool, and a CI job that reads the exit code never show. The run would still exit 0 on columns nobody compared, and a verdict that covers less than its reader assumes is the failure a comparison exists to prevent.

**How to reverse:** Set the default of `DiffConfig.schema_mode` in `src/veridelta/models.py` back to `"intersection"`, run `make schema`, and change the default in the Settings table of `docs/configuration.md` and the two tests named above. The lists of columns in the summary can stay.
