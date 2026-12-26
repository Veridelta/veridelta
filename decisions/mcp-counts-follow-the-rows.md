---
type: Decision
title: The MCP server's counts follow the rows, and its threat model says so
description: Why a server started without --allow-row-values returns a comparison's counts as computed and states the inference they allow, chosen over coarsening or withholding the counts there.
status: stable
decided: 2026-12-25
generated: { by: claude-code, at: 2026-12-25T06:17:21Z }
---

**Claim:** `veridelta mcp` started without `--allow-row-values` returns a comparison's counts as computed, and `docs/agents.md` states under "Threat model" the inference those counts allow.

**Evidence:** Such a server keeps row values out of what a tool returns, reads no file outside its roots and no host it was not started with, and echoes no credential from its environment. One row still passes: a first row of plain words, in a file with no header row, reads as column names, as "Controls" in `docs/agents.md` says. None of this stops an agent that can write a file under a root from inferring values from the counts `run_comparison` returns. `test_a_count_answers_whether_a_guess_matches` in `tests/unit/test_mcp_server.py` writes a one-row guess under the root, on a server started with its root alone, and reads from `column_mismatches` whether the guess equals the row. On this branch, a script that wrote one guess file per call, with a `regex_replace` rule that tests a prefix, recovered the names `Alice`, `Bob`, and `Carol` from a three-row CSV file in 332 calls to `run_configuration`. The channel needs no rule: a plain comparison with a file the agent wrote is an equality test for each row, and a key column that holds the value makes `added_count` and `removed_count` a membership answer. `run_configuration` in `src/veridelta/mcp_server.py` returns the whole `DiffSummary`. Before this record, `docs/agents.md`, `rules/security.md`, and `SECURITY.md` held no statement of the attacker or of this limit, and [the record on rows and queries](mcp-gives-no-row-without-row-values.md) refuses a query because it can count the rows that hold a value.

**Alternative considered:** On a server started without `--allow-row-values`, coarsen the counts, such as returning the verdict alone or rounded counts, or refuse a comparison whose other side the agent could have written.

**Why rejected:** Coarsening slows the inference and does not end it: the verdict alone still answers one guess a call, and the server cannot tell a file an agent wrote from one a person wrote. Every honest run would lose the counts by column that explain drift, and a change to what `run_comparison` returns for every user is the maintainer's to make with users.

**How to reverse:** To narrow the channel, have `run_configuration` in `src/veridelta/mcp_server.py` leave `column_mismatches` and the three counts out when `settings.allow_row_values` is false, or add a flag under which the tools run only configurations the operator names. Change `test_a_count_answers_whether_a_guess_matches` to expect it, rewrite the "Threat model" section of `docs/agents.md` and the bullet in `rules/security.md`, and set this record's `status` to `deprecated`.
