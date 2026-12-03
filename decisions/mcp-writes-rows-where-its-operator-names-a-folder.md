---
type: Decision
title: The MCP server writes rows where its operator names a folder, and has no default one
description: Why a run on veridelta mcp writes the rows that differ only under --output-dir or, with --allow-row-values, under a root, chosen over a default folder that every server writes to.
status: stable
decided: 2026-12-02
generated: { by: claude-code, at: 2026-12-02T23:37:32Z }
---

**Claim:** On `veridelta mcp`, a run writes the rows that differ only under the folder `--output-dir` names, or under a root on a server started with `--allow-row-values`. The server has no default folder, and without `--allow-row-values` it does not start when that folder lies under a root or holds one.

**Evidence:** `_refuse_rows_written_elsewhere` and `Settings.__post_init__` in `src/veridelta/mcp_server.py` hold the rule. At commit 7d54310, `run_comparison` on a server with no flag wrote `removed_rows.ndjson` under the roots, and an agent with file tools of its own read every row there, as [the record on rows without the flag](mcp-gives-no-row-without-row-values.md) says. `Path("~/rows/run").resolve()` gives `<working directory>/~/rows/run`, so the artifact writer expands no `~`. A check that expanded it passed `output_path: ~/rows/run` as the home folder's while the rows landed under the first root. `TestRunConfiguration` and `TestSettings` in `tests/unit/test_mcp_server.py`, and `TestMCPCommand` in `tests/unit/test_cli.py`, pin each case, with `Path` asked first.

**Alternative considered:** Write to a default folder on every server, such as `.veridelta/rows` under the first root or a folder in the home directory, so an agent's configuration can set `output_path` with no flag.

**Why rejected:** A default under a root puts the rows where the agent's own file tools read them, which is the gap the earlier record closed. A default anywhere else writes sensitive rows to a disk location nobody chose, and an agent that learns the path from a message may read it. Only the person who starts the server knows which folder the agent cannot read.

**How to reverse:** Remove `output_dir` from `Settings`, with `_row_folders`, `_written_under`, and `_refuse_rows_written_elsewhere` in `src/veridelta/mcp_server.py`, and `--output-dir` from `_add_mcp_arguments` in `src/veridelta/cli.py`. Restore the two checks of `output_path` in `_runnable`, and remove the tests and the sentences about the flag in `docs/agents.md`, `docs/cli.md`, `docs/upgrading.md`, and `rules/security.md`.
