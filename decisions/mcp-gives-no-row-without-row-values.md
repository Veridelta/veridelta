---
type: Decision
title: Without --allow-row-values, the MCP server writes no rows and runs no query
description: Why veridelta mcp refuses output_path on a server started without --allow-row-values, and does not start with --allow-queries alone, chosen over leaving both as they were and telling the operator in the docs.
status: stable
decided: 2026-12-02
generated: { by: claude-code, at: 2026-12-02T23:37:32Z }
---

**Claim:** On `veridelta mcp` started without `--allow-row-values`, `_runnable` refuses a configuration that sets `output_path`, before a row is read, unless it points under the folder `--output-dir` names, as [the record on that folder](mcp-writes-rows-where-its-operator-names-a-folder.md) says. `Settings` refuses `allow_queries` without `allow_row_values`, so `veridelta mcp --allow-queries` exits with code 3 unless `--allow-row-values` is given too. `veridelta run` writes and queries as before.

**Evidence:** At commit 7d54310, `run_comparison` on a server with no flag wrote `removed_rows.ndjson`, the rows the target lacks, to an `output_path` the configuration chose under the roots. An agent that writes its own configurations has file tools, and reads that file with them, so the rows of a table on another machine reach it though no tool returned one. A later call read the files back too: `output_path: out.csv` with `output_format: ndjson` made a folder whose file opens on a row, and `describe_schema` on `path: out.csv` returned that row as column names. A server started with `--allow-queries` alone returned values as column names from a query. `PIVOT people ON ssn USING count(*)` in a DuckDB file came back in `run_comparison`'s message as `The columns read are: 'id', 'name', '123-45-6789', '987-65-4321'`. `SELECT * FROM read_csv('people.csv', skip = 2, header = true)`, one SELECT, named its columns `2`, `Alan Turing`, and `987-65-4321`, and any query counts the rows that match a guess. `TestRunConfiguration`, `TestSettings`, and `TestRowsAsNames` in `tests/unit/test_mcp_server.py`, and `tests/unit/test_cli.py`, pin each refusal.

**Alternative considered:** Keep writing `output_path` and running queries on any server, and say in `docs/agents.md` that both give an agent row values.

**Why rejected:** The docs then promise that a tool returns a value from the data only with the flag, while two settings an agent writes hand it every row. An operator who withholds the flag to keep rows out of a model's context has no way to see that a configuration undid it.

**How to reverse:** Remove the `output_path` refusal in `_runnable` and the `allow_queries` check in `Settings.__post_init__` in `src/veridelta/mcp_server.py`, with their tests and the sentences about them in `docs/agents.md`, `docs/cli.md`, `docs/upgrading.md`, `rules/security.md`, and the help of both flags in `src/veridelta/cli.py`. Then hold the name of a folder a run makes, so no path that ends in `.csv` can name it, as the record on column names says a folder there is read.
