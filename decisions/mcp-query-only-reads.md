---
type: Decision
title: On the MCP server, a query only reads, and SQLite and MotherDuck run none
description: Why veridelta mcp runs a DuckDB file's query as SELECT statements alone and refuses a SQLite or MotherDuck query, chosen over running every statement and telling the operator that --allow-queries lets an agent write files.
status: stable
decided: 2026-12-02
generated: { by: claude-code, at: 2026-12-03T00:10:48Z }
---

**Claim:** Inside `sandboxed`, which the MCP server opens every side in, `_read` in `src/veridelta/connectors/duckdb.py` runs a statement only when DuckDB's parser names every part of it a SELECT. `_refuse_queries` in `src/veridelta/mcp_server.py` refuses a SQLite `query` and a MotherDuck `query` on any server. `veridelta run` runs a query as before.

**Evidence:** At commit 7d54310, on a server started with `--allow-queries`, a DuckDB file's query of `COPY (SELECT ...) TO 'conftest.py' (FORMAT CSV, HEADER false, QUOTE ''); SELECT * FROM t` replaced `conftest.py` under the root with text the query chose. The same wrote over the operator's own configuration, and wrote `.git/hooks/pre-commit`, and `EXPORT DATABASE 'dump'` wrote a folder. The file opens read-only and `lock_configuration` is on, and neither refuses these, since `allowed_directories` admits a write as it does a read. On a connection held as the server holds one, `EXPLAIN ANALYZE COPY ... TO` wrote its file, and `CALL enable_logging(storage = 'file', storage_path = 'logs')` wrote two log files, though `_READ_STATEMENT_KINDS` passes both kinds as a query's last statement. `query('COPY ...')` inside a SELECT is refused by DuckDB, which expects a single SELECT there. Through ConnectorX 0.4.6, a SQLite side's query of `VACUUM INTO '<path>'` wrote a copy of the database outside the roots, and a lone `ATTACH DATABASE '<path>' AS o` made an empty file there, though each read failed. A MotherDuck connection opens read-write, since a read-only one needs a read-scaling token. MotherDuck's extension v1.5.6-2026-11-616, loaded into DuckDB 1.5.6 with no account, lists table functions that a SELECT names in its FROM clause, among them `md_drop_database`, `md_update_database_share`, and `get_md_token`, so the parser's check holds no query there to reading. None was called. `TestRunConfiguration` in `tests/unit/test_mcp_server.py` asks DuckDB and ConnectorX first that each statement writes, then shows the tool refusing it with nothing written.

**Alternative considered:** Run every statement, and say in the docs that `--allow-queries` lets an agent write files under the roots.

**Why rejected:** A host can ask its user before an agent edits a file, and a query would write the same file with no such question, through a flag whose help speaks only of reading. A SQLite query writes outside the roots, and a MotherDuck query can change what the account holds, and no flag of the server allows either.

**How to reverse:** Remove the loop over `parsed_statements` in `_read` and the SQLite and MotherDuck branch of `_refuse_queries`, with their tests and the sentences about them in `docs/agents.md`, `docs/cli.md`, `docs/upgrading.md`, and `rules/security.md`. Run a MotherDuck query again only once the server refuses each function of the extension that does more than read, and a test against a live account shows it.
