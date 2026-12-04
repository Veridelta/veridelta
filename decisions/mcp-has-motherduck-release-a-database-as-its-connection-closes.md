---
type: Decision
title: The MCP server has MotherDuck release a database as its last connection closes
description: Why the hold on a MotherDuck connection sets the extension's instance cache to zero seconds, so each read on veridelta mcp opens the database again, chosen over trying a failed read again.
status: stable
decided: 2026-12-03
generated: { by: claude-code, at: 2026-12-04T01:06:00Z }
---

**Claim:** `compile_motherduck_hold` in `src/veridelta/connectors/sql.py` runs `SET GLOBAL motherduck_dbinstance_inactivity_ttl = '0s'` before SaaS mode locks the configuration. MotherDuck's extension then releases a held database as its last connection closes, and the next read on `veridelta mcp` opens it again, with the tables it has then. `veridelta run` opens MotherDuck as before.

**Evidence:** MotherDuck's extension keeps a database open for 15 minutes after its last connection closes. On 2026-12-03, run 47032358693 of the `Live Warehouses` workflow read a table just after another connection loaded it, through a database the hold had opened earlier. The read failed after 0.003 seconds: DuckDB answered that the table does not exist. Run 47038762889 read such a table by trying again for up to a minute. MotherDuck's [page on connecting](https://motherduck.com/docs/key-tasks/authenticating-and-connecting-to-motherduck/connecting-to-motherduck/) says of the setting: "Setting it to `0s` releases cached client state once the last connection closes". The extension v1.5.6-2026-11-616, loaded into DuckDB 1.5.6 with no account, answered 15 minutes for the setting, and DuckDB refused a connection with other settings once the first had closed. After the statement, a second connection to the database read zero seconds, `SET lock_configuration = true` left it so, and a connection with other settings opened 0.01 seconds after the last one closed. A plain `SET` changed the setting for its own connection alone. `TestMotherDuckHold` in `tests/integration/test_duckdb_sources.py` reads a table created between two held reads, and fails without the statement. `tests/integration/test_motherduck_hold.py` asks a live account the same under `make live`, and opens the released database with other settings. Its tests passed here against the real extension over a DuckDB file, and two of them failed without the statement. On 2026-12-04, run 47194219947 of the `Live Warehouses` workflow passed them against a live account, on `main`: a table loaded after a held read was read at the first try, and the released database opened with other settings.

**Alternative considered:** Leave the database open, and try a read again while it fails on a table that does not exist.

**Why rejected:** A table read, a schema check, and a comparison in place each read through the connection, so each would need the wait, and a table that is missing would be reported only after it. MotherDuck documents no bound on how long an open database takes to learn of a table. Opening the database again costs each read the catalog load of a first connection, and no wait.

**How to reverse:** Remove the statement from `compile_motherduck_hold`, with `test_a_later_read_finds_a_table_created_since_the_first` in `tests/integration/test_duckdb_sources.py`, and `test_a_later_read_finds_a_table_loaded_since_the_first` and `test_a_held_database_is_released_as_its_connection_closes` in `tests/integration/test_motherduck_hold.py`.
