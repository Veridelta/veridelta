---
type: Decision
title: On Windows, the MCP server holds a MotherDuck connection with DuckDB's own settings
description: Why veridelta mcp on Windows disables DuckDB's file system on a MotherDuck connection in place of SaaS mode, chosen over refusing every MotherDuck side there.
status: stable
decided: 2026-12-03
generated: { by: claude-code, at: 2026-12-04T01:06:00Z }
---

**Claim:** Where DuckDB's folder check does not hold, on Windows, `_hold` in `src/veridelta/connectors/duckdb.py` runs `compile_motherduck_hold(saas_mode=False)`: the time zone, the release, and the statements of `compile_duckdb_sandbox` for no folder and no other file, which disable DuckDB's file system on this machine. `_is_held` then also asks DuckDB for the files of an empty pattern, and the server reads no table unless DuckDB refuses that by the file system's name. On Linux and macOS the hold is SaaS mode, as before.

**Evidence:** On Windows, DuckDB 1.5 reads `c:..\x.csv` as a name under the working directory, and resolves a share path, which reaches the machine it names, before it refuses it, as [the record on DuckDB files](mcp-duckdb-opens-no-other-file-on-windows.md) says. SaaS mode leaves that check in charge. It fails once `disabled_filesystems = 'LocalFileSystem'` is set, and its lock refuses the setting afterwards, so the two do not combine. MotherDuck's extension v1.5.6-2026-11-616, loaded into DuckDB 1.5.6 with no account, took each statement of this hold. After it a table read. A view over a CSV file, `read_text`, `glob`, `COPY`, `ATTACH`, and `INSTALL` each failed with `File system LocalFileSystem has been disabled by configuration`, and `LOAD` and `SET enable_external_access = true` failed too. DuckDB answers an empty string for `current_setting('disabled_filesystems')` whether the setting is set or not, so the read-back is `SELECT count(*) FROM glob('')`. That query answers 0 with the file system on, and `Cannot access file` with external access off alone. `TestMotherDuckHoldWithoutFolders` in `tests/integration/test_duckdb_sources.py` runs the hold on every system against a database in memory. `TestMotherDuckSides` in `tests/integration/test_mcp_windows_paths.py` runs it on Windows, against share, device, and drive-relative paths. `TestMotherDuckHoldWithoutFoldersLive` in `tests/integration/test_motherduck_hold.py` asks a live account on Linux, with the folder check said not to hold. Its tests passed here against the real extension over a DuckDB file. On 2026-12-04, run 47194219947 of the `Live Warehouses` workflow passed them against a live account on Linux: a table read, a comparison in place ran, and a read of a CSV file, a `glob`, a `COPY`, and an `ATTACH` each failed with DuckDB's refusal by the file system's name. No run has the real extension on Windows.

**Alternative considered:** Keep refusing every MotherDuck side on a Windows server, and send the user to `veridelta run`.

**Why rejected:** An agent on Windows then compares no MotherDuck table. The refusal waited for a hold that refuses a file before DuckDB resolves its path, and a disabled file system is that hold, as it is for a DuckDB file there. If MotherDuck's extension needs that file system on Windows, the read fails with DuckDB's error, and nothing is read that the refusal kept back.

**How to reverse:** In `_open_motherduck`, raise a `ConnectorError` where `_FOLDERS_HOLD` is false, before the connection opens. Remove the `saas_mode` argument of `compile_motherduck_hold`, with `compile_duckdb_files_check`, `_opens_no_file`, and the three test classes named above.
