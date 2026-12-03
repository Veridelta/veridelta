# Copyright 2026 The Veridelta Contributors
# SPDX-License-Identifier: Apache-2.0

"""Count the rows of a MotherDuck table whose timestamp falls in the first hour of a day, three ways.

`tests/integration/test_motherduck_hold.py` runs this module in a process of
its own, started in a time zone other than UTC. DuckDB takes its default time
zone from the machine once for a process, so a test cannot change its own.

It prints one JSON object. `zone` is the time zone of a connection that sets
none, and `unset` is what that connection counts. `held` is what a connection
counts that `sandboxed` holds, and `not_held` what the connector's connection
counts outside `sandboxed`.
"""

import json
import sys
from pathlib import Path
from typing import Any

import duckdb

from veridelta.connectors import duckdb as duckdb_connector
from veridelta.connectors.duckdb import sandboxed
from veridelta.models import DuckDBConfig


def _count(connection: Any, table: str) -> int:
    """Count the rows whose `placed_at` falls in the first hour of a day, as the connection reads it."""
    rows = connection.execute(
        f"SELECT count(*) FROM \"{table}\" WHERE date_part('hour', placed_at) = 0"
    ).fetchall()
    return int(rows[0][0])


def _opened(side: DuckDBConfig, token: str) -> Any:
    """Open the side's database as the connector does, held when inside `sandboxed`."""
    connection, _ = duckdb_connector._open(side, token)  # pyright: ignore[reportPrivateUsage] - the connection the connector reads through
    return connection


def report(database: str, held: str, table: str, folder: str) -> dict[str, object]:
    """Count through a connection that sets no time zone, a held one, and the connector's own.

    Args:
        database (str): The database, as the harness names it.
        held (str): The same database by MotherDuck's other prefix, which DuckDB opens apart.
        table (str): A table with a `placed_at` column of timestamps with a time zone.
        folder (str): The folder the held connection's block is held to.

    Returns:
        dict[str, object]: The time zone found, and the three counts.
    """
    side = DuckDBConfig(database=database, table=table)
    token = duckdb_connector._token(side)  # pyright: ignore[reportPrivateUsage] - the connector's own token lookup
    if token is None:
        raise SystemExit(
            f"'{database}' is no MotherDuck database, so no time zone but this machine's reads it."
        )
    found: dict[str, object] = {}

    connection = duckdb.connect(database, config={"motherduck_token": token})
    try:
        found["zone"] = connection.execute("SELECT current_setting('TimeZone')").fetchall()[0][0]
        found["unset"] = _count(connection, table)
    finally:
        connection.close()

    with sandboxed([Path(folder)]):
        connection = _opened(side.model_copy(update={"database": held}), token)
        try:
            found["held"] = _count(connection, table)
        finally:
            connection.close()

    connection = _opened(side, token)
    try:
        found["not_held"] = _count(connection, table)
    finally:
        connection.close()
    return found


if __name__ == "__main__":
    sys.stdout.write(json.dumps(report(*sys.argv[1:5])))
