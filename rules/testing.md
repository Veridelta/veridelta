---
type: Rule
title: Testing rules
description: How the suite is laid out, where fixtures and markers go, how the parity suite is run, and the coverage gate, under tests/.
status: stable
generated: { by: claude-code, at: 2026-12-25T23:41:00Z }
applies_to: [tests/]
---

# Testing rules

These rules apply to every change under `tests/`, on top of the root [AGENTS.md](../AGENTS.md).

- Framework: `pytest` via `uv run pytest` or `make test`.
- Organization:
  - `tests/unit/`: isolated logic; no I/O or network.
  - `tests/integration/`: module interaction and dataset ingestion.
  - `tests/smoke/`: installation and packaging.
  - `tests/e2e/`: full CLI and end-to-end workflows.
- Shared fixtures belong in the `conftest.py` of the suite that uses them, such as `tests/integration/conftest.py`. Type every fixture return value (typically `pl.DataFrame`).
- Mark each module once with `pytestmark`, such as `pytestmark = [pytest.mark.unit, pytest.mark.fast]`. A class or test that needs more, such as `property` or `skip_on`, adds its own decorator.
- `tests/integration/test_parity_fuzz.py` draws cases from `parity_strategies.py` and requires the local engine and DuckDB pushdown to agree, and to count the added and removed rows its keys imply. Its `ci` profile is derandomized; run `VERIDELTA_HYPOTHESIS_PROFILE=deep` before changing either engine. A case it finds is fixed with a deterministic regression test, or, for a documented difference, kept out of the generator and pinned by a test. New branches are covered by deterministic tests, never by Hypothesis alone.
- `tests/integration/test_seeded_drift.py` holds both engines to a ledger of drift seeded on purpose, built by `seeded_drift.py`. A change to what a rule forgives adds a pair of cases there: the drift reported with no rule, and forgiven under it. Every file loader runs every case. A case that a format cannot hold names the format and the reason under `not_held_by`, and is skipped for that format alone. A case whose seed a local read of a parity backend's table loses names the backend there too, and only its local run is skipped on that backend.
- `tests/integration/test_cross_format.py` writes one table in every file format, and as a DuckDB and a SQLite table, and compares each with each in both directions, with no rule and then with one changed cell in each column. A new loader or source joins `SIDES` there. A pair that cannot match is never left out: the test states the difference it reports.
- `tests/integration/test_csv_pair_entry_points.py` holds each entry point that loads two sides to the types two CSV files settle together. A new command, MCP tool, or `DiffEngine` class method that loads two sides adds a test there.
- `tests/integration/test_suggest_benchmark.py` holds `suggest` and `crosswalk` to one wide table of injected noise and decoys. A change to what either proposes adds a noise column it must explain exactly, or a decoy it must leave alone, with a test that a looser setting falls for the decoy.
- Mock only external side effects. Use real `polars.DataFrame` instances for tabular computations.
- Coverage gates: 100% of the package, lines and branches both (`fail_under` and `branch` in `pyproject.toml`), and 100% of the modules `CORE_MODULES` names in the `Makefile`, checked a second time by `make test` and CI.
