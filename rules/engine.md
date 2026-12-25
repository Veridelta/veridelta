---
type: Rule
title: Engine rules for data manipulation, models, and loaders
description: How the engine keeps Polars lazy, how a model validates and raises, and how a loader joins the registry, under src/veridelta/.
status: stable
generated: { by: claude-code, at: 2026-12-25T15:03:00Z }
applies_to: [src/veridelta/]
---

# Engine rules for data manipulation, models, and loaders

These rules apply to every change under `src/veridelta/`, on top of the root [AGENTS.md](../AGENTS.md).

## Data manipulation

- Prefer Polars lazy execution (`pl.LazyFrame`, `scan_*`) wherever feasible.
- Do not convert Polars frames to Python dicts or lists on performance-critical paths.
- Keep column schemas deterministically typed. Avoid schema inference inside hot loops.

## Models and configuration

- Validate config with Pydantic `BaseModel` and `extra="forbid"`. Prefer `frozen=True` for new immutable models.
- Raise `veridelta.exceptions.VerideltaError` subclasses (`ConfigError`, `DataIntegrityError`). Do not raise generic runtime exceptions for domain failures.
- Keep the module split: schema parsing in `config.py`, execution in `engine.py`, representations in `models.py`. Do not invent new packages.
- `engine.py` holds `DiffEngine` and re-exports the public engine names through `__all__`. Its helpers live in private modules beside it, `src/veridelta/_*.py`, one job each, as [the decision record](../decisions/engine-helpers-in-private-modules.md) says. A private module never imports `veridelta.engine`, so imports point one way. A name another module imports drops its underscore, as in `veridelta.connectors.base`, and a name used only where it is defined keeps it. A name a test patches lives in the module that reads it.
- No module under `src/veridelta/` imports or calls a language model, and no tool of `veridelta mcp` writes a file or applies a rule, as [the decision record](../decisions/no-model-inside-the-verdict.md) says. A proposal, from `suggest`, `crosswalk`, or a tool, is printed or returned for the user to copy into the configuration.

## Loaders

- New file formats go through `LoaderFactory` and `BaseLoader`.
- `SourceType` and `ArtifactFormat` are bound to `LoaderFactory._loaders` and `_ARTIFACT_WRITERS` by tests. Adding a name to either literal without a matching implementation fails the suite. Do not list aspirational formats.
- Unimplemented formats raise `ConfigError`, not `NotImplementedError`. Choosing a format is a config decision, so it belongs in the same error class as the rest of them and must reach the CLI's `VerideltaError` handler. The literals now catch this at load time; the runtime guards remain for configs built with `model_construct`.
- Derive the supported-format list in those messages from the registry that backs it. Do not hardcode it.
- Prefer a `scan_*` reader. `json`, `excel`, and `avro` are eager because Polars has no lazy reader for any of them; each wraps with `.lazy()` and says so in the class docstring. Do not add another eager loader without the same note.
- A loader names its Polars function in `reader()`. `LoaderFactory.check_options` reads the option names from that function's signature, so write no list of a reader's options. A wrong name is a `ConfigError` when the configuration loads.
- A loader never leaves a text format's types or fields to the first rows. `CSVLoader` decides each column's type from every value through `_csv_types.py`, as [the decision](../decisions/a-csv-column-is-a-number-only-when-no-value-loses-text.md) records, and the JSON, JSON Lines, and Excel loaders read the whole file for the schema. A type that a reader option names holds every value or stops the load: Polars' JSON reader reads a value such a type cannot hold as empty or as another number, so `JSONLoader` reads the file once more without the types and compares. An entry point that loads two sides passes both frames through `settle_csv_types`, so that [two CSV files settle a column's type together](../decisions/two-csv-files-settle-a-columns-type-together.md) and [a CSV column is read as text where the other side holds text](../decisions/a-csv-column-is-text-where-the-other-side-holds-text.md). Under `try_parse_dates`, `CSVLoader` takes a column for a date from its first values and then holds the whole column to that type, and never asks Polars to infer over the whole file, which costs many times the read. `_csv_types.py` reads a column by its place and never as `pl.col(name)`, since Polars takes a header such as `^b$` or `*` for a pattern. A CSV `encoding` that Polars does not read makes `CSVLoader` eager, which its docstring says.
- A failed read becomes a `ConnectorError` in `_read_failure`, in Veridelta's words where the cause is known. It names the file, the column where Polars gives one, and the option to set, and never a row value or Polars' advice to set `ignore_errors`.
- Optional readers use the conditional-import probe pattern (`fastexcel` in `_reading.py`, the drivers in `warehouse.py`, `connectorx` in `database.py`) so a missing extra reads as an install hint rather than an `ImportError` from inside Polars.
- Database sources (`DatabaseConnector`) are eager too: Polars has no lazy SQL reader, and `pl.defer` reruns the query on every schema read. The connector reads once in `connect()` and wraps the frame with `.lazy()`.
