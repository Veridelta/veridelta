---
type: Decision
title: Polars is held below the next major release
description: Why the Polars requirement stops below the next major release, chosen over an open range, which let a published release resolve a Polars its suite never ran on.
status: stable
decided: 2026-12-25
generated: { by: claude-code, at: 2026-12-25T04:55:10Z }
---

**Claim:** `pyproject.toml` requires `polars>=1.39.3,<3`, and a pull request that runs the suite on the next major release raises the bound.

**Evidence:** A verdict follows Polars' casts, and they change between releases. Polars 2.0 stopped casting text to a date and stopped coercing `is_in` across numeric types, as `src/veridelta/_resolution.py` and `src/veridelta/engine.py` say where they work around each. `pl.Series([Decimal("1.5")]).cast(pl.Int64)` gives 2 on Polars 1.39.3 and 2.0.0, and 1 on 2.1.0 and 2.2.0. The requirement was `polars>=1.39.3`, so a published release resolved whatever Polars was newest on the day of the install, a major release included. `test_polars_stops_below_the_next_major_release` in `tests/unit/test_dependency_floors.py` holds the bound.

**Alternative considered:** Keep the range open, as most libraries do, so a project that moves to a new Polars the day it ships still resolves with Veridelta.

**Why rejected:** An open range lets every published release run on a Polars major no test ran on, and a changed cast changes a verdict without an error. A bound fails at install, where the message names the conflict, and costs one reviewed line when the next major release passes the suite.

**How to reverse:** Remove `,<3` from the Polars requirement in `pyproject.toml`, run `uv lock`, delete `test_polars_stops_below_the_next_major_release`, and set this record's `status` to `deprecated`.
