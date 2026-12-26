---
type: Decision
title: A decimal matches a float by the text each writes
description: Why a decimal and a float of one column match when each writes as text the other reads back as itself, where the engine converted the decimal to a float and back with Polars' own casts.
status: stable
decided: 2026-12-25
generated: { by: claude-code, at: 2026-12-25T10:31:32+00:00 }
---

**Claim:** With no tolerance, a decimal matches a float only when the decimal's text reads as that float and the float's text, the fewest digits that tell it from its neighbors, reads as that decimal. So the decimal `1.1` matches the float `1.1` at any scale, and a decimal of more digits than a float writes matches none.

**Evidence:** `_decimal_holds` in `src/veridelta/_matching.py`, and the decimal cases of `TestExactNumbers` in `tests/unit/test_type_drift.py`. The round trip through Polars' casts failed equal values: of seven amounts stored as `Decimal(38, 18)` against the same floats, five differed, since Polars 2.2.0 casts the float `1.1` to the decimal `1.100000000000000128`. On Polars 1.39.3 the cast of a decimal to a float is off by one step for 21,023 of 200,000 decimals of up to 15 digits at scale 18. Through text, 300,000 such decimals at six scales all match their floats on both releases, and every one differs from the float one step away.

**Alternative considered:** Count a decimal as held when it has at most 15 significant digits and Polars' cast of it equals the float, since every such decimal survives a trip through a float.

**Why rejected:** It still reads Polars' decimal to float cast, which is wrong on the oldest supported release, and it fails `0.30000000000000004` stored as a decimal against the float `0.1 + 0.2`, which is that float written in full.

**How to reverse:** In `exact_match`, compare `decimals.cast(pl.Float64)` with the float and require the result cast back to equal the decimal, as `_integer_holds` does for an integer, and restore the sentence under "Column types" in `docs/configuration.md`.
