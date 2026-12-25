---
title: "College football — additional Python functions — Analytics: play_type–rating_intervals"
sidebar_label: "Analytics: play_type–rating_intervals"
sidebar_position: 18
description: "College football — additional Python functions — Analytics: play_type–rating_intervals — function reference in sdv-py, the SportsDataverse Python package."
---
# College football — additional Python functions — Analytics: play_type–rating_intervals

### play_type_family_expr {#play_type_family_expr}

`play_type_family_expr(source: 'str' = 'play_type_canonical') -> 'pl.Expr'`

Build the polars expression mapping a canonical type to its phase family.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `source` | `str` | `'play_type_canonical'` | Name of the canonical play-type column. |

**Returns**

A `pl.Expr` aliased `play_type_family`; unmapped values yield null.

**Raises**

| Exception | Description |
|---|---|
| `polars.exceptions.ColumnNotFoundError` | At collection time if `source` is absent from the frame. |

**Example**

```python
import polars as pl
from sportsdataverse.cfb import add_play_type_canonical

pbp = pl.DataFrame({"type.text": ["Rush", "Timeout"]})
add_play_type_canonical(pbp).filter(
    pl.col("play_type_family") != "administrative"
)
```

### rating_intervals {#rating_intervals}

`rating_intervals(plays: 'pl.DataFrame', *, n_boot: 'int' = 500, level: 'float' = 0.8, seed: 'int' = 0) -> 'pl.DataFrame'`

One row per team: the adjusted-EPA net rating with a game-resampling interval (EXPERIMENTAL).

**Experimental.** This failed its pre-registered coverage gate: over 2014-2023 the 80% interval from a team's
odd games held the refit on its even games 49% of the time (632 of 1,293 team-seasons), against a 75-85% band.
It is kept as a rough sampling range of the team's own games, emits a `UserWarning` when called, and stays
out of published datasets until a re-registered version passes. `adj_net` itself is unaffected.

`adj_net` is the `sportsdataverse.cfb.cfb_ratings.efficiency_ratings` figure (each game's offense EPA per
play minus the opponent defense's fitted strength, its defense minus the opponent offense's, averaged over games,
offense minus defense). The interval resamples the team's games with replacement `n_boot` times and takes the
`level` central percentile range of the recomputed net. The opponent strengths stay at the season fit, so the
interval carries the team's game-to-game noise, not the uncertainty in its opponents' ratings. It is not a
forecast range: an exact interval for the mean would hold the other half's refit about 64% of the time (that half
has its own noise), so this one is also narrower than the game-to-game noise alone implies
(`tools/validation/cfb_resume_gates.py d7`). A team
with fewer than 3 games has no interval.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `plays` | `DataFrame` |  | The `~sportsdataverse.cfb.cfb_ratings.efficiency_ratings` input frame (already filtered to the games and as-of date wanted; this function is pure). |
| `n_boot` | `int` | `500` | Resamples per team. |
| `level` | `float` | `0.8` | Central coverage of the interval (0.8 = the 10th to the 90th percentile). |
| `seed` | `int` | `0` | Seed of the resampling, for a reproducible interval. |

**Returns**

A `polars.DataFrame`, one row per `team_id` (Utf8): `games` (Int64), `adj_net`, `adj_net_lo`, `adj_net_hi` (Float64; null below 3 games). Zero-row (typed) when no play is kept.

| col_name | type | description |
|---|---|---|
| `team_id` | String | Team ESPN id (character join key). |
| `games` | Int64 | Team-games behind the rating. |
| `adj_net` | Float64 | Opponent-adjusted net EPA per play, the efficiency_ratings figure. |
| `adj_net_lo` | Float64 | Lower end of the interval (10th percentile at level 0.8) of adj_net over resamples of the team's games, opponent strengths held fixed. EXPERIMENTAL, failed its coverage gate (49% vs a 75-85% band), not for publication. |
| `adj_net_hi` | Float64 | Upper end of the interval (90th percentile at level 0.8) of adj_net over resamples of the team's games, opponent strengths held fixed. EXPERIMENTAL, failed its coverage gate (49% vs a 75-85% band), not for publication. |

**Raises**

| Exception | Description |
|---|---|
| `KeyError` | If `plays` is missing a required column. |

**Example**

```python
from sportsdataverse.cfb.cfb_resume import rating_intervals
intervals = rating_intervals(pbp)
intervals.sort("adj_net", descending=True).head()
```
