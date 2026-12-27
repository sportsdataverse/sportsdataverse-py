---
title: "College football — additional Python functions — Analytics: dominance_ratings–rating_intervals"
sidebar_label: "Analytics: dominance_ratings–rating_intervals"
sidebar_position: 18
description: "College football — additional Python functions — Analytics: dominance_ratings–rating_intervals — function reference in sdv-py, the SportsDataverse Python package."
---
# College football — additional Python functions — Analytics: dominance_ratings–rating_intervals

### dominance_ratings {#dominance_ratings}

`dominance_ratings(plays: 'pl.DataFrame') -> 'pl.DataFrame'`

One row per team: how far ahead it kept games, by spread-neutral win probability, raw and schedule-adjusted.

Over the adjusted-EPA engine's plays (pass and rush plays with EPA that are not garbage time by the score-margin
rule, as `sportsdataverse.cfb.cfb_ratings.efficiency_ratings` keeps them) that carry `wp_before_naive`:
`dominance` is the mean pregame-spread-free win probability from the team's side (its own on offense, one minus
the opponent's on defense). `adj_dominance` is the same quantity schedule-adjusted the way `adj_net` is: the
engine's offense / defense ridge refit with `wp_before_naive` as the response, each game's offense value minus
the opponent defense's fitted strength and defense value minus the opponent offense's, then the mean over games of
the offense side minus that of the defense side (0 = an average team against an average schedule). Over
2014-2023 its split-half (odd vs even games) Spearman-Brown reliability averaged 0.75
(`tools/validation/cfb_resume_gates.py d5`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `plays` | `DataFrame` |  | A cfbfastR-schema play-by-play frame with the `~sportsdataverse.cfb.cfb_ratings.efficiency_ratings` columns plus `wp_before_naive`, already filtered to the games (and as-of date) wanted; this function is pure. |

**Returns**

A `polars.DataFrame`, one row per `team_id` (Utf8): `plays` (Int64, the team's kept plays on offense and defense), `dominance` (Float64, 0-1) and `adj_dominance` (Float64). Zero-row (typed) when no play is kept.

| col_name | type | description |
|---|---|---|
| `team_id` | String | Team ESPN id (character join key). |
| `plays` | Int64 | Kept plays (pass and rush plays with EPA, not garbage time, with a naive win probability) on offense and defense. |
| `dominance` | Float64 | Mean pregame-spread-free win probability (wp_before_naive) from the team's side over its kept plays: its own on offense, one minus the opponent's on defense. |
| `adj_dominance` | Float64 | Schedule-adjusted dominance: mean over games of the offense win probability minus the opponent defense's fitted strength, minus the mean over games of the win probability allowed minus the opponent offense's fitted strength (0 = average). |

**Raises**

| Exception | Description |
|---|---|
| `KeyError` | If `plays` is missing a required column. |

**Example**

```python
from sportsdataverse.cfb.cfb_resume import dominance_ratings
dominance = dominance_ratings(pbp)
dominance.sort("adj_dominance", descending=True).head()
```

### make_ratings_compute_results {#make_ratings_compute_results}

`make_ratings_compute_results(ratings: 'pl.DataFrame', *, era: 'str' = 'modern') -> 'ComputeResultsFn'`

Build a `cfb_simulations` `compute_results` closure from fixed ratings.

The returned closure implements the engine's results contract -- `(teams, games,
week_num, *, rng, **kwargs) -> {"teams", "games"}` -- filling every unplayed
`week == week_num` game's `result` with a sampled home margin
`round(Normal(exp_margin, margin_sd))`, where `exp_margin` is
`cfb_game_predict.predict_margin` on the two teams' `adj_net` (home-field
applied unless `neutral`). Unlike the default elo sampler the ratings are
**fixed**, so `teams` passes through unchanged (no elo update). Postseason games
(`game_type != "REG"`) re-break a sampled tie by win probability.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `ratings` | `DataFrame` |  | A `cfb_ratings.cfb_ratings`-style frame with `team_id` and `adj_net`. Teams absent from it are treated as league-average (0.0). |
| `era` | `str` | `'modern'` | Era key into `cfb_prediction_constants.CFB_CONSTANTS`. |

**Returns**

A `compute_results` callable suitable for `cfb_simulations(..., compute_results=...)`.

**Example**

```python
import numpy as np, polars as pl
from sportsdataverse.cfb.cfb_season_odds import make_ratings_compute_results
cr = make_ratings_compute_results(pl.DataFrame({"team_id": ["A", "B"], "adj_net": [0.3, -0.3]}))
teams = pl.DataFrame({"sim": [1, 1], "team": ["A", "B"], "conference": ["X", "X"]})
games = pl.DataFrame({"sim": [1], "week": [1], "home_team": ["A"], "away_team": ["B"],
                      "neutral": [0], "result": [None]})
cr(teams, games, 1, rng=np.random.default_rng(0))["games"]
```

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
