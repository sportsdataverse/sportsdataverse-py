---
title: "NBA — additional Python functions — Models and calculators: nba_rookie–shot_coordinates"
sidebar_label: "Models and calculators: nba_rookie–shot_coordinates"
sidebar_position: 16
description: "NBA — additional Python functions — Models and calculators: nba_rookie–shot_coordinates — function reference in sdv-py, the SportsDataverse Python package."
---
# NBA — additional Python functions — Models and calculators: nba_rookie–shot_coordinates

### nba_rookie_projection {#nba_rookie_projection}

`nba_rookie_projection(draft_year: "'int | list[int]'", *, league: 'str' = 'nba', pre_draft_features: 'bool' = False, college_prior: "'Optional[pl.DataFrame]'" = None, return_as_pandas: 'bool' = False) -> "'pl.DataFrame | pd.DataFrame'"`

Project each pick's rookie and second-season value and rookie minutes from his pick.

Three pick curves (`tools/models/nba_draft/fit_pick_curve.py`, fit on
draft classes 2003-2015) score the class
`sportsdataverse.nba.nba_draft_model.nba_draft_model` returns:

- `proj_rookie_value`: box value of the first NBA season the pick
  played (the corpus labels the first and second seasons played, so a
  pick stashed or injured in year one is labeled from his first season
  on the floor; `proj_avail_pct` is still for `draft_year + 1`).
- `proj_soph_value`: box value of the second season played. Its curve is the 2003-2015 fit
  times 1.0468 (the 2011-2015 classes' mean), the level design the re-gate picked on training
  classes only; rank is unchanged.
- `proj_rookie_min`: minutes in the first season played.
- `*_p10` / `*_p90`: an 80% interval around `proj_rookie_value` and `proj_soph_value`,
  from the 10th / 90th percentile of the training residuals in the pick's band (1-14, 15-30,
  31-60).

**Read the values as ranks.** In the pre-registered re-gate
(`tools/models/nba_draft/REGATE_PREREGISTRATION.md`) the curves ran low on the 2016-2019
classes: rookie value 35% low (mean bias -0.350) and second season 27% low (-0.270; the
curve before the rescale was -0.303, never gated), both outside the +/-15% gate. The likely
cause is that the box-value label inflates with the era, so later classes likely run lower
still (the four-season value of `nba_draft_model` ran 42% low on 2020-2022). Interval
coverage held on 2016-2019 (0.800 for both), but around that low center. The level gate FAILED,
and the intervals and the rescale ship with that known bias.

Each curve ranks a class exactly as the pick does, so it ties the pick
baseline by construction. On the 2016-2019 holdout Spearman is 0.477 for
rookie value and the pick alike. `proj_avail_pct` comes from
`sportsdataverse.nba.nba_availability.nba_availability` at the debut
season. It is reported on its own and never multiplied into the value
columns.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `draft_year` | `int \| list[int]` |  | A draft year or list of years. |
| `league` | `str` | `'nba'` | `"nba"` only; the WNBA has `sportsdataverse.wnba.wnba_rookie_projection.wnba_rookie_projection`. |
| `pre_draft_features` | `bool` | `False` | Attach the pre-draft college and EuroLeague columns, as `~sportsdataverse.nba.nba_draft_model.nba_draft_model` does. They are information only; no curve reads them. |
| `college_prior` | `Optional[DataFrame]` | `None` | Optional frame keyed on `player_id:Utf8`, forwarded to `~sportsdataverse.nba.nba_draft_model.nba_draft_model` as extra columns. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per pick (1-60) of each class. |col_name |type | |:---------------------|:-------| |player_id |String | |draft_year |Int64 | |overall_pick |Int64 | |player_name |String | |proj_rookie_value |Float64 | |proj_rookie_value_p10 |Float64 | |proj_rookie_value_p90 |Float64 | |proj_soph_value |Float64 | |proj_soph_value_p10 |Float64 | |proj_soph_value_p90 |Float64 | |proj_rookie_min |Float64 | |proj_avail_pct |Float64 | |pro_tier |String | With `pre_draft_features=True` it adds the same college and EuroLeague columns as `nba_draft_model`. - `proj_avail_pct` falls back to 0.75 when availability has no row for the pick. - An empty or unpublished class returns the zero-row schema.

| col_name | type | description |
|---|---|---|
| `player_id` | String | stats.nba.com person id of the pick (string). |
| `draft_year` | Int64 | Draft year (the June the class was picked). |
| `overall_pick` | Int64 | Overall pick number, 1-60. |
| `player_name` | String | Name of the pick as the draft history publishes it. |
| `proj_rookie_value` | Float64 | Projected box value of the first NBA season the pick plays (not necessarily the season after the draft), from a pick curve fit on draft classes 2003-2015. Read it as a rank: it ran 35% low on 2016-2019 (bias -0.350, failing the 15% level gate), likely from era inflation of the value label. |
| `proj_rookie_value_p10` | Float64 | Lower end of the 80% interval of proj_rookie_value (curve + 10th percentile of the training residuals in the pick band). Coverage held on 2016-2019 (0.800) but around a center that runs low. |
| `proj_rookie_value_p90` | Float64 | Upper end of the 80% interval of proj_rookie_value (curve + 90th percentile of the training residuals in the pick band). Coverage held on 2016-2019 (0.800) but around a center that runs low. |
| `proj_soph_value` | Float64 | Projected box value of the second NBA season the pick plays, from a pick curve rescaled by 1.0468 to the 2011-2015 classes (rank unchanged). Read it as a rank: it ran 27% low on 2016-2019 (bias -0.270, failing the 15% level gate; -0.303 before the rescale), likely from era inflation of the value label. |
| `proj_soph_value_p10` | Float64 | Lower end of the 80% interval of proj_soph_value (curve + 10th percentile of the training residuals in the pick band). Coverage held on 2016-2019 (0.800) but around a center that runs low. |
| `proj_soph_value_p90` | Float64 | Upper end of the 80% interval of proj_soph_value (curve + 90th percentile of the training residuals in the pick band). Coverage held on 2016-2019 (0.800) but around a center that runs low. |
| `proj_rookie_min` | Float64 | Projected minutes in the first NBA season the pick plays, from a pick curve (floored at 0). |
| `proj_avail_pct` | Float64 | Projected share of games available in the debut season, from nba_availability; 0.75 when it has no row for the pick. Never folded into the value columns. |
| `pro_tier` | String | Pick band: lottery (1-14), first_round (15-30) or second_round (31-60). |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `league` is not `"nba"`. |
| `SeasonNotFoundError` | A draft year before 1996 (the draft release starts there). |

**Example**

```python
import polars as pl
from sportsdataverse.nba import nba_rookie_projection
board = nba_rookie_projection(2019)
print(board.sort("proj_rookie_value", descending=True).head())

# Pipeline next step (one line)

board.filter(pl.col("pro_tier") == "lottery")
```

### nba_spm {#nba_spm}

`nba_spm(box_features: 'pl.DataFrame', coefficients: 'SpmCoefficients', *, return_as_pandas: 'bool' = False) -> 'Union[pl.DataFrame, pd.DataFrame]'`

Apply fitted SPM coefficients to per-100 box features -> OSPM/DSPM/SPM.

Applies a linear scoring rule:

.. code-block:: text

    ospm = X @ o_coef + o_intercept
    dspm = X @ d_coef + d_intercept
    spm  = ospm + dspm

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `box_features` | `DataFrame` |  | Per-player per-100 features. Must contain `player_id`, every column in `coefficients.feature_names`, `min`, and `gp`. |
| `coefficients` | `SpmCoefficients` |  | A `SpmCoefficients` instance from `train_spm`. |
| `return_as_pandas` | `bool` | `False` | When `True`, return a `pandas.DataFrame` instead of a `polars.DataFrame`. |

**Returns**

Per-player frame with columns `player_id` (Int64), `ospm` (Float64), `dspm` (Float64), `spm` (Float64), `min` (Float64), `gp` (Int64).

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `ospm` | Float64 | Offensive statistical plus-minus: the player's per-100 box-score features multiplied by the fitted offensive coefficients, plus the offensive intercept. It is on the scale of the RAPM target the model was trained on. |
| `dspm` | Float64 | Defensive statistical plus-minus: the player's per-100 box-score features multiplied by the fitted defensive coefficients, plus the defensive intercept. It is on the scale of the RAPM target the model was trained on. |
| `spm` | Float64 | Total statistical plus-minus, the sum of the player's offensive (ospm) and defensive (dspm) estimates. |
| `min` | Float64 | Minutes played. |
| `gp` | Int64 | Games played. |

**Example**

```python
from sportsdataverse.nba import nba_spm
ratings = nba_spm(box_feats, coef)
print(ratings.sort("spm", descending=True).head())

# Pipeline next step

ratings.filter(pl.col("min") >= 500).sort("spm", descending=True)
```

### nba_team_ratings {#nba_team_ratings}

`nba_team_ratings(seasons: 'Union[int, list[int]]', *, league_id: 'str' = '00', as_of_date: 'Union[dt.date, None]' = None, return_as_pandas: 'bool' = False) -> "Union[pl.DataFrame, 'pd.DataFrame']"`

Opponent-adjusted team ratings (AdjOffRtg/AdjDefRtg/AdjNet/AdjPace), as-of-date aware.

Loads schedule + team box score for `seasons`, optionally filters to
games strictly before `as_of_date` (the leakage boundary, via
`~sportsdataverse.nba.nba_prediction_constants.as_of_ratings_split`),
computes per-game efficiency, runs the opponent-adjustment fixed points,
and adds a per-season dense `rank` (on `adj_net_rtg` descending) and
`adj_net_z` (z-score of `adj_net_rtg`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `Union[int, list[int]]` |  | A season (e.g. `2024`) or list of seasons. |
| `league_id` | `str` | `'00'` | `"00"` NBA / `"10"` WNBA / `"20"` G-League. |
| `as_of_date` | `Union[date, None]` | `None` | If given, only games with `date < as_of_date` are used (predictive/backtest usage); `None` computes full-season descriptive ratings. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per (season, team_id): `season, team_id, adj_off_rtg, adj_def_rtg, adj_net_rtg, adj_pace, raw_off_rtg, raw_def_rtg, raw_pace, games, rank, adj_net_z`, then `<m>_rank`, `<m>_pct` and `<m>_n` for each of the seven ratings (BB-D2, the football F5/F6 grammar of `sportsdataverse._common.league_context`). `_rank` is 1 for the best team in the season: the highest offensive and net ratings, the lowest `*_def_rtg`, the fastest pace. `_pct` is the Weibull percentile. Both are null for a team under half the season's most games, and for every team when fewer than five qualifying teams have the rating or they all share one value. On a full season the half-games rule drops the All-Star teams; with `as_of_date` the most games is taken before the cut, so an early cut can also null regular teams. `_n` counts the sample: possessions (rounded) for the ratings, games for the paces. Empty input returns that schema with zero rows.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year. |
| `team_id` | String | Unique team identifier. |
| `adj_off_rtg` | Float64 | Opponent-adjusted offensive rating: points the team scores per 100 possessions after adjusting for the strength of the defenses it faced. |
| `adj_def_rtg` | Float64 | Opponent-adjusted defensive rating: points the team allows per 100 possessions after adjusting for the strength of the offenses it faced. Lower is better. |
| `adj_net_rtg` | Float64 | Opponent-adjusted net rating, the team's adjusted offensive rating minus its adjusted defensive rating, in points per 100 possessions. The season rank and adj_net_z are built from it. |
| `adj_pace` | Float64 | Opponent-adjusted pace: the team's possessions per regulation game (48 minutes, overtime scaled out) after adjusting for the tempo of its opponents. |
| `raw_off_rtg` | Float64 | Unadjusted offensive rating: points scored per 100 possessions. Possessions are estimated from the box score as FGA - OREB + TO + 0.44*FTA, averaged with the opponent's estimate. |
| `raw_def_rtg` | Float64 | Unadjusted defensive rating: points allowed per 100 possessions, with possessions estimated from the box score and averaged over both teams. Lower is better. |
| `raw_pace` | Float64 | Unadjusted pace: the team's estimated possessions per regulation game (48 minutes, overtime scaled out), with no adjustment for opponents. |
| `games` | Int64 | Games played. |
| `rank` | Int64 | Rank. |
| `adj_net_z` | Float64 | Z-score of adj_net_rtg within the season: the team's adjusted net rating minus the season mean, divided by the season standard deviation. |
| `adj_off_rtg_rank` | Float64 | Rank of adj_off_rtg, the opponent-adjusted offensive rating (points scored per 100 possessions), among the season's qualified teams (at least half the most games any team played, which leaves out the one-game All-Star teams); null for a non-qualifier or when fewer than five teams qualify; the highest value ranks 1, average ties. |
| `adj_def_rtg_rank` | Float64 | Rank of adj_def_rtg, the opponent-adjusted defensive rating (points allowed per 100 possessions), among the season's qualified teams (at least half the most games any team played, which leaves out the one-game All-Star teams); null for a non-qualifier or when fewer than five teams qualify; the lowest value ranks 1 (fewer points allowed is better), average ties. |
| `adj_net_rtg_rank` | Float64 | Rank of adj_net_rtg, the opponent-adjusted net rating (adj_off_rtg minus adj_def_rtg), among the season's qualified teams (at least half the most games any team played, which leaves out the one-game All-Star teams); null for a non-qualifier or when fewer than five teams qualify; the highest value ranks 1, average ties. |
| `adj_pace_rank` | Float64 | Rank of adj_pace, the opponent-adjusted pace (possessions per regulation game), among the season's qualified teams (at least half the most games any team played, which leaves out the one-game All-Star teams); null for a non-qualifier or when fewer than five teams qualify; the fastest team ranks 1 (pace has no good direction), average ties. |
| `raw_off_rtg_rank` | Float64 | Rank of raw_off_rtg, the unadjusted offensive rating (points scored per 100 possessions), among the season's qualified teams (at least half the most games any team played, which leaves out the one-game All-Star teams); null for a non-qualifier or when fewer than five teams qualify; the highest value ranks 1, average ties. |
| `raw_def_rtg_rank` | Float64 | Rank of raw_def_rtg, the unadjusted defensive rating (points allowed per 100 possessions), among the season's qualified teams (at least half the most games any team played, which leaves out the one-game All-Star teams); null for a non-qualifier or when fewer than five teams qualify; the lowest value ranks 1 (fewer points allowed is better), average ties. |
| `raw_pace_rank` | Float64 | Rank of raw_pace, the unadjusted pace (possessions per regulation game), among the season's qualified teams (at least half the most games any team played, which leaves out the one-game All-Star teams); null for a non-qualifier or when fewer than five teams qualify; the fastest team ranks 1 (pace has no good direction), average ties. |
| `adj_off_rtg_pct` | Float64 | Percentile of adj_off_rtg, the opponent-adjusted offensive rating (points scored per 100 possessions), among the season's qualified teams (at least half the most games any team played, which leaves out the one-game All-Star teams); null for a non-qualifier or when fewer than five teams qualify: 100 * (n + 1 - rank) / (n + 1) with n the ranked teams, so the best team sits near 100 and none is exactly 0 or 100. |
| `adj_def_rtg_pct` | Float64 | Percentile of adj_def_rtg, the opponent-adjusted defensive rating (points allowed per 100 possessions), among the season's qualified teams (at least half the most games any team played, which leaves out the one-game All-Star teams); null for a non-qualifier or when fewer than five teams qualify: 100 * (n + 1 - rank) / (n + 1) with n the ranked teams, so the best team sits near 100 and none is exactly 0 or 100. |
| `adj_net_rtg_pct` | Float64 | Percentile of adj_net_rtg, the opponent-adjusted net rating (adj_off_rtg minus adj_def_rtg), among the season's qualified teams (at least half the most games any team played, which leaves out the one-game All-Star teams); null for a non-qualifier or when fewer than five teams qualify: 100 * (n + 1 - rank) / (n + 1) with n the ranked teams, so the best team sits near 100 and none is exactly 0 or 100. |
| `adj_pace_pct` | Float64 | Percentile of adj_pace, the opponent-adjusted pace (possessions per regulation game), among the season's qualified teams (at least half the most games any team played, which leaves out the one-game All-Star teams); null for a non-qualifier or when fewer than five teams qualify: 100 * (n + 1 - rank) / (n + 1) with n the ranked teams, so the best team sits near 100 and none is exactly 0 or 100. |
| `raw_off_rtg_pct` | Float64 | Percentile of raw_off_rtg, the unadjusted offensive rating (points scored per 100 possessions), among the season's qualified teams (at least half the most games any team played, which leaves out the one-game All-Star teams); null for a non-qualifier or when fewer than five teams qualify: 100 * (n + 1 - rank) / (n + 1) with n the ranked teams, so the best team sits near 100 and none is exactly 0 or 100. |
| `raw_def_rtg_pct` | Float64 | Percentile of raw_def_rtg, the unadjusted defensive rating (points allowed per 100 possessions), among the season's qualified teams (at least half the most games any team played, which leaves out the one-game All-Star teams); null for a non-qualifier or when fewer than five teams qualify: 100 * (n + 1 - rank) / (n + 1) with n the ranked teams, so the best team sits near 100 and none is exactly 0 or 100. |
| `raw_pace_pct` | Float64 | Percentile of raw_pace, the unadjusted pace (possessions per regulation game), among the season's qualified teams (at least half the most games any team played, which leaves out the one-game All-Star teams); null for a non-qualifier or when fewer than five teams qualify: 100 * (n + 1 - rank) / (n + 1) with n the ranked teams, so the best team sits near 100 and none is exactly 0 or 100. |
| `adj_off_rtg_n` | Int64 | Sample size of adj_off_rtg: the box-score possessions the rating is computed over, summed over the team's games and rounded. |
| `adj_def_rtg_n` | Int64 | Sample size of adj_def_rtg: the box-score possessions the rating is computed over, summed over the team's games and rounded. |
| `adj_net_rtg_n` | Int64 | Sample size of adj_net_rtg: the box-score possessions the rating is computed over on both ends (offense plus defense, twice the possession estimate), summed over the team's games and rounded. |
| `adj_pace_n` | Int64 | Sample size of adj_pace: the games the pace is computed over (equal to games). |
| `raw_off_rtg_n` | Int64 | Sample size of raw_off_rtg: the box-score possessions the rating is computed over, summed over the team's games and rounded. |
| `raw_def_rtg_n` | Int64 | Sample size of raw_def_rtg: the box-score possessions the rating is computed over, summed over the team's games and rounded. |
| `raw_pace_n` | Int64 | Sample size of raw_pace: the games the pace is computed over (equal to games). |

**Example**

```python
from sportsdataverse.nba.nba_team_ratings import nba_team_ratings
ratings = nba_team_ratings(2024)
ratings.sort("rank").head()

# As-of-date (leakage-safe) ratings for a backtest

import datetime as dt
ratings = nba_team_ratings(2024, as_of_date=dt.date(2024, 1, 15))

# WNBA / G-League via ``league_id``

wnba_ratings = nba_team_ratings(2024, league_id="10")
```

### nba_war {#nba_war}

`nba_war(ratings: 'pl.DataFrame', poss: 'pl.DataFrame', *, replacement_level: 'float', pts_per_win: 'float', rating_col: 'str' = 'rating', poss_col: 'str' = 'poss', return_as_pandas: 'bool' = False) -> 'Union[pl.DataFrame, pd.DataFrame]'`

Points-above-replacement -> wins for each player.

`war_i = (rating_i - replacement_level) * poss_i / 100 / pts_per_win`.

`poss_i` counts each possession once, as a team's net rating per 100 does: a game is about
100 possessions a side, not 200. A net rating per 100 (`rapm = o_rapm + d_rapm`) spends
`o_rapm` over the offensive possessions and `d_rapm` over the defensive ones, so its
points are about `rapm * (off_poss + def_poss) / 2 / 100`: pass `(off_poss + def_poss) / 2`,
never the sum. The sum doubles every WAR. The 2025-26 NBA `player_impact` release was built
with the sum: its league WAR totals 1,582 against the 791 the halved possessions give, and a
team's summed WAR rose 1.55 per win (0.78 halved, under 1 as a shrunken rating's should).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `ratings` | `DataFrame` |  | Per-player rating frame with `player_id` and `rating_col` (e.g. `nba_rapm`'s `rapm` column renamed, a `nba_ratings_panel` row filtered to one date, or `nba_bpm`'s `bpm` column). |
| `poss` | `DataFrame` |  | Per-player possession-count frame with `player_id` and `poss_col`: the possessions the rating is per 100 of, each counted once (`(off_poss + def_poss) / 2` from `nba_rapm`; see above). |
| `replacement_level` | `float` |  | Per-100-possession rating of a replacement-level player. No built-in default — calibrate via `calibrate_replacement_level`. |
| `pts_per_win` | `float` |  | Points of season point-margin per marginal win. No built-in default — calibrate via `calibrate_pts_per_win`. |
| `rating_col` | `str` | `'rating'` | Column in `ratings` to score. |
| `poss_col` | `str` | `'poss'` | Column in `poss` giving the possessions played, each counted once. |
| `return_as_pandas` | `bool` | `False` | Return pandas instead of polars. |

**Returns**

Frame with `WAR_SCHEMA` columns (`player_id`, `war`). Empty (that schema) when either input is empty.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `war` | Float64 | Wins above replacement for the player: (rating - replacement level) × possessions / 100 / points per win. Possessions should be (offensive + defensive) / 2, since passing their sum doubles the result. Negative for players rated below replacement. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If both inputs are non-empty but share no `player_id` (a probable id-source or dtype mismatch, not a normal empty case). |

**Example**

```python
from sportsdataverse.nba.nba_war import nba_war
war = nba_war(rapm_df.rename({"rapm": "rating"}), poss_df,
               replacement_level=-2.0, pts_per_win=250.0)
print(war.sort("war", descending=True).head())

# Derive both required kwargs from real data first

from sportsdataverse.nba.nba_war import (
    calibrate_pts_per_win, calibrate_replacement_level, nba_war,
)
pts_per_win = calibrate_pts_per_win(team_standings)
repl = calibrate_replacement_level(
    ratings, poss, pts_per_win=pts_per_win, target_total_war=300.0,
)
war = nba_war(ratings, poss, replacement_level=repl, pts_per_win=pts_per_win)
```

### ot_adjusted_seconds {#ot_adjusted_seconds}

`ot_adjusted_seconds(pbp: 'pl.DataFrame', *, regulation_periods: 'int' = 4) -> 'pl.DataFrame'`

Tag overtime rows and give them the overtime period clock as their seconds remaining.

The in-game models clip `start_game_seconds_remaining` at zero, so every overtime play
(negative in the NBA frame) would score as "game over at the current margin". Each overtime is
scored as its own five-minute endgame instead: on rows with `period_number > regulation_periods`
`start_game_seconds_remaining` becomes the period clock, `start_quarter_seconds_remaining` or
(men's college frames) `start_period_seconds_remaining`, whichever is present and not null.
In a halves game (`regulation_periods=2`) period 3 is the first overtime.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | One game in the basketball pbp schema. |
| `regulation_periods` | `int` | `4` | The game's regulation periods (4 quarters, 2 halves); see `game_regulation_periods`. |

**Returns**

The frame with `wp_regime` (`"reg"` / `"ot"`) and the adjusted seconds column.

| col_name | type | description |
|---|---|---|
| `wp_regime` | String | "reg" for regulation plays; "ot" for plays after the last regulation period (period 3 on in a halves game, 5 on in a quarters game), scored on the overtime period clock as a five-minute endgame. |
| `start_game_seconds_remaining` | Float64 | Seconds remaining the model sees: the game clock in regulation, the overtime period clock (the quarter clock, or the period clock in men's college frames) on overtime plays. |

**Raises**

| Exception | Description |
|---|---|
| `polars.exceptions.ColumnNotFoundError` | If `period_number` or `start_game_seconds_remaining` is missing, or neither period clock column is present. |

**Example**

```python
import polars as pl
from sportsdataverse.nba.nba_game_page import ot_adjusted_seconds
from sportsdataverse.nba.nba_loaders import load_nba_pbp
pbp = load_nba_pbp([2024]).filter(pl.col("game_id") == 401585828)
tagged = ot_adjusted_seconds(pbp)
tagged.filter(pl.col("wp_regime") == "ot").select("start_game_seconds_remaining").head()

# A men's college game (two halves)

from sportsdataverse.mbb.mbb_loaders import load_mbb_pbp
one = load_mbb_pbp([2026]).filter(pl.col("game_id") == 401830342)
ot_adjusted_seconds(one, regulation_periods=2)
```

### player_game_rates {#player_game_rates}

`player_game_rates(player_box: 'pl.DataFrame', team_box: 'pl.DataFrame', *, periods: 'Optional[int]' = None, league_id: 'Optional[str]' = None, league: 'Optional[str]' = None, regulation_periods: 'Optional[int]' = None) -> 'pl.DataFrame'`

True-shooting and usage for every boxed player of one game.

TS% = PTS / (2 (FGA + 0.44 FTA)) in every league; USG% = 100 ((FGA + w FTA + TOV) (team minutes / 5)) /
(MIN (team FGA + w team FTA + team TOV)), with the possession weight w of `team_game_rates`
(0.44 NBA / WNBA, 0.475 MBB / WBB) and team TOV as in `team_game_rates`
(`total_turnovers`, repaired where ESPN doubled or omitted it) and team
minutes = 5 x game minutes (regulation 48 NBA / 40 WNBA, MBB and WBB, 5 per overtime). For MBB and
WBB team TOV follows the college rule of `team_game_rates` (null in WBB before 2009 and in a
WBB game whose two teams together show fewer than 5, so usage is null there). A player with no shots, no minutes,
or `did_not_play` gets `null`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `player_box` | `DataFrame` |  | One game in the `load_nba_player_boxscore` schema. |
| `team_box` | `DataFrame` |  | The game's two `load_nba_team_boxscore` rows. |
| `periods` | `Optional[int]` | `None` | Highest period played (default: the regulation periods). |
| `league_id` | `Optional[str]` | `None` | Legacy alias: `"00"` NBA / `"10"` WNBA. |
| `league` | `Optional[str]` | `None` | `"nba"`, `"wnba"`, `"mbb"` or `"wbb"` (default NBA). |
| `regulation_periods` | `Optional[int]` | `None` | The game's regulation periods (2 or 4); default `game_regulation_periods` for the league and the team box's `season`. |

**Returns**

One row per `(game_id, athlete_id)` with `team_id, ts_pct, usg_pct`.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | ESPN game id, the join key to the play-by-play and box-score frames. |
| `athlete_id` | Int64 | ESPN athlete id, the join key to the player box score. |
| `team_id` | Int64 | ESPN team id, the join key to the team box score. |
| `ts_pct` | Float64 | True-shooting percentage, PTS / (2 x (FGA + 0.44 x FTA)); null for a player with no shots, no minutes or a DNP. |
| `usg_pct` | Float64 | Usage rate, 100 x (FGA + 0.44 x FTA + TOV) x (team minutes / 5) / (MIN x team (FGA + 0.44 x FTA + total turnovers)); null for no minutes, a DNP, or a team whose turnovers were not recorded (WBB before 2009, or a WBB game whose two teams together show fewer than 5 turnovers). |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `team_box` does not hold exactly two different teams of one `game_id` (a duplicated team row would double the player rows), or the league is unknown, or `league` contradicts `league_id`. |
| `polars.exceptions.ColumnNotFoundError` | If a required box-score column is missing. |

**Example**

```python
import polars as pl
from sportsdataverse.nba.nba_game_page import player_game_rates
from sportsdataverse.nba.nba_loaders import load_nba_player_boxscore, load_nba_team_boxscore
team_box = load_nba_team_boxscore([2025]).filter(pl.col("game_id") == 401766458)
player_box = load_nba_player_boxscore([2025]).filter(pl.col("game_id") == 401766458)
player_game_rates(player_box, team_box).sort("usg_pct", descending=True).head()
```

### player_props {#player_props}

`player_props(props_checkpoints: 'pl.DataFrame', crosswalk: 'pl.DataFrame', player_xwalk: 'pl.DataFrame', schedule: 'pl.DataFrame', *, league: 'str | None' = None) -> 'pl.DataFrame'`

Per ESPN game x athlete x stat: the closing player-prop line, its prices and the no-vig over probability.

The line is the one most books closed on (the lower line on a tie); the prices and the over
probability are the medians over the books at that line. Only the five main markets are read
(`PROP_MARKETS`), not the alternates.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `props_checkpoints` | `DataFrame` |  | The odds store's `props_checkpoints` rows (`event_id`, `sport_key`, `bookmaker_key`, `market_key`, `outcome_name` `Over` / `Under`, `outcome_description` (the player), `close_price`, `close_point`, `close_mins_before`). |
| `crosswalk` | `DataFrame` |  | The odds store's `espn_crosswalk`. |
| `player_xwalk` | `DataFrame` |  | The league's `props_player_xwalk` (`season`, `team`: ESPN team id, `player_name`, `espn_athlete_id`), keyed by ESPN season. |
| `schedule` | `DataFrame` |  | The league's ESPN schedule: `game_id`, `season`, `home_id`, `away_id`. |
| `league` | `str \| None` | `None` | `"nba"`, `"wnba"`, `"mbb"` or `"wbb"` (default NBA). |

**Returns**

`PLAYER_PROPS_SCHEMA`: `game_id`, `season`, `athlete_id` / `team_id` (null when the name is not in the crosswalk for either team in the game), `player_name` (as the books list it), `stat` (`points`, `rebounds`, `assists`, `threes`, `pra`), `line`, `n_books` (books at that line), `over_price` / `under_price` (American) and `over_prob`; an empty frame with those columns when nothing matches.

| col_name | type | description |
|---|---|---|
| `game_id` | Int32 | ESPN game id, the join key to the schedule and box-score frames. |
| `season` | Int32 | ESPN season of the game. |
| `athlete_id` | Int32 | ESPN athlete id from the props player crosswalk; null when the name is not matched for either team. |
| `team_id` | Int32 | ESPN team id of the athlete in this game. |
| `player_name` | String | Player name as the books list it. |
| `stat` | String | Prop stat (points, rebounds, assists, threes, pra = points + rebounds + assists). |
| `line` | Float64 | Closing line most books closed on (the lower line on a tie). |
| `n_books` | UInt32 | Sportsbooks with both sides quoted at that line. |
| `over_price` | Float64 | Median closing over price at the line, American odds. |
| `under_price` | Float64 | Median closing under price at the line, American odds. |
| `over_prob` | Float64 | No-vig probability of the over at the line, median over books. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If the league is unknown. |
| `polars.exceptions.ColumnNotFoundError` | If a required column is missing. |

**Example**

```python
import polars as pl
from sportsdataverse.nba.nba_game_lines import player_props
from sportsdataverse.nba.nba_loaders import load_nba_schedule
odds = "odds-data/odds"  # a local checkout of the odds store
props = player_props(
    pl.read_parquet(f"{odds}/checkpoints/props_2025_0[1-4]_nba.parquet"),
    pl.read_parquet(f"{odds}/espn_crosswalk.parquet"),
    pl.read_parquet(f"{odds}/nba/props_player_xwalk_2025.parquet"),
    load_nba_schedule([2025]),
    league="nba",
)

# One player's points lines

props.filter(pl.col("stat") == "points", pl.col("athlete_id") == 3112335)
```

### player_second_chance_box {#player_second_chance_box}

`player_second_chance_box(pbp: 'pl.DataFrame', player_box: 'pl.DataFrame | None' = None, *, league: 'str | None' = None) -> 'pl.DataFrame'`

Second-chance field goals, free throws and points per shooter, and assists per passer, per game.

As the module docstring defines them: the shooter (`athlete_id_1`) gets the field goals and free throws,
the passer (`athlete_id_2` on an assisted make) `sc_ast`; `sc_pts` is `sc_fg_pts + sc_ft_pts`. The
players' counts add up to `team_second_chance_box`'s wherever the plays name a shooter and passer of
the offense. Join it to the player box on `game_id`, `athlete_id` and `team_id`. Rows without a
`game_id` (in `pbp` or `player_box`) are dropped with a UserWarning.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | Plays in the hoopR / wehoop pbp schema plus `athlete_id_1` / `athlete_id_2`, one or many games; see `second_chance_plays`. |
| `player_box` | `DataFrame \| None` | `None` | The games' player box (`game_id`, `team_id`, `athlete_id`). When given, every boxed player of a counted game gets a row (zeros without a second-chance play), as `~sportsdataverse.nba.nba_game_splits.player_game_splits` does, and a play crediting a player to the other team is left out (a box with no rows gives no rows); without one, every player on a counted play gets a row. |
| `league` | `str \| None` | `None` | `"nba"`, `"wnba"`, `"mbb"` or `"wbb"` (default NBA). |

**Returns**

One row per game, player and team (an empty frame with these columns when there is none): |col_name |type |description | |:----------|:-------|:------------------------------------------------------------------------| |game_id |Int32 |ESPN game id. | |athlete_id |Int32 |ESPN athlete id. | |team_id |Int32 |ESPN team id of the player's team. | |sc_fga |Int64 |Second-chance field-goal attempts the player took. | |sc_fgm |Int64 |Second-chance field goals the player made. | |sc_fg3a |Int64 |Second-chance three-point attempts the player took. | |sc_fg3m |Int64 |Second-chance threes the player made. | |sc_fta |Int64 |Second-chance free-throw attempts the player took. | |sc_ftm |Int64 |Second-chance free throws the player made. | |sc_fg_pts |Int64 |`2 * sc_fgm + sc_fg3m`. | |sc_ft_pts |Int64 |`sc_ftm`. | |sc_pts |Int64 |`sc_fg_pts + sc_ft_pts`. | |sc_ast |Int64 |Assists on second-chance field goals, credited to the passer. | |sc_fg_pct |Float64 |`sc_fgm / sc_fga` (null without an attempt). |

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | ESPN game id, the join key to the play-by-play and box-score frames (Int32, as the releases carry it). |
| `athlete_id` | Int64 | ESPN athlete id, the join key to the player box score (Int32). |
| `team_id` | Int64 | ESPN team id, the join key to the team box score (Int32). |
| `sc_fga` | Int64 | Second-chance field-goal attempts: the offense's attempts after its first offensive rebound of the possession (a missed end-of-period heave left out, as the box leaves it out). |
| `sc_fgm` | Int64 | Second-chance field goals made. |
| `sc_fg3a` | Int64 | Second-chance three-point attempts. |
| `sc_fg3m` | Int64 | Second-chance threes made. |
| `sc_fta` | Int64 | Second-chance free-throw attempts (the offense's technical free throws in the window included). |
| `sc_ftm` | Int64 | Second-chance free throws made. |
| `sc_fg_pts` | Int64 | Second-chance field-goal points: 2 * sc_fgm + sc_fg3m. |
| `sc_ft_pts` | Int64 | Second-chance free-throw points: sc_ftm. |
| `sc_pts` | Int64 | The player's second-chance points: sc_fg_pts + sc_ft_pts. |
| `sc_ast` | Int64 | Assisted second-chance field goals (the make's text credits an assist and names the passer, athlete_id_2); a player's are the passes the player made. |
| `sc_fg_pct` | Float64 | sc_fgm / sc_fga; null without an attempt. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If the league is unknown. |
| `polars.exceptions.ColumnNotFoundError` | If a column the count reads is missing (`athlete_id_1` and `athlete_id_2` included), or a supplied `player_box` lacks `game_id`, `team_id` or `athlete_id`. |

**Example**

```python
import polars as pl
from sportsdataverse.nba.nba_loaders import load_nba_pbp, load_nba_player_boxscore
from sportsdataverse.nba.nba_second_chance import player_second_chance_box
pbp = load_nba_pbp([2025]).filter(pl.col("game_id") == 401705034)
box = load_nba_player_boxscore([2025]).filter(pl.col("game_id") == 401705034)
player_second_chance_box(pbp, box).sort("sc_pts", descending=True)
```

### player_second_chance_season {#player_second_chance_season}

`player_second_chance_season(player_box: 'pl.DataFrame') -> 'pl.DataFrame'`

Second-chance totals per player, team, season and season type, summed from `player_second_chance_box`.

A player traded within the season gets a row per team. Rows without a `game_id` are dropped with a
UserWarning.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `player_box` | `DataFrame` |  | `player_second_chance_box`'s rows with `season` and `season_type` joined on. |

**Returns**

One row per `(season, season_type, athlete_id, team_id)` (an empty frame with these columns when there is none): |col_name |type |description | |:---------------|:-------|:------------------------------------------------------------------------| |season |Int64 |Season. | |season_type |Int64 |ESPN season type (2 regular season, 3 postseason). | |athlete_id |Int32 |ESPN athlete id. | |team_id |Int32 |ESPN team id. | |games |Int64 |Games with a box row. | |sc_fga |Int64 |The season's sum of `player_second_chance_box`'s `sc_fga` (every count likewise, through `sc_ast`). | |sc_fg_pct |Float64 |`sc_fgm / sc_fga` over the season. | |sc_pts_per_game |Float64 |`sc_pts / games`. |

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (2025 is 2024-25; the WNBA season is its calendar year). |
| `season_type` | Int64 | ESPN season type: 2 regular season, 3 postseason (any other kept as its own rows). |
| `athlete_id` | Int64 | ESPN athlete id, the join key to the player box score (Int32). |
| `team_id` | Int64 | ESPN team id, the join key to the team box score (Int32). |
| `games` | Int64 | Games counted (team: game rows; player: games with a box row). |
| `sc_fga` | Int64 | Second-chance field-goal attempts: the offense's attempts after its first offensive rebound of the possession (a missed end-of-period heave left out, as the box leaves it out), summed over the season. |
| `sc_fgm` | Int64 | Second-chance field goals made, summed over the season. |
| `sc_fg3a` | Int64 | Second-chance three-point attempts, summed over the season. |
| `sc_fg3m` | Int64 | Second-chance threes made, summed over the season. |
| `sc_fta` | Int64 | Second-chance free-throw attempts (the offense's technical free throws in the window included), summed over the season. |
| `sc_ftm` | Int64 | Second-chance free throws made, summed over the season. |
| `sc_fg_pts` | Int64 | Second-chance field-goal points: 2 * sc_fgm + sc_fg3m, summed over the season. |
| `sc_ft_pts` | Int64 | Second-chance free-throw points: sc_ftm, summed over the season. |
| `sc_pts` | Int64 | The player's second-chance points: sc_fg_pts + sc_ft_pts. |
| `sc_ast` | Int64 | Assisted second-chance field goals (the make's text credits an assist and names the passer, athlete_id_2); a player's are the passes the player made, summed over the season. |
| `sc_fg_pct` | Float64 | sc_fgm / sc_fga; null without an attempt, from the season's sums. |
| `sc_pts_per_game` | Float64 | sc_pts / games. |

**Raises**

| Exception | Description |
|---|---|
| `polars.exceptions.ColumnNotFoundError` | If `game_id`, `athlete_id`, `team_id`, `season`, `season_type` or a count is missing. |
| `ValueError` | If `season` or `season_type` is not a whole number (2.5 or "2.5", NaN, infinity or a string that is no number). |

**Example**

```python
from sportsdataverse.nba.nba_loaders import load_nba_pbp, load_nba_player_boxscore
from sportsdataverse.nba.nba_second_chance import player_second_chance_box, player_second_chance_season
box = load_nba_player_boxscore([2025])
games = player_second_chance_box(load_nba_pbp([2025]), box).join(
    box.select("game_id", "athlete_id", "team_id", "season", "season_type").unique(),
    on=["game_id", "athlete_id", "team_id"],
)
player_second_chance_season(games).sort("sc_pts", descending=True)
```

### player_stat_games {#player_stat_games}

`player_stat_games(player_logs: 'pl.DataFrame', possessions: 'pl.DataFrame', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

One row per player-game: league-relative stat totals and exposures, sorted by player and date.

The league rate a game is centered on is the season's rate through that day, so a row never changes when
later games are added. A player-game with no full-lineup possession is dropped.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `player_logs` | `DataFrame` |  | `leaguegamelog` `P` rows (`game_id`, `game_date`, `player_id`, `team_id` and the box counts), any number of seasons. |
| `possessions` | `DataFrame` |  | Possession+lineup rows of the same games, with `game_id` and `season`. |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of polars. |

**Returns**

`player_id` (Int64), `game_id` (Utf8), `game_date` (Date), `season` / `team_id` (Int64) and, per stat of `STAT_EXPOSURE`, `{stat}_x` (total minus league rate times exposure), `{stat}_n` (exposure) and `{stat}_lg` (the league rate), Float64.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA stats person id. |
| `game_id` | String | NBA stats game id (10 characters, leading zeros kept). |
| `game_date` | Date | Date of the game. |
| `season` | Int64 | Season (end year) of the game. |
| `team_id` | Int64 | NBA stats id of the team the player played for in the game. |
| `pts_x` | Float64 | Points in the game minus the league rate times the player's offensive on-court possessions. |
| `fga_x` | Float64 | Field goal attempts in the game minus the league rate times the player's offensive on-court possessions. |
| `fg3a_x` | Float64 | Three-point attempts in the game minus the league rate times the player's offensive on-court possessions. |
| `fta_x` | Float64 | Free throw attempts in the game minus the league rate times the player's offensive on-court possessions. |
| `ast_x` | Float64 | Assists in the game minus the league rate times the player's offensive on-court possessions. |
| `oreb_x` | Float64 | Offensive rebounds in the game minus the league rate times the player's offensive on-court possessions. |
| `tov_x` | Float64 | Turnovers in the game minus the league rate times the player's offensive on-court possessions. |
| `dreb_x` | Float64 | Defensive rebounds in the game minus the league rate times the player's defensive on-court possessions. |
| `stl_x` | Float64 | Steals in the game minus the league rate times the player's defensive on-court possessions. |
| `blk_x` | Float64 | Blocks in the game minus the league rate times the player's defensive on-court possessions. |
| `pf_x` | Float64 | Personal fouls in the game minus the league rate times the player's defensive on-court possessions. |
| `fg3_pct_x` | Float64 | Three-pointers made minus the league three-point percentage times the player's attempts in the game. |
| `mpg_x` | Float64 | Minutes in the game minus the league's minutes per player-game. |
| `pts_n` | Float64 | Offensive on-court possessions of the player in the game. |
| `fga_n` | Float64 | Offensive on-court possessions of the player in the game. |
| `fg3a_n` | Float64 | Offensive on-court possessions of the player in the game. |
| `fta_n` | Float64 | Offensive on-court possessions of the player in the game. |
| `ast_n` | Float64 | Offensive on-court possessions of the player in the game. |
| `oreb_n` | Float64 | Offensive on-court possessions of the player in the game. |
| `tov_n` | Float64 | Offensive on-court possessions of the player in the game. |
| `dreb_n` | Float64 | Defensive on-court possessions of the player in the game. |
| `stl_n` | Float64 | Defensive on-court possessions of the player in the game. |
| `blk_n` | Float64 | Defensive on-court possessions of the player in the game. |
| `pf_n` | Float64 | Defensive on-court possessions of the player in the game. |
| `fg3_pct_n` | Float64 | Three-point attempts in the game. |
| `mpg_n` | Float64 | 1 for every row: one game. |
| `pts_lg` | Float64 | League points per on-court possession in the season's games through that day. |
| `fga_lg` | Float64 | League field goal attempts per on-court possession in the season's games through that day. |
| `fg3a_lg` | Float64 | League three-point attempts per on-court possession in the season's games through that day. |
| `fta_lg` | Float64 | League free throw attempts per on-court possession in the season's games through that day. |
| `ast_lg` | Float64 | League assists per on-court possession in the season's games through that day. |
| `oreb_lg` | Float64 | League offensive rebounds per on-court possession in the season's games through that day. |
| `tov_lg` | Float64 | League turnovers per on-court possession in the season's games through that day. |
| `dreb_lg` | Float64 | League defensive rebounds per on-court possession in the season's games through that day. |
| `stl_lg` | Float64 | League steals per on-court possession in the season's games through that day. |
| `blk_lg` | Float64 | League blocks per on-court possession in the season's games through that day. |
| `pf_lg` | Float64 | League personal fouls per on-court possession in the season's games through that day. |
| `fg3_pct_lg` | Float64 | League three-point percentage (0 to 1) of the season's games through that day. |
| `mpg_lg` | Float64 | League minutes per player-game of the season's games through that day. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If the logs and possessions share no game. |

**Example**

```python
from sportsdataverse.nba.nba_stat_memory import player_stat_games
games = player_stat_games(logs["player"], possessions)
```

### predict_margin {#predict_margin}

`predict_margin(home_net: 'float', away_net: 'float', *, home_pace: 'float', away_pace: 'float', neutral: 'bool' = False, league_id: 'str' = '00') -> 'float'`

Expected home-minus-away margin from two adjusted net ratings.

The AdjNet difference (points/100 possessions) is scaled by
`home_pace * away_pace / margin_pace` before the home-court advantage
is added. `margin_pace` is the league's fixed margin divisor, not the season's
average pace `predict_total` uses.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `home_net` | `float` |  | Home team's adjusted net rating (`adj_net_rtg`). |
| `away_net` | `float` |  | Away team's adjusted net rating. |
| `home_pace` | `float` |  | Home team's adjusted pace. |
| `away_pace` | `float` |  | Away team's adjusted pace. |
| `neutral` | `bool` | `False` | True for a neutral-site game (no home-court advantage). |
| `league_id` | `str` | `'00'` | `"00"`/`"10"`/`"20"` -- selects the fitted HFA and `margin_pace`. |

**Returns**

Expected margin in points (positive favors the home team).

**Example**

```python
from sportsdataverse.nba.nba_game_predict import predict_margin
predict_margin(10.0, -2.0, home_pace=100.0, away_pace=98.0, neutral=False)
```

### predict_total {#predict_total}

`predict_total(home_off: 'float', home_def: 'float', away_off: 'float', away_def: 'float', home_pace: 'float', away_pace: 'float', *, league_id: 'str' = '00', avg_pace: 'float | None' = None) -> 'float'`

Expected total points from adjusted ratings and paces.

Expected possessions are `expected_possessions` times the league's
`game_length` (a real total includes overtime); each side's
expected points per 100 possessions blend its offense with the
opponent's defense (`0.5 * (off + opp_def)`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `home_off` | `float` |  | Home adjusted offensive rating (points/100 poss). |
| `home_def` | `float` |  | Home adjusted defensive rating. |
| `away_off` | `float` |  | Away adjusted offensive rating. |
| `away_def` | `float` |  | Away adjusted defensive rating. |
| `home_pace` | `float` |  | Home team's adjusted pace. |
| `away_pace` | `float` |  | Away team's adjusted pace. |
| `league_id` | `str` | `'00'` | `"00"`/`"10"`/`"20"` -- selects the game length and the default average pace. |
| `avg_pace` | `float \| None` | `None` | The season's average pace. `None` uses the league constant, the 2024 average. |

**Returns**

Expected combined points scored by both teams.

**Example**

```python
from sportsdataverse.nba.nba_game_predict import predict_total
predict_total(118.0, 108.0, 110.0, 112.0, 100.0, 98.0)
```

### raw_game_efficiency {#raw_game_efficiency}

`raw_game_efficiency(schedule: 'pl.DataFrame', team_box: 'pl.DataFrame') -> 'pl.DataFrame'`

Per-team, per-game possessions + raw offensive/defensive rating.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `schedule` | `DataFrame` |  | Frame with `game_id, season, date, home_team_id, away_team_id, neutral_site` (ids cast to `Utf8` here), and ESPN's `status_period` and `format_regulation_periods` for the overtime count. |
| `team_box` | `DataFrame` |  | Per-team box score with `game_id, team_id, field_goals_attempted, offensive_rebounds, turnovers, free_throws_attempted, team_score`. |

**Returns**

One row per (game_id, team_id): `game_id, season, date, team_id, opp_team_id, is_home, neutral_site, poss, off_rtg, def_rtg, ot_periods`. `poss` counts the whole game, overtime included, and `ot_periods` is 0 when the schedule does not say. Empty input returns that schema with zero rows.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `season` | Int64 | Season year. |
| `date` | Date | Date in YYYY-MM-DD format. |
| `team_id` | String | Unique team identifier. |
| `opp_team_id` | String | Identifier of the opposing team in the game, stored as text and taken from the other team row of the same game in the team box score. |
| `is_home` | Boolean | Whether the team was home. |
| `neutral_site` | Boolean | Neutral site. |
| `poss` | Float64 | Poss. |
| `off_rtg` | Float64 | Raw (unadjusted) offensive rating: the team's points scored per 100 possessions in the game, computed as 100 * points / poss. |
| `def_rtg` | Float64 | Raw (unadjusted) defensive rating: the opponent's points per 100 possessions in the game, computed as 100 * opponent points / poss; lower is better. |
| `ot_periods` | Int64 | Overtimes the game went to: ESPN's status_period minus format_regulation_periods, 0 when the schedule lacks them. poss counts the overtime; adjust_tempo / adjust_pace scale it out. |

**Example**

```python
from sportsdataverse.nba.nba_loaders import load_nba_schedule, load_nba_team_boxscore
from sportsdataverse.nba.nba_team_ratings import raw_game_efficiency
eff = raw_game_efficiency(load_nba_schedule([2024]), load_nba_team_boxscore([2024]))
```

### render_report {#render_report}

`render_report(report: 'ValidationReport') -> 'str'`

Render a `ValidationReport` as a human-readable markdown validation card.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `report` | `ValidationReport` |  | A populated `ValidationReport` from `validate_model`. |

**Returns**

A multi-section markdown string with one `##` heading per oracle. Sections whose oracle result is `None` (either skipped or not applicable for a point-estimate model) are rendered as `- n/a`.

**Example**

```python
from sportsdataverse.nba.nba_model_validation import (
    RidgeRapmModel, validate_model, render_report,
)

rep = validate_model(RidgeRapmModel(), season_frames, model_name="plain_rapm")
md = render_report(rep)
print(md)

# Capture the markdown string for downstream use

with open("validation_card.md", "w") as f:
    f.write(render_report(rep))
```

### run_current_impact {#run_current_impact}

`run_current_impact(possessions: 'pl.DataFrame', priors: 'pl.DataFrame', as_of: 'Sequence[dt.date]', *, params: 'CurrentImpactParams | None' = None) -> 'dict[dt.date, tuple[int, dict[int, Rating]]]'`

One pass of the filter over `possessions`, snapshotting before each `as_of` date.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `possessions` | `DataFrame` |  | Possessions with `game_id`, `game_date`, `season`, `points`, `offense_team_id`, `defense_team_id` and the lineups, any number of seasons. |
| `priors` | `DataFrame` |  | `CURRENT_IMPACT_PRIOR_SCHEMA` rows; a game uses the latest `prior_date` on or before its date (the caller builds each from games before that date: `current_impact_prior`). |
| `as_of` | `Sequence[date]` |  | Snapshot dates; a snapshot holds every game dated strictly before it. |
| `params` | `CurrentImpactParams \| None` | `None` | The shock and decay SDs (default the NBA's; other leagues must pass theirs). |

**Returns**

`{as_of: (season, ratings)}`: `ratings` as `CurrentImpactFilter.ratings`, `season` of the last game before the date (0 when none).

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If the possessions are not NBA games and `params` is not given (the NBA SDs would apply). |

### score_win_prob {#score_win_prob}

`score_win_prob(pbp: 'pl.DataFrame', *, league_id: 'Optional[str]' = None, league: 'Optional[str]' = None, regulation_periods: 'Optional[int]' = None, neutral_site: 'Optional[bool]' = False, rated_home_prob: 'Optional[float]' = None) -> 'pl.DataFrame'`

Per-play home win probability, its play-to-play delta, and the prior, for one game.

NBA and WNBA games score with the NBA / WNBA in-game booster
(`~sportsdataverse.nba.nba_game_predict.nba_in_game_win_prob`), men's and women's college
games with the men's / women's college booster
(`~sportsdataverse.mbb.mbb_game_predict.mbb_in_game_win_prob`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | One game in the basketball pbp schema (needs `home_team_spread`, `game_spread_available`, `period_number`, `start_game_seconds_remaining`, the period clock (`start_quarter_seconds_remaining` or `start_period_seconds_remaining`), `home_score`, `away_score`, `team_id`, `home_team_id`), in play order. |
| `league_id` | `Optional[str]` | `None` | Legacy alias: `"00"` NBA / `"10"` WNBA. |
| `league` | `Optional[str]` | `None` | `"nba"`, `"wnba"`, `"mbb"` or `"wbb"` (default NBA). |
| `regulation_periods` | `Optional[int]` | `None` | The game's regulation periods (2 halves, 4 quarters); default from the frame's `season` via `game_regulation_periods`. |
| `neutral_site` | `Optional[bool]` | `False` | Whether the game is at a neutral site: no home-court advantage in a lineless prior; see `home_prior`. |
| `rated_home_prob` | `Optional[float]` | `None` | The game's rated pregame home win probability (NBA / WNBA: `~sportsdataverse.nba.nba_rated_prior.nba_rated_priors`), the prior when there is no line; see `home_prior`. |

**Returns**

The input plus `pregame_home_prob`, `prior_source` (`"spread"`, `"rated"`, `"neutral"` or `"hfa"`), `wp_regime`, `home_win_prob` and `wp_delta` (the first play's delta is measured from the prior). `home_win_prob` is settled to 1.0 / 0.0 on "End Game" / "End Period" rows (`type_text`) from the last regulation period on (period 2 in a halves game, 4 in a quarters game) where the score is not tied, before `wp_delta` is taken; tied rows go to overtime and keep the model value. A frame without `type_text` is not settled. An empty input returns an empty frame with those columns. A null `home_score` / `away_score` means "no change" and is carried forward within the game for the model (a null before the first score is 0); the returned `home_score` / `away_score` are left as given.

| col_name | type | description |
|---|---|---|
| `pregame_home_prob` | Float64 | Pregame home win probability fed to the in-game model: Phi(home_team_spread / margin_sd) when a line existed, else rated_home_prob when the caller passed one (nba_rated_priors), else home-court advantage alone (0.5 at a neutral site). |
| `prior_source` | String | Where the prior came from: "spread" (a real line), "rated" (no line; the as-of team-ratings prior passed as rated_home_prob), "hfa" (no line and no rating; home-court advantage only, so the default +2.5 never reaches the model) or "neutral" (no line or rating at a neutral site; prior 0.5). |
| `wp_regime` | String | "reg" for regulation plays; "ot" for plays after the last regulation period (period 3 on in a halves game, 5 on in a quarters game), scored on the overtime period clock as a five-minute endgame. |
| `home_win_prob` | Float64 | Home win probability before the play from the bundled in-game model (score margin, time left, the prior, possession). |
| `wp_delta` | Float64 | Change in home win probability from the previous play; the first play's delta is measured from the pregame prior. |

**Raises**

| Exception | Description |
|---|---|
| `polars.exceptions.ColumnNotFoundError` | If a required column is missing (`home_team_spread`, `game_spread_available`, `period_number`, `start_game_seconds_remaining`, `home_score`, `away_score`, `team_id`, `home_team_id`, or neither period clock column). |
| `ValueError` | If the league is unknown, `league` contradicts `league_id`, or `pbp` holds more than one `game_id`. |

**Example**

```python
import polars as pl
from sportsdataverse.nba.nba_game_page import score_win_prob
from sportsdataverse.nba.nba_loaders import load_nba_pbp
one = load_nba_pbp([2024]).filter(pl.col("game_id") == 401585828)
wp = score_win_prob(one)

# Biggest swings

wp.sort(pl.col("wp_delta").abs(), descending=True).select("text", "wp_delta").head(10)

# A men's college tournament game

from sportsdataverse.mbb.mbb_loaders import load_mbb_pbp
one = load_mbb_pbp([2026]).filter(pl.col("game_id") == 401830342)
score_win_prob(one, league="mbb", neutral_site=True)
```

### season_game_excitement {#season_game_excitement}

`season_game_excitement(pbp: 'pl.DataFrame', *, league_id: 'str | None' = None, league: 'str | None' = None, schedule: 'pl.DataFrame | None' = None) -> 'pl.DataFrame'`

Every game's excitement index, lead changes and biggest swing, ranked within its season.

Scores each game with `score_win_prob` and `game_excitement`, then ranks the
completed games of each season by GEI. A game whose pbp stops before the end (a truncated
release) keeps its GEI so far but is not ranked. For NBA and WNBA, the exhibitions the
`schedule` marks (All-Star games and Rising Stars: `type_abbreviation` `ALLSTAR` or a
`notes_headline` naming one) are left out, so they neither appear nor take a rank; college
schedules carry no such games.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | Plays of one league in the basketball pbp schema (a season's `load_<league>_pbp` release, or any set of games), the columns `score_win_prob` needs plus `game_id` and `season`. |
| `league_id` | `str \| None` | `None` | Legacy alias: `"00"` NBA / `"10"` WNBA. |
| `league` | `str \| None` | `None` | `"nba"`, `"wnba"`, `"mbb"` or `"wbb"` (default NBA). |
| `schedule` | `DataFrame \| None` | `None` | Optional `load_<league>_schedule` frame; its `game_id` / `neutral_site` give each game's neutral site for the prior (games it lacks are not neutral), and its `type_abbreviation` / `notes_headline` (when present) the NBA / WNBA exhibitions to drop. Without a schedule nothing is dropped. |

**Returns**

One row per game, sorted by `season` then `game_id`: `game_id`, `season`, `gei`, `lead_changes`, `max_swing_pts`, `completed`, `gei_rank` (1 = the season's most exciting completed game, ties share the best rank), `gei_pct` (the share of the season's completed games with a GEI at or below this one, so the top game is 1.0), `gei_n` (the season's completed games), then `game_excitement`'s comeback low: `winner_team_id`, `winner_low_wp` (0-1), `winner_low_period` and `winner_low_clock`. The three rank columns are null for a game that is not completed, the four winner columns for one that is not completed or ends tied. An empty input returns an empty frame with these columns.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | ESPN game id, the join key to the play-by-play and box-score frames. |
| `season` | Int64 | Season year as the pbp release labels it (the year the season ends). |
| `gei` | Float64 | Game excitement index: the league's mean plays per game (GEI_SCALE) / the game's plays x the sum of the absolute play-to-play home win-probability changes, the first from the pregame prior and, in a completed game, the last play to the result; football's Game on Paper formula with a per-league scale. |
| `lead_changes` | Int64 | How often the scoring leader flipped; a tie is not a lead, so one side ahead, tied, then the other ahead counts once. |
| `max_swing_pts` | Float64 | Largest single-play home win-probability change, in percentage points, with no team named. |
| `completed` | Boolean | Whether the pbp reaches the end of the game (an End Game / End Period row from the last regulation period on with the score not tied), so the last play was taken to the result. |
| `gei_rank` | Int64 | Rank of gei among the season's completed games, 1 = most exciting, ties share the best rank; null for a game that is not completed. |
| `gei_pct` | Float64 | Share of the season's completed games with a gei at or below this one (the top game is 1.0); null for a game that is not completed. |
| `gei_n` | Int64 | Number of completed games in the season the rank and percentile are taken over; null for a game that is not completed. |
| `winner_team_id` | Int64 | ESPN team id of the eventual winner; null for a game that is not completed or ends tied. |
| `winner_low_wp` | Float64 | The comeback low: the lowest win probability (0-1) the eventual winner had after any play, from the same WP series gei sums (the pregame prior is not a play); null for a game that is not completed or ends tied. |
| `winner_low_period` | Int64 | Period of the play at the winner's low (the earliest, on a tie); null with no winner. |
| `winner_low_clock` | String | Game clock (ESPN clock_display_value) of the play at the winner's low; null with no winner. |

**Raises**

| Exception | Description |
|---|---|
| `polars.exceptions.ColumnNotFoundError` | If a required column is missing. |
| `ValueError` | If the league is unknown or `league` contradicts `league_id`. |

**Example**

```python
from sportsdataverse.nba.nba_game_page import season_game_excitement
from sportsdataverse.wnba.wnba_loaders import load_wnba_pbp, load_wnba_schedule
gei = season_game_excitement(load_wnba_pbp([2025]), league="wnba", schedule=load_wnba_schedule([2025]))

# The season's best games

gei.sort("gei_rank", nulls_last=True).head(10)
```

### season_gram {#season_gram}

`season_gram(possessions: 'pl.DataFrame') -> 'SeasonGram'`

The `SeasonGram` of a possession frame (rows with a full lineup).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `possessions` | `DataFrame` |  | Possession+lineup rows (`points`, `off_player_1..5`, `def_player_1..5`). |

**Returns**

The season's `SeasonGram`.

### second_chance_plays {#second_chance_plays}

`second_chance_plays(pbp: 'pl.DataFrame', *, league: 'str | None' = None) -> 'pl.DataFrame'`

The plays with their possession, chance number and second-chance flags (works mid-game).

As the module docstring defines them. One or many games; each game's plays are read in
`order_index` order where the game's is complete and distinct (`order_repairs`), else
`game_play_number` order, and the rows come back in their input order. Rows without a `game_id` are
dropped with a UserWarning.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | Plays in the hoopR / wehoop pbp schema (`load_<league>_pbp` or `game_page_frames(...)["pbp"]`): `game_id`, `game_play_number`, `period_number`, a period clock (`start_quarter_seconds_remaining` or `start_period_seconds_remaining`), `team_id`, `type_text`, `text`, `shooting_play`, `scoring_play`, `home_score`, `away_score`, `home_team_id`, `away_team_id`; `points_attempted` if present (else the text marks a three). |
| `league` | `str \| None` | `None` | `"nba"`, `"wnba"`, `"mbb"` or `"wbb"` (default NBA); every league counts alike. |

**Returns**

`pbp` (less its rows without a `game_id`) plus these columns (null on a play before its period's first play that names an offense, as a possession ends with its period; `sc_play_pts` is 0 there): |col_name |type |description | |:---------------------------|:-------|:------------------------------------------------------------| |possession_number |Int64 |The play's possession, 1-based within the game. | |offense_team_id |Int32 |The possession's offense (ESPN team id). | |chance_number |Int64 |1 + the possession's offensive rebounds before this play. | |is_second_chance_possession |Boolean |The possession has an offensive rebound. | |is_second_chance_play |Boolean |The play is after the possession's first offensive rebound (`chance_number >= 2`). | |sc_play_pts |Int64 |The offense's points on a counted second-chance make (2, 3 or 1), else 0. |

| col_name | type | description |
|---|---|---|
| `possession_number` | Int64 | The play's possession, 1-based within the game (a field-goal attempt, a non-technical free throw, a turnover or a rebound names the offense; the possession runs until such a play is the other team's or the period ends). Null before the game's first play that names an offense. |
| `offense_team_id` | Int64 | ESPN team id of the possession's offense. Null where possession_number is null. |
| `chance_number` | Int64 | 1 + the possession's offensive rebounds before this play (team rebounds included; not the dead-ball one between two free throws, one after a technical free throw or one with no time left). Null where possession_number is null. |
| `is_second_chance_possession` | Boolean | The play's possession has an offensive rebound (true on every play of it, before the rebound too). Null where possession_number is null. |
| `is_second_chance_play` | Boolean | The play is after the possession's first offensive rebound, to the end of the possession (chance_number >= 2); the rebound itself is not. Defensive plays in the window are flagged but count nothing. Null where possession_number is null. |
| `sc_play_pts` | Int64 | Points the offense scored on this play as a counted second-chance make: 2, 3 or 1 (a free throw), else 0. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If the league is unknown. |
| `polars.exceptions.ColumnNotFoundError` | If a column the count reads is missing. |

**Example**

```python
import polars as pl
from sportsdataverse.nba.nba_loaders import load_nba_pbp
from sportsdataverse.nba.nba_second_chance import second_chance_plays
pbp = load_nba_pbp([2025]).filter(pl.col("game_id") == 401705034)
second_chance_plays(pbp).filter(pl.col("is_second_chance_play") == True).select("text")

# A live game

from sportsdataverse.nba.nba_game_page import game_page_frames
from sportsdataverse.wnba.wnba_pbp import espn_wnba_pbp
fr = game_page_frames(espn_wnba_pbp(401726992, return_parsed=False), league="wnba")
second_chance_plays(fr["pbp"], league="wnba")
```

### shot_coordinates {#shot_coordinates}

`shot_coordinates(pbp: 'pl.DataFrame') -> 'pl.DataFrame'`

Shot locations in the court frame the Game on Paper hex chart uses.

ESPN's play coordinates are feet across the court with the hoop at `(25, 0)` and `y`
growing toward half court (measured on 401766458: dunks at `y` about 2, a 22-foot corner
three at `(3, 0)`). The chart wants tenths of a foot with the hoop at the origin, so
`x_legacy = (x - 25) * 10` and `y_legacy = y * 10`. Free throws carry no real location
(the NBA frame pins them to `(25, 13.75)`, the college frames to the rim, `(25, 0)`;
`(?i)free ?throw` matches `Free Throw - 1 of 2` and college `MadeFreeThrow`) and ESPN's
missing-coordinate sentinel is a large negative number; both become `null`, as does every
non-shooting play.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | Plays in the `load_nba_pbp` schema (`shooting_play`, `type_text`, `coordinate_x_raw`, `coordinate_y_raw`). |

**Returns**

The input plus `x_legacy` and `y_legacy` (Float64).

| col_name | type | description |
|---|---|---|
| `x_legacy` | Float64 | Shot location in tenths of a foot with the hoop at the origin, x across the court; null for free throws, unlocated shots and non-shooting plays. |
| `y_legacy` | Float64 | Shot location in tenths of a foot with the hoop at the origin, y toward half court; null for free throws, unlocated shots and non-shooting plays. |

**Raises**

| Exception | Description |
|---|---|
| `polars.exceptions.ColumnNotFoundError` | If a required column is missing (`shooting_play`, `type_text`, `coordinate_x_raw`, `coordinate_y_raw`). |

**Example**

```python
import polars as pl
from sportsdataverse.nba.nba_game_page import shot_coordinates
from sportsdataverse.nba.nba_loaders import load_nba_pbp
pbp = load_nba_pbp([2025]).filter(pl.col("game_id") == 401766458)
shots = shot_coordinates(pbp).filter(pl.col("x_legacy").is_not_null())
shots.select("text", "x_legacy", "y_legacy").head()
```
