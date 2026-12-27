---
title: "Women's college basketball — additional Python functions — Models and calculators: wbb_adjusted–win_prob"
sidebar_label: "Models and calculators: wbb_adjusted–win_prob"
sidebar_position: 13
description: "Women's college basketball — additional Python functions — Models and calculators: wbb_adjusted–win_prob — function reference in sdv-py, the SportsDataverse Python package."
---
# Women's college basketball — additional Python functions — Models and calculators: wbb_adjusted–win_prob

### wbb_adjusted_breakdowns {#wbb_adjusted_breakdowns}

`wbb_adjusted_breakdowns(seasons: 'int | list[int]', *, metrics: 'Sequence[str] | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Women's season opponent-adjusted team rates, shrunk toward the league mean.

Delegates to `sportsdataverse.mbb.mbb_adjusted_breakdowns.mbb_adjusted_breakdowns` with
`league="womens"`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | A season (e.g. `2025` = 2024-25) or list of seasons. ESPN's women's box has no turnovers before 2009. |
| `metrics` | `Sequence[str] \| None` | `None` | Rates to return, in that order (default: every published one): `"efg"`, `"orb"`, `"three_share"`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per (season, team) rated: `season`, `team_id`, `team`, then `<rate>_<side>_raw`, `_adj`, `_shrunk` (the display value), `_n` and `_rank` for `efg` and `orb` on both sides (`off` = the team's own, `def` = what it allowed) and `three_share` allowed.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (2025 = 2024-25). |
| `team_id` | String | ESPN team id (text). |
| `team` | String | ESPN display name (null where the schedule has none). |
| `efg_off_raw` | Float64 | Mean effective field-goal percentage per game, in percent, before any adjustment. |
| `efg_off_adj` | Float64 | Opponent-adjusted effective field-goal percentage, in percent: the mean of its games, each less how far the opponent's level is from the season average and less the effect of playing at home or away. |
| `efg_off_shrunk` | Float64 | The display value: efg_off_adj pulled toward the season's mean team by games / (games + k), k frozen. |
| `efg_off_n` | Int64 | Rated games behind the efg_off columns. |
| `efg_off_rank` | Int64 | Rank on efg_off_shrunk within the season, highest first. |
| `efg_def_raw` | Float64 | Mean effective field-goal percentage allowed per game, in percent, before any adjustment. |
| `efg_def_adj` | Float64 | Opponent-adjusted effective field-goal percentage allowed, in percent: the mean of its games, each less how far the opponent's level is from the season average and less the effect of playing at home or away. |
| `efg_def_shrunk` | Float64 | The display value: efg_def_adj pulled toward the season's mean team by games / (games + k), k frozen. |
| `efg_def_n` | Int64 | Rated games behind the efg_def columns. |
| `efg_def_rank` | Int64 | Rank on efg_def_shrunk within the season, lowest first. |
| `orb_off_raw` | Float64 | Mean offensive rebound percentage per game, in percent, before any adjustment. |
| `orb_off_adj` | Float64 | Opponent-adjusted offensive rebound percentage, in percent: the mean of its games, each less how far the opponent's level is from the season average and less the effect of playing at home or away. |
| `orb_off_shrunk` | Float64 | The display value: orb_off_adj pulled toward the season's mean team by games / (games + k), k frozen. |
| `orb_off_n` | Int64 | Rated games behind the orb_off columns. |
| `orb_off_rank` | Int64 | Rank on orb_off_shrunk within the season, highest first. |
| `orb_def_raw` | Float64 | Mean offensive rebound percentage allowed per game, in percent, before any adjustment. |
| `orb_def_adj` | Float64 | Opponent-adjusted offensive rebound percentage allowed, in percent: the mean of its games, each less how far the opponent's level is from the season average and less the effect of playing at home or away. |
| `orb_def_shrunk` | Float64 | The display value: orb_def_adj pulled toward the season's mean team by games / (games + k), k frozen. |
| `orb_def_n` | Int64 | Rated games behind the orb_def columns. |
| `orb_def_rank` | Int64 | Rank on orb_def_shrunk within the season, lowest first. |
| `three_share_def_raw` | Float64 | Mean three-point share of the field-goal attempts allowed per game, in percent, before any adjustment. |
| `three_share_def_adj` | Float64 | Opponent-adjusted three-point share of the field-goal attempts allowed, in percent: the mean of its games, each less how far the opponent's level is from the season average and less the effect of playing at home or away. |
| `three_share_def_shrunk` | Float64 | The display value: three_share_def_adj pulled toward the season's mean team by games / (games + k), k frozen. |
| `three_share_def_n` | Int64 | Rated games behind the three_share_def columns. |
| `three_share_def_rank` | Int64 | Rank on three_share_def_shrunk within the season, lowest first. |

**Example**

```python
from sportsdataverse.wbb import wbb_adjusted_breakdowns
bd = wbb_adjusted_breakdowns(2025)
bd.sort("orb_off_rank").select("team", "orb_off_raw", "orb_off_adj", "orb_off_shrunk").head()
```

### wbb_adjustment_ledger {#wbb_adjustment_ledger}

`wbb_adjustment_ledger(seasons: 'int | list[int]', *, loo: 'bool' = True, main_group: 'bool' = False, team_names: 'bool' = False, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Women's per-(game, team) adjustment ledger: each game's term in the season AdjEM.

Delegates to `sportsdataverse.mbb.mbb_adjustment_ledger.mbb_adjustment_ledger`
with `league="womens"`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | A season (e.g. `2025` = 2024-25) or list of seasons. |
| `loo` | `bool` | `True` | Fill `loo_influence`. |
| `main_group` | `bool` | `False` | Rate only each season's main schedule group (2020 raises without it). |
| `team_names` | `bool` | `False` | Append the display names `team` and `opponent`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per (season, game_id, team_id) in `~sportsdataverse.mbb.mbb_adjustment_ledger.LEDGER_SCHEMA`, plus `team` and `opponent` with `team_names=True`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (2025 = 2024-25). |
| `game_id` | String | ESPN game id (text). |
| `date` | Date | Calendar day the game was played (ESPN's game_date), the key an as-of cutoff compares against. |
| `team_id` | String | ESPN team id (text) of the team this row describes. |
| `opp_team_id` | String | ESPN team id (text) of its opponent. |
| `is_home` | Boolean | True when the team is the home side. |
| `neutral_site` | Boolean | True for a neutral-site game (no home edge). |
| `poss` | Float64 | Possessions in the game (box estimate averaged over both teams). |
| `off_eff` | Float64 | Points scored per 100 possessions in the game. |
| `def_eff` | Float64 | Points allowed per 100 possessions in the game. |
| `league_avg` | Float64 | The season's mean off_eff over every game row: the solver's baseline. |
| `home_term` | Float64 | Home edge on the net rating for this row: +hfa at home, -hfa away, 0 neutral (split +-hfa/2 between the offense and defense terms). |
| `opp_adj_o` | Float64 | The opponent's season adjusted offensive efficiency (adj_o) at the fixed point. |
| `opp_adj_d` | Float64 | The opponent's season adjusted defensive efficiency (adj_d) at the fixed point. |
| `opp_adj_em` | Float64 | The opponent's season adjusted efficiency margin (adj_em). |
| `game_adj_o` | Float64 | The game's offensive term: off_eff - (opp_adj_d - league_avg) - home_term / 2. The team's adj_o is the mean of these over its games. |
| `game_adj_d` | Float64 | The game's defensive term: def_eff - (opp_adj_o - league_avg) + home_term / 2. The team's adj_d is the mean over its games. |
| `game_adj_em` | Float64 | game_adj_o - game_adj_d = (off_eff - def_eff) + opp_adj_em - home_term: the game's term in the season adj_em. |
| `games` | Int64 | The team's games in the season (the solver's count). |
| `weight` | Float64 | The game's weight in the team's season rating: 1 / games. |
| `contribution_o` | Float64 | game_adj_o * weight: per team these sum to adj_o (to 1e-6). |
| `contribution_d` | Float64 | game_adj_d * weight: per team these sum to adj_d (to 1e-6). |
| `contribution_em` | Float64 | game_adj_em * weight: per team these sum to adj_em (to 1e-6). |
| `adj_o` | Float64 | The team's season adjusted offensive efficiency (no preseason prior), solved to 1e-12; mbb_team_ratings stops at 1e-4, so it can differ by about 4e-4. |
| `adj_d` | Float64 | The team's season adjusted defensive efficiency (no preseason prior), on the same basis as adj_o (lower is better). |
| `adj_em` | Float64 | adj_o - adj_d: the team's season adjusted efficiency margin. |
| `loo_influence` | Float64 | How far the team's adj_em would move without this game: adj_em minus the adj_em of a rerun without it (exact, from the graph-Laplacian form). Null for a team whose only game it is. |

**Example**

```python
from sportsdataverse.wbb.wbb_adjustment_ledger import wbb_adjustment_ledger
wbb_adjustment_ledger(2025).sort("loo_influence").head()
```

### wbb_bracket_sim {#wbb_bracket_sim}

`wbb_bracket_sim(seeded_field: 'pl.DataFrame', ratings: 'pl.DataFrame', *, n_sims: 'int' = 10000, seed: 'int' = 0, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Women's single-elimination bracket Monte Carlo.

Delegates to `sportsdataverse.mbb.mbb_season_sim.mbb_bracket_sim` with `league="womens"`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seeded_field` | `DataFrame` |  | Bracket-ordered rows with `team_id` (adjacent rows meet in round 1). |
| `ratings` | `DataFrame` |  | One row per team (`team_id, adj_em`). |
| `n_sims` | `int` | `10000` | Number of simulated brackets. |
| `seed` | `int` | `0` | RNG seed (deterministic output). |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per field team: `team_id, seed?, reach_r32 .. champion` probabilities -- see the mbb core for the full contract.

No returns table is published for this function: no capture: it needs a bracket-ordered field whose size is a power of two, and no package function returns one.

**Example**

```python
from sportsdataverse.wbb import wbb_bracket_sim
odds = wbb_bracket_sim(field_64, ratings, n_sims=20000, seed=42)
```

### wbb_in_game_win_prob {#wbb_in_game_win_prob}

`wbb_in_game_win_prob(pbp: 'pl.DataFrame', pregame_home_prob: 'float', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Women's per-play in-game win probability (bundled `wbb_in_game_wp.ubj`).

Delegates to `sportsdataverse.mbb.mbb_game_predict.mbb_in_game_win_prob` with `league="womens"`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | One game's plays in the `load_wbb_pbp` schema. |
| `pregame_home_prob` | `float` |  | Pregame home win probability. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per play: the five feature columns plus `home_win_prob` -- see the mbb core for the full contract.

| col_name | type | description |
|---|---|---|
| `score_diff` | Float64 | Home score minus away score at the play, in points; positive when the home team leads. |
| `sec_left` | Float64 | Seconds of regulation game time remaining at the start of the play, clipped at 0, so overtime plays count as 0 seconds left. |
| `sqrt_sec_left` | Float64 | Square root of `sec_left`, the regulation seconds remaining at the start of the play, so overtime plays are 0. |
| `pregame_logit` | Float64 | Logit of the pregame home win probability passed in, clipped to [1e-6, 1 - 1e-6], repeated as a constant on every row of the game. |
| `home_has_ball` | Int64 | Int8 flag that is 1 when the play's event team is the home team and 0 otherwise, including dead-ball or unknown-team plays; the college model reads home_possession instead. |
| `margin_per_sqrt_sec` | Float64 | Score margin over the time left, score_diff / sqrt(sec_left + 1): a fixed lead grows as the clock runs down. The basketball in-game boosters read the final minute only through this column. |
| `sqrt_sec_left_60` | Float64 | Square root of the seconds left, floored at one minute (sqrt(max(sec_left, 60))): the clock the basketball in-game boosters read outside the final minute. |
| `home_possession` | Int8 | Who has the ball after the play: 1 home, -1 away, 0 unknown. A rebound or steal gives the ball to the play's team, a made field goal or turnover to the other team, and a free throw to the other team only when it ends the trip (after a same-team free throw or made field goal; otherwise the shooter keeps it); a missed field goal, jump ball, dead-ball rebound, period end or game end makes it unknown, and other plays keep it. A play with no team (null or 0) sets no side. College only: the college in-game boosters read it in place of home_has_ball. 0 on every row without type_text, scoring_play and shooting_play. |
| `home_win_prob` | Float64 | Raw model probability, from 0 to 1, that the home team wins as of this play, scored from the bundled women's in-game model; the actual game result is never applied, so a finished game's last play is not forced to 0 or 1. |

**Example**

```python
from sportsdataverse.wbb import wbb_in_game_win_prob
wp = wbb_in_game_win_prob(pbp, 0.62)
```

### wbb_predict_games {#wbb_predict_games}

`wbb_predict_games(games: 'pl.DataFrame', ratings: 'pl.DataFrame', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Women's vectorized pregame predictions over a schedule.

Delegates to `sportsdataverse.mbb.mbb_game_predict.mbb_predict_games` with `league="womens"`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `games` | `DataFrame` |  | One row per game (`game_id, home_team_id, away_team_id` and optionally `neutral_site`). |
| `ratings` | `DataFrame` |  | One row per team (the `wbb_team_ratings` output). |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per input game: `game_id, home_team_id, away_team_id, exp_margin, home_win_prob, exp_total` -- see the mbb core for the full contract.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | Unique game identifier. |
| `home_team_id` | String | Unique identifier for the home team. |
| `away_team_id` | String | Unique identifier for the away team. |
| `exp_margin` | Float64 | Predicted home margin in points: the home-minus-away adj_em gap times the league's fitted scale, plus the home edge unless the game is at a neutral site. |
| `home_win_prob` | Float64 | Predicted chance the home team wins: the normal CDF of exp_margin over the league's margin standard deviation. |
| `exp_total` | Float64 | Predicted combined points: each side's adj_o averaged with the opponent's defense, times the expected possessions (adj_tempo of the two teams multiplied, over the season's average as of the ratings, times the average game length). |

**Example**

```python
from sportsdataverse.wbb import wbb_predict_games, wbb_team_ratings
preds = wbb_predict_games(games, wbb_team_ratings(2024))
```

### wbb_preseason_outlook {#wbb_preseason_outlook}

`wbb_preseason_outlook(season: 'int', *, n_sims: 'int' = 10000, seed: 'int' = 0, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Every women's Division I team before its season: rating, projected wins, and an 80% range for both.

Delegates to `sportsdataverse.mbb.mbb_preseason.mbb_preseason_outlook` with `league="womens"`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int` |  | Season to look ahead to, named by the year it ends (e.g. `2027`). |
| `n_sims` | `int` | `10000` | Simulated seasons. |
| `seed` | `int` | `0` | RNG seed (deterministic output). |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per Division I team, best rating first -- see the mbb core for the full contract.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends. |
| `team_id` | String | ESPN team id (Utf8). |
| `team` | String | ESPN's name for the school, without the nickname, e.g. Duke. |
| `conference_id` | String | ESPN conference id, read off the schedule (Utf8). |
| `conference` | String | Conference short name; null for independents. |
| `opening_date` | Date | Date of the season's first game. No result from it on is used. |
| `rating` | Float64 | Preseason rating: the final AdjEM (points per 100 possessions against an average team) that last season's results point to. It does not know the roster. |
| `rating_lo` | Float64 | Low end of the 80% range for the final rating. |
| `rating_hi` | Float64 | High end of the 80% range for the final rating. |
| `rating_rank` | Float64 | Rank of rating within Division I, 1 is best. |
| `rating_pct` | Float64 | Percentile of rating within Division I. |
| `games` | Int64 | Regular-season games on the schedule, conference tournaments left out; a game called off is not one. |
| `proj_wins` | Float64 | Projected regular-season wins: the mean over the simulated seasons. |
| `proj_losses` | Float64 | Projected regular-season losses: games - proj_wins. |
| `wins_lo` | Int64 | Low end of the 80% range for regular-season wins. |
| `wins_hi` | Int64 | High end of the 80% range for regular-season wins. |
| `conf_games` | Int64 | Regular-season conference games on the schedule. |
| `proj_conf_wins` | Float64 | Projected regular-season conference wins: the mean over the simulated seasons. |
| `proj_conf_losses` | Float64 | Projected regular-season conference losses. |

**Example**

```python
from sportsdataverse.wbb import wbb_preseason_outlook
wbb_preseason_outlook(2027).head(25)
```

### wbb_season_projections {#wbb_season_projections}

`wbb_season_projections(season: 'int', *, as_of_date: 'datetime.date | None' = None, n_sims: 'int' = 10000, seed: 'int' = 0, ineligible: 'Iterable[str] | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Women's daily `season_sim` table: projected W-L, conference standings, title and bid odds.

Delegates to `sportsdataverse.mbb.mbb_season_sim.mbb_season_projections` with `league="womens"` (WBB loaders, women's constants and quad ranges).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int` |  | Season to project (e.g. `2024`). |
| `as_of_date` | `date \| None` | `None` | Only use games strictly before this date; `None` uses every completed game. |
| `n_sims` | `int` | `10000` | Simulated seasons. |
| `seed` | `int` | `0` | RNG seed (deterministic output). |
| `ineligible` | `Iterable[str] \| None` | `None` | Team ids barred from the NCAA tournament; `None` (default) reads the bundled list. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per Division I team -- see the mbb core for the full contract.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by its end year (2024 is 2023-24). |
| `as_of_date` | Date | The as-of date: only games strictly before it count as played. Null when every completed game is used. |
| `team_id` | String | ESPN team id (Utf8). |
| `team` | String | Team (ESPN location name). |
| `conference_id` | String | ESPN conference id, read off the schedule (Utf8). |
| `conference` | String | Conference short name. Null for independents, which get no auto-bid. |
| `wins` | Int64 | Wins as of the date (every opponent). |
| `losses` | Int64 | Losses as of the date. |
| `conf_wins` | Int64 | Regular-season conference wins as of the date. |
| `conf_losses` | Int64 | Regular-season conference losses as of the date. |
| `proj_wins` | Float64 | Projected wins: played wins plus the mean simulated wins in the remaining regular-season games (conference tournaments not counted). |
| `proj_losses` | Float64 | Projected losses, on the same games. |
| `proj_conf_wins` | Float64 | Projected regular-season conference wins. |
| `proj_conf_losses` | Float64 | Projected regular-season conference losses. |
| `proj_conf_win_pct` | Float64 | proj_conf_wins / (proj_conf_wins + proj_conf_losses). |
| `proj_conf_win_pct_rank` | Float64 | Projected conference standing: rank of proj_conf_win_pct within the conference, 1 is best, average ties. Null for independents. |
| `proj_conf_win_pct_pct` | Float64 | Percentile of proj_conf_win_pct within the conference. |
| `reg_season_title_prob` | Float64 | Share of sims with the conference's best regular-season conference winning percentage; co-champions all count, so a conference can sum past 1. |
| `conf_tourney_title_prob` | Float64 | Share of sims winning the conference tournament (a played final is certain). Ineligible teams play it too, so this can differ from auto_bid_prob. |
| `auto_bid_prob` | Float64 | Share of sims holding the conference's auto-bid: the tournament champion, or the runner-up when the champion is ineligible. |
| `at_large_prob` | Float64 | Share of sims with an at-large bid. |
| `bid_prob` | Float64 | Share of sims in the field, 68 teams or 76 from 2027 (auto_bid_prob + at_large_prob). |
| `seed_mean` | Float64 | Mean seed line over the sims with a bid; null when never in the field. |
| `seed_1_prob` | Float64 | Share of all sims with a 1 seed (unconditional; the 16 lines sum to bid_prob). |
| `seed_2_prob` | Float64 | Share of all sims with a 2 seed (unconditional; the 16 lines sum to bid_prob). |
| `seed_3_prob` | Float64 | Share of all sims with a 3 seed (unconditional; the 16 lines sum to bid_prob). |
| `seed_4_prob` | Float64 | Share of all sims with a 4 seed (unconditional; the 16 lines sum to bid_prob). |
| `seed_5_prob` | Float64 | Share of all sims with a 5 seed (unconditional; the 16 lines sum to bid_prob). |
| `seed_6_prob` | Float64 | Share of all sims with a 6 seed (unconditional; the 16 lines sum to bid_prob). |
| `seed_7_prob` | Float64 | Share of all sims with a 7 seed (unconditional; the 16 lines sum to bid_prob). |
| `seed_8_prob` | Float64 | Share of all sims with a 8 seed (unconditional; the 16 lines sum to bid_prob). |
| `seed_9_prob` | Float64 | Share of all sims with a 9 seed (unconditional; the 16 lines sum to bid_prob). |
| `seed_10_prob` | Float64 | Share of all sims with a 10 seed (unconditional; the 16 lines sum to bid_prob). |
| `seed_11_prob` | Float64 | Share of all sims with a 11 seed (unconditional; the 16 lines sum to bid_prob). |
| `seed_12_prob` | Float64 | Share of all sims with a 12 seed (unconditional; the 16 lines sum to bid_prob). |
| `seed_13_prob` | Float64 | Share of all sims with a 13 seed (unconditional; the 16 lines sum to bid_prob). |
| `seed_14_prob` | Float64 | Share of all sims with a 14 seed (unconditional; the 16 lines sum to bid_prob). |
| `seed_15_prob` | Float64 | Share of all sims with a 15 seed (unconditional; the 16 lines sum to bid_prob). |
| `seed_16_prob` | Float64 | Share of all sims with a 16 seed (unconditional; the 16 lines sum to bid_prob). |
| `reach_s16_prob` | Float64 | Share of all sims in which the team reaches the Sweet 16 (unconditional: a sim without a bid counts as not reaching it). Null once an NCAA tournament game has been played. |
| `reach_e8_prob` | Float64 | Share of all sims in which the team reaches the Elite Eight (unconditional, as reach_s16_prob). Null once an NCAA tournament game has been played. |
| `reach_f4_prob` | Float64 | Share of all sims in which the team reaches the Final Four (unconditional, as reach_s16_prob). Null once an NCAA tournament game has been played. |
| `reach_final_prob` | Float64 | Share of all sims in which the team reaches the national final (unconditional, as reach_s16_prob). Null once an NCAA tournament game has been played. |
| `champion_prob` | Float64 | Share of all sims in which the team wins the NCAA tournament: the opening games, then the 64-team bracket, the seed lines snaked across the regions (S-curve, no conference or geography rules), every game neutral-site at the sim's ratings. Null once an NCAA tournament game has been played. The real first and second rounds are at the top-16 seeds' home courts, so the top seeds' odds run a little low. |
| `n_sims` | Int64 | Simulated seasons. |

**Example**

```python
from sportsdataverse.wbb import wbb_season_projections
odds = wbb_season_projections(2024, n_sims=2000)
```

### wbb_season_sim {#wbb_season_sim}

`wbb_season_sim(ratings: 'pl.DataFrame', remaining_schedule: 'pl.DataFrame', *, n_sims: 'int' = 10000, seed: 'int' = 0, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Women's remaining-schedule Monte Carlo.

Delegates to `sportsdataverse.mbb.mbb_season_sim.mbb_season_sim` with `league="womens"`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `ratings` | `DataFrame` |  | One row per team (`season, team_id, adj_em` + optional `conference` / `current_wins`). |
| `remaining_schedule` | `DataFrame` |  | Games to simulate. |
| `n_sims` | `int` | `10000` | Number of simulated seasons. |
| `seed` | `int` | `0` | RNG seed (deterministic output). |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per team: `season, team_id, exp_wins, playoff_prob, conf_title_prob` -- see the mbb core for the full contract.

No returns table is published for this function: no capture: it needs a remaining schedule whose every team has a ratings row, and the package schedule also carries non-Division I opponents the ratings do not rate (KeyError naming them); filter the schedule to rated teams first.

**Example**

```python
from sportsdataverse.wbb import wbb_season_sim
odds = wbb_season_sim(ratings, remaining, n_sims=5000, seed=42)
```

### wbb_team_ratings {#wbb_team_ratings}

`wbb_team_ratings(seasons: 'int | list[int]', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Women's opponent-adjusted team ratings (AdjO/AdjD/AdjEM/AdjTempo).

Delegates to `sportsdataverse.mbb.mbb_team_ratings.mbb_team_ratings`
with `league="womens"` (WBB loaders + women's fitted constants).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | A season (e.g. `2024`) or list of seasons. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per (season, team_id) -- see the mbb core for the schema.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (2026 is 2025-26). |
| `team_id` | String | Unique team identifier. |
| `adj_o` | Float64 | Adj o. |
| `adj_d` | Float64 | Adj d. |
| `adj_em` | Float64 | Adj em. |
| `adj_tempo` | Float64 | Opponent-adjusted tempo (AdjTempo) for the team-season, in estimated possessions per 40 minutes (overtime scaled out) and adjusted for the pace of its opponents. |
| `raw_o` | Float64 | Raw o. |
| `raw_d` | Float64 | Raw d. |
| `games` | Int64 | Games played. |
| `rank` | Int64 | Rank. |
| `adj_em_z` | Float64 | Z-score of adj_em within the season: the team's adjusted efficiency margin minus the season mean, divided by the season's standard deviation of adj_em. |
| `adj_o_blend` | Float64 | Adjusted offensive efficiency with the season sim's preseason prior blended in: the same fixed point as adj_o, each Division I team shrunk toward last season's regressed rating as if it had played prior_games extra games at it. |
| `adj_d_blend` | Float64 | Adjusted defensive efficiency with the preseason prior blended in, on the same basis as adj_o_blend (lower is better). |
| `adj_em_blend` | Float64 | adj_o_blend - adj_d_blend: the adjusted efficiency margin with the preseason prior, the rating the pregame projection uses. A team with g games is rated about g / (g + prior_games) on this season. |
| `rank_blend` | Int64 | Dense rank of adj_em_blend within the season (1 = best). |
| `prior_games` | Float64 | The preseason prior's weight in games (4 men, 3 women, fit by tools/fit_preseason_prior.py); 0 when the previous season is not released, and the blend then equals the raw rating. The five blend columns are in season assets built after 2026-11-13 (#1193); an asset published before then lacks them until the producer rebuilds it. |

**Example**

```python
from sportsdataverse.wbb import wbb_team_ratings
wbb_team_ratings(2024).sort("rank").head()
```

### win_prob_from_margin {#win_prob_from_margin}

`win_prob_from_margin(exp_margin: 'float') -> 'float'`

Women's home win probability from an expected margin.

Delegates to `sportsdataverse.mbb.mbb_game_predict.win_prob_from_margin` with `league="womens"`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `exp_margin` | `float` |  | Expected home-minus-away margin in points. |

**Returns**

Probability the home team wins, in `(0, 1)`.

**Example**

```python
from sportsdataverse.wbb.wbb_game_predict import win_prob_from_margin
win_prob_from_margin(5.0)
```
