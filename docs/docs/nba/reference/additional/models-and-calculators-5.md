---
title: "NBA — additional Python functions — Models and calculators: nba_player–player_stat"
sidebar_label: "Models and calculators: nba_player–player_stat"
sidebar_position: 19
description: "NBA — additional Python functions — Models and calculators: nba_player–player_stat — function reference in sdv-py, the SportsDataverse Python package."
---
# NBA — additional Python functions — Models and calculators: nba_player–player_stat

### nba_player_stats_advanced_context {#nba_player_stats_advanced_context}

`nba_player_stats_advanced_context(adv: 'pl.DataFrame', *, league_id: 'str' = '00', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Replace `player_stats_advanced`'s API ranks of the rated measures with gated producer ranks.

For each measure of `ADVANCED_RANKED`, `<m>_rank` becomes the rank among the players of
its `(season, season_type, per_mode)` whose `poss` reaches `advanced_min_poss`, and
`<m>_pct` is appended (module docstring). A row's rank and percentile are null when it is
under the gate, when its value is null or non-finite, when a group key is null, when fewer than
`~sportsdataverse._common.league_context.MIN_COHORT_PLAYERS` players qualify or every
qualifying value is equal. Nothing is dropped, and running it on its own output gives the same
frame.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `adv` | `DataFrame` |  | A `player_stats_advanced` table (`load_nba_stats_leaguedash("player_stats_advanced")` / `load_wnba_stats_leaguedash`): `season`, `season_type`, `per_mode`, `poss` and the measures of `ADVANCED_RANKED`. |
| `league_id` | `str` | `'00'` | `"00"` NBA or `"10"` WNBA, which picks the gate. |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of polars. |

**Returns**

`adv` with each ranked measure's `<m>_rank` replaced in place (Float64; ties share the average rank) and its `<m>_pct` (Float64) appended, in `ADVANCED_RANKED` order.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `player_name` | String | Player name. |
| `nickname` | String | Team or athlete nickname. |
| `team_id` | Int64 | Unique team identifier. |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `age` | Float64 | Player age (in years). |
| `gp` | Int64 | Games played. |
| `w` | Int64 | Wins. |
| `l` | Int64 | Losses. |
| `w_pct` | Float64 | Wins percentage (0-1 decimal). |
| `min` | Float64 | Minutes played. |
| `e_off_rating` | Float64 | Estimated offensive rating: points produced per 100 possessions on the stats API's estimated-possession formula. |
| `off_rating` | Float64 | Offensive rating: points scored per 100 possessions while the player is on the floor. |
| `sp_work_off_rating` | Float64 | The stats API's SP_WORK copy of off_rating (the same measure under its alternate column set). |
| `e_def_rating` | Float64 | Estimated defensive rating: points allowed per 100 possessions on the estimated-possession formula. |
| `def_rating` | Float64 | Defensive rating: points allowed per 100 possessions while the player is on the floor. |
| `sp_work_def_rating` | Float64 | The stats API's SP_WORK copy of def_rating (the same measure under its alternate column set). |
| `e_net_rating` | Float64 | Estimated net rating: e_off_rating minus e_def_rating. |
| `net_rating` | Float64 | Net rating (off rating - def rating). |
| `sp_work_net_rating` | Float64 | The stats API's SP_WORK copy of net_rating (the same measure under its alternate column set). |
| `ast_pct` | Float64 | Assist percentage. |
| `ast_to` | Float64 | Assist-to-turnover ratio: assists divided by turnovers. |
| `ast_ratio` | Float64 | Assist ratio: assists per 100 possessions the player used, on the per-100 scale. |
| `oreb_pct` | Float64 | Offensive rebound percentage: share of available offensive rebounds the player grabbed while on the floor, as a decimal. |
| `dreb_pct` | Float64 | Defensive rebound percentage: share of available defensive rebounds the player grabbed while on the floor, as a decimal. |
| `reb_pct` | Float64 | Rebound percentage: share of all available rebounds the player grabbed while on the floor, as a decimal. |
| `tm_tov_pct` | Float64 | Turnover percentage: turnovers per 100 possessions the player used, on the per-100 scale (9.7 means 9.7 per 100, not 0.097). |
| `e_tov_pct` | Float64 | Estimated turnover percentage on the stats API's estimated-possession formula, on the per-100 scale like tm_tov_pct. |
| `efg_pct` | Float64 | Effective field-goal percentage, (fgm + 0.5 * fg3m) / fga, as a decimal. |
| `ts_pct` | Float64 | True shooting percentage (0-1). |
| `usg_pct` | Float64 | Usage percentage: share of the team's possessions the player used while on the floor, as a decimal (0.169 is 16.9%). |
| `e_usg_pct` | Float64 | Estimated usage percentage on the stats API's estimated-possession formula, as a decimal like usg_pct. |
| `e_pace` | Float64 | Estimated pace: possessions per regulation game on the estimated-possession formula. |
| `pace` | Float64 | Possessions per 48 minutes. |
| `pace_per40` | Float64 | Pace per40. |
| `sp_work_pace` | Float64 | The stats API's SP_WORK copy of pace (the same measure under its alternate column set). |
| `pie` | Float64 | Player Impact Estimate (0-1). |
| `poss` | Int64 | Poss. |
| `fgm` | Int64 | Field goals made. |
| `fga` | Int64 | Field goal attempts. |
| `fgm_pg` | Float64 | Field goals made per game. |
| `fga_pg` | Float64 | Field goals attempted per game. |
| `fg_pct` | Float64 | Field goal percentage (0-1). |
| `gp_rank` | Int64 | The stats API's own rank of gp in the original stats API response (1 is the leader), kept as delivered: the function neither reranks it against the frame it is given nor gates it, unlike the producer ranks of the rated measures. |
| `w_rank` | Int64 | The stats API's own rank of w in the original stats API response (1 is the leader), kept as delivered: the function neither reranks it against the frame it is given nor gates it, unlike the producer ranks of the rated measures. |
| `l_rank` | Int64 | The stats API's own rank of l in the original stats API response (1 is the leader), kept as delivered: the function neither reranks it against the frame it is given nor gates it, unlike the producer ranks of the rated measures. |
| `w_pct_rank` | Int64 | The stats API's own rank of w_pct in the original stats API response (1 is the leader), kept as delivered: the function neither reranks it against the frame it is given nor gates it, unlike the producer ranks of the rated measures. |
| `min_rank` | Int64 | The stats API's own rank of min in the original stats API response (1 is the leader), kept as delivered: the function neither reranks it against the frame it is given nor gates it, unlike the producer ranks of the rated measures. |
| `e_off_rating_rank` | Int64 | The stats API's own rank of e_off_rating in the original stats API response (1 is the leader), kept as delivered: the function neither reranks it against the frame it is given nor gates it, unlike the producer ranks of the rated measures. |
| `off_rating_rank` | Float64 | Producer rank of off_rating (highest first) within season, season_type and per_mode, among players with poss of at least 1,550 (WNBA 800); null under the gate. Replaces the API's rank, which ranked every player. |
| `sp_work_off_rating_rank` | Int64 | The stats API's own rank of sp_work_off_rating in the original stats API response (1 is the leader), kept as delivered: the function neither reranks it against the frame it is given nor gates it, unlike the producer ranks of the rated measures. |
| `e_def_rating_rank` | Int64 | The stats API's own rank of e_def_rating in the original stats API response (1 is the leader), kept as delivered: the function neither reranks it against the frame it is given nor gates it, unlike the producer ranks of the rated measures. |
| `def_rating_rank` | Float64 | Producer rank of def_rating (lowest first) within season, season_type and per_mode, among players with poss of at least 1,550 (WNBA 800); null under the gate. Replaces the API's rank, which ranked every player. |
| `sp_work_def_rating_rank` | Int64 | The stats API's own rank of sp_work_def_rating in the original stats API response (1 is the leader), kept as delivered: the function neither reranks it against the frame it is given nor gates it, unlike the producer ranks of the rated measures. |
| `e_net_rating_rank` | Int64 | The stats API's own rank of e_net_rating in the original stats API response (1 is the leader), kept as delivered: the function neither reranks it against the frame it is given nor gates it, unlike the producer ranks of the rated measures. |
| `net_rating_rank` | Float64 | Producer rank of net_rating (highest first) within season, season_type and per_mode, among players with poss of at least 1,550 (WNBA 800); null under the gate. Replaces the API's rank, which ranked every player. |
| `sp_work_net_rating_rank` | Int64 | The stats API's own rank of sp_work_net_rating in the original stats API response (1 is the leader), kept as delivered: the function neither reranks it against the frame it is given nor gates it, unlike the producer ranks of the rated measures. |
| `ast_pct_rank` | Float64 | Producer rank of ast_pct (highest first) within season, season_type and per_mode, among players with poss of at least 1,550 (WNBA 800); null under the gate. Replaces the API's rank, which ranked every player. |
| `ast_to_rank` | Float64 | Producer rank of ast_to (highest first) within season, season_type and per_mode, among players with poss of at least 1,550 (WNBA 800); null under the gate. Replaces the API's rank, which ranked every player. |
| `ast_ratio_rank` | Int64 | The stats API's own rank of ast_ratio in the original stats API response (1 is the leader), kept as delivered: the function neither reranks it against the frame it is given nor gates it, unlike the producer ranks of the rated measures. |
| `oreb_pct_rank` | Float64 | Producer rank of oreb_pct (highest first) within season, season_type and per_mode, among players with poss of at least 1,550 (WNBA 800); null under the gate. Replaces the API's rank, which ranked every player. |
| `dreb_pct_rank` | Float64 | Producer rank of dreb_pct (highest first) within season, season_type and per_mode, among players with poss of at least 1,550 (WNBA 800); null under the gate. Replaces the API's rank, which ranked every player. |
| `reb_pct_rank` | Float64 | Producer rank of reb_pct (highest first) within season, season_type and per_mode, among players with poss of at least 1,550 (WNBA 800); null under the gate. Replaces the API's rank, which ranked every player. |
| `tm_tov_pct_rank` | Float64 | Producer rank of tm_tov_pct (lowest first) within season, season_type and per_mode, among players with poss of at least 1,550 (WNBA 800); null under the gate. Replaces the API's rank, which ranked every player. |
| `e_tov_pct_rank` | Int64 | The stats API's own rank of e_tov_pct in the original stats API response (1 is the leader), kept as delivered: the function neither reranks it against the frame it is given nor gates it, unlike the producer ranks of the rated measures. |
| `efg_pct_rank` | Float64 | Producer rank of efg_pct (highest first) within season, season_type and per_mode, among players with poss of at least 1,550 (WNBA 800); null under the gate. Replaces the API's rank, which ranked every player. |
| `ts_pct_rank` | Float64 | Producer rank of ts_pct (highest first) within season, season_type and per_mode, among players with poss of at least 1,550 (WNBA 800); null under the gate. Replaces the API's rank, which ranked every player. |
| `usg_pct_rank` | Float64 | Producer rank of usg_pct (heaviest usage first) within season, season_type and per_mode, among players with poss of at least 1,550 (WNBA 800); null under the gate. Replaces the API's rank, which ranked every player. |
| `e_usg_pct_rank` | Int64 | The stats API's own rank of e_usg_pct in the original stats API response (1 is the leader), kept as delivered: the function neither reranks it against the frame it is given nor gates it, unlike the producer ranks of the rated measures. |
| `e_pace_rank` | Int64 | The stats API's own rank of e_pace in the original stats API response (1 is the leader), kept as delivered: the function neither reranks it against the frame it is given nor gates it, unlike the producer ranks of the rated measures. |
| `pace_rank` | Int64 | The stats API's own rank of pace in the original stats API response (1 is the leader), kept as delivered: the function neither reranks it against the frame it is given nor gates it, unlike the producer ranks of the rated measures. |
| `sp_work_pace_rank` | Int64 | The stats API's own rank of sp_work_pace in the original stats API response (1 is the leader), kept as delivered: the function neither reranks it against the frame it is given nor gates it, unlike the producer ranks of the rated measures. |
| `pie_rank` | Float64 | Producer rank of pie (highest first) within season, season_type and per_mode, among players with poss of at least 1,550 (WNBA 800); null under the gate. Replaces the API's rank, which ranked every player. |
| `fgm_rank` | Int64 | The stats API's own rank of fgm in the original stats API response (1 is the leader), kept as delivered: the function neither reranks it against the frame it is given nor gates it, unlike the producer ranks of the rated measures. |
| `fga_rank` | Int64 | The stats API's own rank of fga in the original stats API response (1 is the leader), kept as delivered: the function neither reranks it against the frame it is given nor gates it, unlike the producer ranks of the rated measures. |
| `fgm_pg_rank` | Int64 | The stats API's own rank of fgm_pg in the original stats API response (1 is the leader), kept as delivered: the function neither reranks it against the frame it is given nor gates it, unlike the producer ranks of the rated measures. |
| `fga_pg_rank` | Int64 | The stats API's own rank of fga_pg in the original stats API response (1 is the leader), kept as delivered: the function neither reranks it against the frame it is given nor gates it, unlike the producer ranks of the rated measures. |
| `fg_pct_rank` | Int64 | The stats API's own rank of fg_pct in the original stats API response (1 is the leader), kept as delivered: the function neither reranks it against the frame it is given nor gates it, unlike the producer ranks of the rated measures. |
| `team_count` | Int64 | Number of teams the player's row covers (the stats API's TEAM_COUNT; more than 1 after a trade). |
| `season` | Int64 | Season year. |
| `league_id` | String | League identifier ('10' = WNBA). |
| `season_type` | String | Season type (1=pre-season, 2=regular season, 3=postseason, 4=off-season for ESPN; or string label for WNBA Stats). |
| `per_mode` | String | The stats API PerMode the row was requested with; the producer ranks are computed within each mode. |
| `off_rating_pct` | Float64 | Percentile of off_rating among the same ranked players: 100 * (n + 1 - rank) / (n + 1); null where the rank is. |
| `def_rating_pct` | Float64 | Percentile of def_rating among the same ranked players: 100 * (n + 1 - rank) / (n + 1); null where the rank is. |
| `net_rating_pct` | Float64 | Percentile of net_rating among the same ranked players: 100 * (n + 1 - rank) / (n + 1); null where the rank is. |
| `ast_pct_pct` | Float64 | Percentile of ast_pct among the same ranked players: 100 * (n + 1 - rank) / (n + 1); null where the rank is. |
| `ast_to_pct` | Float64 | Percentile of ast_to among the same ranked players: 100 * (n + 1 - rank) / (n + 1); null where the rank is. |
| `oreb_pct_pct` | Float64 | Percentile of oreb_pct among the same ranked players: 100 * (n + 1 - rank) / (n + 1); null where the rank is. |
| `dreb_pct_pct` | Float64 | Percentile of dreb_pct among the same ranked players: 100 * (n + 1 - rank) / (n + 1); null where the rank is. |
| `reb_pct_pct` | Float64 | Percentile of reb_pct among the same ranked players: 100 * (n + 1 - rank) / (n + 1); null where the rank is. |
| `tm_tov_pct_pct` | Float64 | Percentile of tm_tov_pct among the same ranked players: 100 * (n + 1 - rank) / (n + 1); null where the rank is. |
| `efg_pct_pct` | Float64 | Percentile of efg_pct among the same ranked players: 100 * (n + 1 - rank) / (n + 1); null where the rank is. |
| `ts_pct_pct` | Float64 | Percentile of ts_pct among the same ranked players: 100 * (n + 1 - rank) / (n + 1); null where the rank is. |
| `usg_pct_pct` | Float64 | Percentile of usg_pct among the same ranked players: 100 * (n + 1 - rank) / (n + 1); null where the rank is. |
| `pie_pct` | Float64 | Percentile of pie among the same ranked players: 100 * (n + 1 - rank) / (n + 1); null where the rank is. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league_id` is not `"00"` or `"10"`. |
| `KeyError` | If a measure, `season`, `season_type`, `per_mode` or `poss` is missing. |

**Example**

```python
import polars as pl
from sportsdataverse.nba import load_nba_stats_leaguedash, nba_player_stats_advanced_context
adv = nba_player_stats_advanced_context(load_nba_stats_leaguedash("player_stats_advanced", seasons=2026))
adv.filter(pl.col("season_type") == "Regular Season").sort("ts_pct_rank").select(
    "player_name", "poss", "ts_pct", "ts_pct_rank", "ts_pct_pct"
).head()
```

### nba_predict_games {#nba_predict_games}

`nba_predict_games(games: 'pl.DataFrame', ratings: 'pl.DataFrame', *, league_id: 'str' = '00', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Vectorized pregame predictions for a schedule of games.

Joins the ratings frame twice (home/away) and applies the closed-form
`predict_margin` / `win_prob_from_margin` / `predict_total`
math column-wise.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `games` | `DataFrame` |  | One row per game with `game_id`, `home_team_id`, `away_team_id` and optionally `neutral_site` (missing column means every game is a true home game). ESPN's `home_id` / `away_id` (what the package schedules ship) are accepted, and the team ids are cast to the dtype of `ratings['team_id']` (an integer id becomes text, never through a float). |
| `ratings` | `DataFrame` |  | One row per team with `team_id, adj_off_rtg, adj_def_rtg, adj_net_rtg, adj_pace` (the `~sportsdataverse.nba.nba_team_ratings.nba_team_ratings` output for one season/as-of date). Pass the whole league: the season's average pace in `exp_total` is the mean of these ratings, weighted by `games` (without that column, or with fewer than five teams, the league constant). |
| `league_id` | `str` | `'00'` | `"00"`/`"10"`/`"20"`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per input game (`home_team_id` / `away_team_id` in the ratings' id dtype, also when the input named them `home_id` / `away_id`): `game_id, home_team_id, away_team_id, exp_margin, home_win_prob, exp_total`. Games whose teams are missing from `ratings` carry nulls.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | Unique game identifier. |
| `home_team_id` | String | Unique identifier for the home team. |
| `away_team_id` | String | Unique identifier for the away team. |
| `exp_margin` | Float64 | Predicted home margin in points: the home-minus-away adj_net_rtg gap times the two teams' adj_pace multiplied over a fixed league divisor (99.5 NBA, 95 WNBA; not the average exp_total uses), per 100, plus the home edge unless the game is at a neutral site. |
| `home_win_prob` | Float64 | Predicted chance the home team wins: the normal CDF of exp_margin over the league's margin standard deviation. |
| `exp_total` | Float64 | Predicted combined points: each side's adj_off_rtg averaged with the opponent's defense, times the expected possessions (adj_pace of the two teams multiplied, over the season's average as of the ratings, times the average game length). |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a team id has no safe cast to `ratings['team_id']`'s dtype, or if `ratings` has duplicate `team_id` rows (e.g. multiple seasons passed at once). |

**Example**

```python
from sportsdataverse.nba.nba_game_predict import nba_predict_games
from sportsdataverse.nba.nba_team_ratings import nba_team_ratings
preds = nba_predict_games(games, nba_team_ratings(2024))
```

### nba_reml_rapm {#nba_reml_rapm}

`nba_reml_rapm(possessions: 'pl.DataFrame', prior: 'dict[int, tuple[float, float]]', *, penalty: 'str' = 'fixed', lambdas: 'tuple[float, float] | None' = None, league_id: 'str | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Season impact rating: RAPM shrunk toward a box prior, at a fixed league penalty or one chosen by REML.

The posterior mean of a prior-informed RAPM (the same design and sign convention as
`~sportsdataverse.nba.nba_rapm.nba_rapm` and `~sportsdataverse.nba.nba_adj_rapm.nba_adj_rapm`).
The prior is used as given (no scale multiplier). Two penalty rules:

* `penalty="fixed"` (the default): the league's adjusted-RAPM penalty,
  `~sportsdataverse.nba.nba_adj_rapm.ADJ_RAPM_PENALTY` (NBA 3,728), on offense and defense.
* `penalty="reml"`: one offense and one defense penalty chosen per call by restricted maximum
  likelihood (`fit_reml_prior_ridge`). REML's penalty is the ratio of the per-possession noise to
  how far players sit from their prior; with the v2 box prior it puts 90% of the weight on the prior on
  offense and 81% on defense (possession-weighted), and offense reaches the upper bound in 2018, 2019
  and 2023.

Why fixed is the default: measured by `tools/fit_box_prior_v2.py` on NBA regular seasons 1998-2026
with the v2 box prior, against today's `~sportsdataverse.nba.nba_adj_rapm.nba_adj_rapm` on the
same held-out possessions, the fixed rule lowers the error by 1.64 bp of MSE (SE 0.10, better in all 29
seasons) and by 1.43 bp after a mid-season cut date (2006-2026, SE 0.29, 17 of 21); REML by 0.73
(SE 0.17, 22 of 29) and 1.03 (SE 0.49, 14 of 21). Head to head the fixed rule beats the REML pick by
0.91 bp on held-out games (SE 0.14, 27 of 29 seasons). The 3,728 was cross-validated on these seasons for
the previous-season SPM prior, so refitting it for the v2 prior is open. The cut-date test counts 2006+
only (1998-2005 priors learn from later seasons); height and position come from one later index.

Built for the box prior of `sportsdataverse.nba.nba_box_prior` (`o_prior` / `d_prior` of
`~sportsdataverse.nba.nba_box_prior.apply_box_prior`), but any per-100 `(o, d)` prior works.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `possessions` | `DataFrame` |  | A possession+lineup frame (`points`, `off_player_1..5`, `def_player_1..5`). |
| `prior` | `dict[int, tuple[float, float]]` |  | `{player_id: (o_prior, d_prior)}` per 100 possessions (`d` positive = good defense). A player absent from it gets `(0, 0)`: a league-average prior. |
| `penalty` | `str` | `'fixed'` | `"fixed"` (the league's adjusted-RAPM penalty) or `"reml"` (chosen per call). |
| `lambdas` | `tuple[float, float] \| None` | `None` | `(lambda_o, lambda_d)` to fit at; overrides `penalty`. |
| `league_id` | `str \| None` | `None` | `"00"`, `"10"` or `"20"`: the league whose fixed penalty is used. `None` reads it from the `game_id` prefix (NBA without one). |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of polars. |

**Returns**

One row per player, columns `REML_RAPM_SCHEMA`: `o_reml_rapm` / `d_reml_rapm` / `reml_rapm` (per 100, `d` positive = good defense, `reml_rapm = o + d`), the prior used (`o_box_prior` / `d_box_prior`: whatever `prior` held, the box prior or another), the weight of a player's own prior in his posterior mean (`o_prior_weight` / `d_prior_weight`, 0 to 1; see `RemlFit`), possession counts, and the chosen penalties (`lambda_o` / `lambda_d`, the same on every row). Zero rows with that schema when no possession has a full lineup.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA stats person id. |
| `o_reml_rapm` | Float64 | Offensive season impact per 100: the posterior mean of RAPM shrunk toward the prior at lambda_o (the league fixed penalty by default, REML with penalty="reml", or the lambdas= given). |
| `d_reml_rapm` | Float64 | Defensive season impact per 100 (positive = good defense) at lambda_d (the league fixed penalty by default, REML with penalty="reml", or the lambdas= given). |
| `reml_rapm` | Float64 | o_reml_rapm + d_reml_rapm. |
| `o_box_prior` | Float64 | The offensive prior the rating shrank toward (per 100; the box prior v2 when built by tools/fit_box_prior_v2.py). |
| `d_box_prior` | Float64 | The defensive prior the rating shrank toward (per 100, positive = good defense). |
| `o_prior_weight` | Float64 | Weight of the player's own offensive prior in their posterior mean, 0 to 1 (diagonal of M^-1 diag(lambda)). |
| `d_prior_weight` | Float64 | Weight of the player's own defensive prior in their posterior mean, 0 to 1. |
| `off_poss` | Int64 | Offensive possessions in the fit. |
| `def_poss` | Int64 | Defensive possessions in the fit. |
| `lambda_o` | Float64 | Offense penalty the fit used (points-per-possession scale; ADJ_RAPM_PENALTY by default, REML with penalty="reml", or the lambdas= given; the same on every row). |
| `lambda_d` | Float64 | Defense penalty the fit used (ADJ_RAPM_PENALTY by default, REML with penalty="reml", or the lambdas= given; the same on every row). |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `penalty` is not `"fixed"` or `"reml"`. |

**Example**

```python
from sportsdataverse.nba import nba_reml_rapm
prior = {r["player_id"]: (r["o_prior"], r["d_prior"]) for r in priors.iter_rows(named=True)}
rating = nba_reml_rapm(possessions, prior)  # fixed penalty
by_reml = nba_reml_rapm(possessions, prior, penalty="reml")
print(rating.sort("reml_rapm", descending=True).head())
```

### nba_rookie_projection {#nba_rookie_projection}

`nba_rookie_projection(draft_year: 'int | list[int]', *, league: 'str' = 'nba', pre_draft_features: 'bool' = False, college_prior: 'pl.DataFrame | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Project each pick's rookie and second-season value and rookie minutes from his pick.

The curves fit by `tools/models/nba_draft/fit_pick_curve.py` on
the 2003-2015 classes use only overall pick. Rookie value and minutes
describe the first season played, even after an injury or delayed
debut. Second-season value uses its own curve scaled by 1.0468
(the 2011-2015 classes' mean). The 80% intervals use training
residual quantiles for picks 1-14, 15-30 and 31-60.

**Use the values for ranking.** Every curve preserves pick order.
On the 2016-2019 holdout, rookie value and pick both had Spearman
correlation 0.477. The level gate failed its ±15% requirement.
Rookie value was 35% low (-0.350) and second-season value 27% low
(-0.270, previously -0.303). Both 80% intervals covered 0.800
of observations despite the low centers. Later classes may have
larger bias as box values rise. The four-season draft model was
42% low on 2020-2022. See `tools/models/nba_draft/REGATE_PREREGISTRATION.md`.

`sportsdataverse.nba.nba_availability.nba_availability` reports
availability in the season ending `draft_year + 1` separately
from the scoring curves.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `draft_year` | `int \| list[int]` |  | A draft year or list of years. |
| `league` | `str` | `'nba'` | `"nba"` only; the WNBA has `sportsdataverse.wnba.wnba_rookie_projection.wnba_rookie_projection`. |
| `pre_draft_features` | `bool` | `False` | Include college and EuroLeague features for reference only. |
| `college_prior` | `DataFrame \| None` | `None` | Optional extra columns keyed on `player_id:Utf8`, passed to `~sportsdataverse.nba.nba_draft_model.nba_draft_model`. |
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

`nba_spm(box_features: 'pl.DataFrame', coefficients: 'SpmCoefficients', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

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

`nba_team_ratings(seasons: 'int | list[int]', *, league_id: 'str' = '00', as_of_date: 'dt.date | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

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
| `seasons` | `int \| list[int]` |  | A season (e.g. `2024`) or list of seasons. |
| `league_id` | `str` | `'00'` | `"00"` NBA / `"10"` WNBA / `"20"` G-League. |
| `as_of_date` | `date \| None` | `None` | If given, only games with `date < as_of_date` are used (predictive/backtest usage); `None` computes full-season descriptive ratings. |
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

`nba_war(ratings: 'pl.DataFrame', poss: 'pl.DataFrame', *, replacement_level: 'float', pts_per_win: 'float', rating_col: 'str' = 'rating', poss_col: 'str' = 'poss', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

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

`player_game_rates(player_box: 'pl.DataFrame', team_box: 'pl.DataFrame', *, periods: 'int | None' = None, league_id: 'str | None' = None, league: 'str | None' = None, regulation_periods: 'int | None' = None) -> 'pl.DataFrame'`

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
| `periods` | `int \| None` | `None` | Highest period played (default: the regulation periods). |
| `league_id` | `str \| None` | `None` | Legacy alias: `"00"` NBA / `"10"` WNBA. |
| `league` | `str \| None` | `None` | `"nba"`, `"wnba"`, `"mbb"` or `"wbb"` (default NBA). |
| `regulation_periods` | `int \| None` | `None` | The game's regulation periods (2 or 4); default `game_regulation_periods` for the league and the team box's `season`. |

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

One row per game, player and team (an empty frame with these columns when there is none):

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

One row per `(season, season_type, athlete_id, team_id)` (an empty frame with these columns when there is none):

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
