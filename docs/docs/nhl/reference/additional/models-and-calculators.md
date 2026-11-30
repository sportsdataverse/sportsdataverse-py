---
title: "NHL — additional Python functions — Models and calculators: ImpactConfig–prepare_xg"
sidebar_label: "Models and calculators: ImpactConfig–prepare_xg"
sidebar_position: 7
description: "NHL — additional Python functions — Models and calculators: ImpactConfig–prepare_xg — function reference in sdv-py, the SportsDataverse Python package."
---
# NHL — additional Python functions — Models and calculators: ImpactConfig–prepare_xg

### ImpactConfig {#ImpactConfig}

`ImpactConfig(goals_per_win: 'float', replacement_ev_off: 'float', replacement_ev_def: 'float', league_xg_rate_ev: 'float', league_xg_rate_pp: 'float', league_xg_rate_pk: 'float', rapm_lambda_grid: 'list[float]' = <factory>, penalty_goal_weight: 'float' = 0.18, faceoff_goal_weight: 'float' = 0.02, rink_x_goal_line: 'float' = 89.0, danger_high: 'dict' = <factory>, danger_medium: 'dict' = <factory>, xg_booster_league: 'str' = 'nhl') -> None`

League-specific constants consumed by every player-impact engine function.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `goals_per_win` | `float` |  | goals-per-win denominator for GAR->WAR (a seeded value until it is fitted from NHL team wins vs goal differential). |
| `replacement_ev_off` | `float` |  | EV xGF/60 of a unit of five replacement-level skaters (a TEAM on-ice rate, not a RAPM coefficient; see `replacement_rapm`). |
| `replacement_ev_def` | `float` |  | EV xGA/60 allowed by a unit of five replacement-level skaters. |
| `league_xg_rate_ev` | `float` |  | league-average even-strength xG rate (per 60), the level the two replacement rates are measured against. |
| `league_xg_rate_pp` | `float` |  | league-average power-play xGF rate (per 60). |
| `league_xg_rate_pk` | `float` |  | league-average penalty-kill xGA rate (per 60). |
| `rapm_lambda_grid` | `list[float]` | `<factory>` | candidate ridge penalties for the skater RAPM CV. |
| `penalty_goal_weight` | `float` | `0.18` | goals-per-(penalty drawn - taken) conversion. |
| `faceoff_goal_weight` | `float` | `0.02` | goals-per-(faceoff win - 0.5) conversion. |
| `rink_x_goal_line` | `float` | `89.0` | absolute rink x-coordinate of the goal line (feet), used by the shot-geometry expansion. |
| `danger_high` | `dict` | `<factory>` | `{"max_distance": float, "max_angle": float}` band for "high" danger. |
| `danger_medium` | `dict` | `<factory>` | same shape, wider band for "medium" danger; outside both -> "low". |
| `xg_booster_league` | `str` | `'nhl'` | which league's published boosters back this league's `nhl_xg` scoring (the PWHL borrows the NHL boosters -- a documented approximation). |

**Methods**

#### ImpactConfig.replacement_rapm

`ImpactConfig.replacement_rapm() -> 'tuple[float, float]'`

Replacement level on the skater-RAPM scale: `(offense, defense)` in xG/60.

The 5v5 fit `nhl_skater_war` uses (`nhl_skater_rapm(strength_states=["5v5"])`)
gives each skater a coefficient relative to the design's intercept (about the
league-average rate; home ice is its own column), additive over the five skaters
on ice, with defense signed so that positive means suppression. The replacement
rates are team on-ice levels, so each skater's share of the unit's gap to the
league average is a fifth of it. For the NHL both rates are fitted from the
replacement pool's own RAPM (`tools/fit_nhl_replacement_level.py`), so the pool as
a whole earns zero EV GAR; the PWHL rates are seeds.

**Returns**

`((replacement_ev_off - league_xg_rate_ev) / 5, (league_xg_rate_ev - replacement_ev_def) / 5)`; both negative for a below-average replacement unit.

**Example**

```python
from sportsdataverse.nhl.nhl_player_impact_constants import get_constants
off, dfn = get_constants("nhl").replacement_rapm()  # (-0.058, -0.072)
```

### LeagueConstants {#LeagueConstants}

`LeagueConstants(hfa: 'float', margin_sd: 'float', avg_xgf: 'float', avg_total_goals: 'float', total_scale: 'float', shrink_k: 'float', prop_kappa: 'dict', pos_priors: 'dict', prop_team_volume_slope: 'float', in_game_wp_artifact: 'str', min_season: 'int', reg_draw_inflation: 'float', avg_shots_against: 'float', league_shots_k: 'float', shots_hfa: 'float', starter_shot_share: 'float', save_pct_prior: 'float', save_pct_kappa: 'float', shots_nb_size: 'float') -> None`

Fitted, league-specific constants for the NHL/PWHL prediction spine.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `hfa` | `float` |  | home-ice edge on `exp_margin`'s own (shrunk-rating) scale. NHL: fitted jointly with `margin_sd`, so smaller than the real-goal home edge. PWHL: a seeded placeholder. |
| `margin_sd` | `float` |  | standard deviation of the final goal margin (deliberately WIDE for hockey). |
| `avg_xgf` | `float` |  | league mean even-strength xG-for, per game. |
| `avg_total_goals` | `float` |  | league mean settled total goals per game (a shootout counts one goal), the level of every predicted total. |
| `total_scale` | `float` |  | multiplier converting rating differential to total-goals deviation. |
| `shrink_k` | `float` |  | games-played prior strength for rating shrinkage. |
| `prop_kappa` | `dict` |  | empirical-Bayes shrinkage strength per player-prop stat family. |
| `pos_priors` | `dict` |  | per-position (F/D) per-stat-family prior rates. |
| `prop_team_volume_slope` | `float` |  | game-script tilt on a player-prop projection (favored team -> fewer late shots-for). SEEDED PLACEHOLDER (~0.04), not yet fitted -- a future prop-fit task should estimate it from the realized shots-vs-exp_margin slope, mirroring how fit_props.py fits prop_kappa/pos_priors. |
| `in_game_wp_artifact` | `str` |  | filename of the bundled in-game win-probability model under `sportsdataverse/nhl/models/`. |
| `min_season` | `int` |  | earliest season this league's prediction spine supports. |
| `reg_draw_inflation` | `float` |  | multiplier minus one on every tied cell of the regulation score grid (`~sportsdataverse.nhl.nhl_market.regulation_goal_means`). Independent Poissons under-predict 60-minute ties. |
| `avg_shots_against` | `float` |  | seed for the league's in-season shots-on-goal per team-game, before any game of the season is played (`~sportsdataverse.nhl.nhl_player_props.nhl_goalie_saves`). |
| `league_shots_k` | `float` |  | team-games of weight on `avg_shots_against` in the in-season league mean. SEEDED (two games a team), not fitted. |
| `shots_hfa` | `float` |  | how many more shots on goal the home team takes than the away team. |
| `starter_shot_share` | `float` |  | the starting goalie's share of his team's expected shots against (he is sometimes relieved). |
| `save_pct_prior` | `float` |  | league save percentage a goalie's own record is shrunk toward. |
| `save_pct_kappa` | `float` |  | shots of weight on `save_pct_prior` in a goalie's shrunk save percentage. |
| `shots_nb_size` | `float` |  | negative-binomial size of a starter's shots against; his saves then follow a negative binomial with the same size (binomial thinning). |

### add_shot_geometry {#add_shot_geometry}

`add_shot_geometry(df: 'pl.DataFrame', *, league: 'str' = 'nhl') -> 'pl.DataFrame'`

Attach `distance_to_net` / `shot_angle` / `shot_danger` (descriptive output only).

Distance/angle are computed off `x_fixed`/`y` against the rink goal-line
x-coordinate in `LEAGUE_CONSTANTS[league].rink_x_goal_line`; `shot_danger` buckets
into `high`/`medium`/`low` using the `danger_high`/`danger_medium`
distance+angle bands from the same config. These are output columns only -- never
fed back into the boosters (Decision D2; a new feature would force a retrain).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `df` | `DataFrame` |  | any frame carrying `x_fixed` and `y` columns. |
| `league` | `str` | `'nhl'` | `"nhl"` or `"pwhl"` -- selects the danger-zone bands. |

**Returns**

`df` with `distance_to_net:Float64`, `shot_angle:Float64`, `shot_danger:Utf8` appended.

| col_name | type | description |
|---|---|---|
| `event_type` | String | Standardized event type code. |
| `event` | String | Event description label. |
| `secondary_type` | String | Secondary event type (e.g. shot type). |
| `event_team_abbr` | String | Abbreviation of the team credited with the event. |
| `event_team_type` | String | Whether the event team is home or away. |
| `description` | String | Full text description of the event. |
| `period` | Int64 | Period number. |
| `period_type` | String | Period type (REG/OT/SO). |
| `period_time` | String | Elapsed time in the period (MM:SS). |
| `period_seconds` | Int64 | Elapsed seconds in the period. |
| `period_seconds_remaining` | Int64 | Seconds remaining in the period. |
| `period_time_remaining` | String | Time remaining in the period (MM:SS). |
| `game_seconds` | Int64 | Elapsed seconds in the game. |
| `game_seconds_remaining` | Int64 | Seconds remaining in regulation. |
| `home_score` | Int64 | Home team final score. |
| `away_score` | Int64 | Away team final score. |
| `event_player_1_name` | String | Name of the primary event player. |
| `event_player_1_type` | String | Role of the primary event player. |
| `event_player_1_id` | Int64 | Player id of the primary event player. |
| `event_player_2_name` | String | Name of the secondary event player. |
| `event_player_2_type` | String | Role of the secondary event player. |
| `event_player_2_id` | Int64 | Player id of the secondary event player. |
| `event_player_3_name` | String | Name of the tertiary event player. |
| `event_player_3_type` | String | Role of the tertiary event player. |
| `event_player_3_id` | Int64 | Player ID of the tertiary event player. |
| `event_goalie_name` | String | Name of the goalie on the event. |
| `event_goalie_id` | Int64 | Player id of the goalie on the event. |
| `penalty_severity` | String | Severity of the penalty. |
| `penalty_minutes` | Int64 | Penalty minutes. |
| `strength_state` | String | Strength state (e.g. 5v5, 5v4). |
| `strength_code` | String | Strength state code (e.g., all, even, pp, pk). |
| `strength` | String | Strength label (Even, Power Play, Shorthanded). |
| `empty_net` | Boolean | Whether the net was empty. |
| `extra_attacker` | Boolean | Whether an extra attacker was on the ice. |
| `x` | Int64 | Raw x-coordinate of the event. |
| `y` | Int64 | Raw y-coordinate of the event. |
| `x_fixed` | Int64 | Normalized x coordinate (home shoots right). |
| `y_fixed` | Int64 | Normalized y coordinate (home shoots right). |
| `shot_distance` | Float64 | Distance of the shot from the net. |
| `shot_angle` | Float64 | Angle of the shot relative to the net. |
| `home_skaters` | Int64 | Number of home skaters on the ice. |
| `away_skaters` | Int64 | Number of away skaters on the ice. |
| `home_on_1` | String | Name of home skater 1 on the ice. |
| `home_on_2` | String | Name of home skater 2 on the ice. |
| `home_on_3` | String | Name of home skater 3 on the ice. |
| `home_on_4` | String | Name of home skater 4 on the ice. |
| `home_on_5` | String | Name of home skater 5 on the ice. |
| `home_on_6` | String | Name of home skater 6 on the ice. |
| `home_on_7` | String | Name of home skater 7 on the ice. |
| `away_on_1` | String | Name of away skater 1 on the ice. |
| `away_on_2` | String | Name of away skater 2 on the ice. |
| `away_on_3` | String | Name of away skater 3 on the ice. |
| `away_on_4` | String | Name of away skater 4 on the ice. |
| `away_on_5` | String | Name of away skater 5 on the ice. |
| `away_on_6` | String | Name of away skater 6 on the ice. |
| `away_on_7` | String | Name of away skater 7 on the ice. |
| `home_goalie` | String | Name of the home goalie on the ice. |
| `away_goalie` | String | Name of the away goalie on the ice. |
| `num_on` | Int64 | Number of players coming on (line change). |
| `players_on` | String | Names of players coming on. |
| `num_off` | Int64 | Number of players going off (line change). |
| `players_off` | String | Names of players going off. |
| `game_id` | Int64 | Unique game identifier. |
| `season` | String | Season year (echoed from arg). |
| `season_type` | String | Season type code (echoed from arg). |
| `home_abbr` | String | Home team abbreviation. |
| `away_abbr` | String | Away team abbreviation. |
| `event_idx` | Int64 | Sequential event index within the game. |
| `event_id` | Int64 | ESPN event id (echoed from arg). |
| `pptReplayUrl` | String | URL to the play replay, if available. |
| `away_goalie_in` | Int64 | Whether the away goalie is on the ice (1/0). |
| `home_goalie_in` | Int64 | Whether the home goalie is on the ice (1/0). |
| `reason` | String | Reason for the event (e.g. stoppage reason). |
| `secondaryReason` | String | Secondary reason for a stoppage. |
| `ids_on` | String | Player ids coming on. |
| `ids_off` | String | Player ids going off. |
| `home_on_1_id` | Int64 | Player id of home skater 1 on the ice. |
| `away_on_1_id` | Int64 | Player id of away skater 1 on the ice. |
| `home_on_2_id` | Int64 | Player id of home skater 2 on the ice. |
| `away_on_2_id` | Int64 | Player id of away skater 2 on the ice. |
| `home_on_3_id` | Int64 | Player id of home skater 3 on the ice. |
| `away_on_3_id` | Int64 | Player id of away skater 3 on the ice. |
| `home_on_4_id` | Int64 | Player id of home skater 4 on the ice. |
| `away_on_4_id` | Int64 | Player id of away skater 4 on the ice. |
| `home_on_5_id` | Int64 | Player id of home skater 5 on the ice. |
| `away_on_5_id` | Int64 | Player id of away skater 5 on the ice. |
| `home_on_6_id` | Int64 | Player id of home skater 6 on the ice. |
| `away_on_6_id` | Int64 | Player id of away skater 6 on the ice. |
| `home_on_7_id` | Int64 | Player id of home skater 7 on the ice. |
| `away_on_7_id` | Int64 | Player id of away skater 7 on the ice. |
| `home_goalie_id` | Int64 | Player ID of the home goalie on the ice. |
| `away_goalie_id` | Int64 | Player ID of the away goalie on the ice. |
| `xg` | Float64 | Expected goals value for the shot event. |
| `game_date` | String | Game date. |
| `distance_to_net` | Float64 |  |
| `shot_danger` | String |  |

**Example**

```python
import polars as pl
from sportsdataverse.nhl.nhl_xg import add_shot_geometry
out = add_shot_geometry(pl.DataFrame({"x_fixed": [80], "y": [0]}))
```

### adjust_rate_opponent {#adjust_rate_opponent}

`adjust_rate_opponent(game_rates: 'pl.DataFrame', *, for_col: 'str', against_col: 'str', hfa: 'float', avg: 'float', shrink_k: 'float', max_iter: 'int' = 100, tol: 'float' = 0.0001) -> 'pl.DataFrame'`

Opponent-adjust a per-game for/against rate by iterative fixed-point, then shrink.

League-agnostic: every constant (`hfa`, `avg`, `shrink_k`) is passed
in -- no NHL/PWHL number is hard-coded here. This is the flagged T7.2
"rate-iterative + shrinkage" shared-solver candidate (the hockey
counterpart of the NFL/CFB per-play ridge); `for_col`/`against_col`
are symmetric (offense sees opponent defense).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_rates` | `DataFrame` |  | one row per (team, opponent, game) with columns `season`, `team`, `opp_team`, `is_home`, `neutral_site`, and the two numeric rate columns named by `for_col`/`against_col`. |
| `for_col` | `str` |  | name of the team's own-side rate column (e.g. `"xgf"`). |
| `against_col` | `str` |  | name of the team's against-side rate column (e.g. `"xga"`). |
| `hfa` | `float` |  | home-ice edge added to the home side / subtracted from the away side. |
| `avg` | `float` |  | league mean rate to adjust and shrink toward. |
| `shrink_k` | `float` |  | games-played prior strength for the post-convergence shrink. |
| `max_iter` | `int` | `100` | maximum fixed-point iterations. |
| `tol` | `float` | `0.0001` | convergence tolerance on the max absolute update. |

**Returns**

A polars DataFrame, one row per (season, team). |col_name |type | |:------------|:------| |season |Int64 | |team |String | |adj_for |Float64| |adj_against |Float64| |adj_net |Float64| |raw_for |Float64| |raw_against |Float64| |games |Int64 |

No returns table is published for this function: no capture: it needs a schedule with date / home_abbr / away_abbr / neutral_site, and no loader returns one (load_nhl_schedules carries game_date / home_team_abbr).

**Example**

```python
from sportsdataverse.nhl.nhl_team_ratings import adjust_rate_opponent
adjust_rate_opponent(
    game_rates, for_col="xgf", against_col="xga",
    hfa=0.2, avg=2.55, shrink_k=15.0,
)
```

### as_of_ratings_split {#as_of_ratings_split}

`as_of_ratings_split(df: 'pl.DataFrame', cutoff_date: '_dt.date', *, date_col: 'str' = 'date') -> 'pl.DataFrame'`

Filter a frame to rows strictly before `cutoff_date` (the leakage boundary).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `df` | `DataFrame` |  | a polars DataFrame with a date column. |
| `cutoff_date` | `date` |  | the game date being predicted; only strictly-earlier rows are kept. |
| `date_col` | `str` | `'date'` | name of the date column (default `"date"`). |

**Returns**

The subset of `df` with `df[date_col] < cutoff_date`.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | Unique game identifier. |
| `season_full` | String | Full season label (e.g. 20212022). |
| `game_type` | String | Game type the row belongs to. |
| `game_date` | String | Game date. |
| `game_time` | String | Scheduled start time of the game. |
| `home_team_abbr` | String | Home team abbreviation. |
| `away_team_abbr` | String | Away team abbreviation. |
| `home_team_name` | String | Home team name. |
| `away_team_name` | String | Away team name. |
| `home_score` | Int64 | Home team final score. |
| `away_score` | Int64 | Away team final score. |
| `game_state` | String | Game state (e.g., FINAL, LIVE). |
| `venue` | String | Venue where the game was played. |
| `series_letter` | String |  |
| `playoff_round` | Int64 | Playoff round identifier. |
| `series_game_number` | Int64 |  |
| `season` | Int64 | Season year (echoed from arg). |
| `game_json` | Boolean | Whether processed game JSON is available. |
| `game_json_url` | String | URL to the processed game JSON. |
| `PBP` | Boolean | Whether play-by-play data is available. |
| `team_box` | Boolean | Whether team box score data is available. |
| `player_box` | Boolean | Whether player box score data is available. |
| `skater_box` | Boolean | Whether skater box data is available. |
| `goalie_box` | Boolean | Whether goalie box data is available. |
| `game_info` | Boolean | Whether game info data is available. |
| `game_rosters` | Boolean | Whether game rosters data is available. |
| `scoring` | Boolean |  |
| `penalties` | Boolean | Penalty count. |
| `scratches` | Boolean |  |
| `linescore` | Boolean |  |
| `three_stars` | Boolean | Whether three stars data is available. |
| `shifts` | Boolean | Number of shifts. |
| `officials` | Boolean | Whether officials data is available. |
| `shots_by_period` | Boolean | Whether shots-by-period data is available. |
| `shootout` | Boolean | Whether shootout data is available. |

**Example**

```python
import datetime as dt
import polars as pl
from sportsdataverse.nhl.nhl_prediction_constants import as_of_ratings_split
df = pl.DataFrame({"date": [dt.date(2023, 1, 1), dt.date(2023, 1, 2)]})
as_of_ratings_split(df, dt.date(2023, 1, 2))
```

### booster_cache_dir {#booster_cache_dir}

`booster_cache_dir(override: 'str | Path | None' = None) -> 'Path'`

Resolve the local cache directory for the downloaded `nhl_xg_models` boosters.

Precedence: explicit `override` argument > `NHL_XG_MODEL_DIR` env var >
`~/.cache/nhl_xg_models`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `override` | `str \| Path \| None` | `None` | an explicit directory (e.g. a committed test-fixture dir); wins over the env var when given. |

**Returns**

The resolved `pathlib.Path` (not created here -- `ensure_xg_models` creates it on first download).

**Example**

```python
from sportsdataverse.nhl.nhl_player_impact_constants import booster_cache_dir
d = booster_cache_dir()
```

### brier_score {#brier_score}

`brier_score(y_true: 'np.ndarray', p_pred: 'np.ndarray') -> 'float'`

Mean squared error between predicted probabilities and binary outcomes.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `y_true` | `ndarray` |  | Array of binary outcomes (0/1). |
| `p_pred` | `ndarray` |  | Array of predicted probabilities in [0, 1]. |

**Returns**

The Brier score (0.0 is a perfect forecast).

**Example**

```python
import numpy as np
from sportsdataverse._common.metrics import brier_score
brier_score(np.array([1, 0]), np.array([0.9, 0.1]))
```

### build_design {#build_design}

`build_design(stints: 'pl.DataFrame') -> "tuple['sp.csr_matrix', np.ndarray, np.ndarray, list[int]]"`

Build the sparse RAPM design matrix -- two rows per stint (one per attacking team).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `stints` | `DataFrame` |  | a `build_stints`-shaped frame. |

**Returns**

`(X, y, w, player_index)` where `X` is a `scipy.sparse.csr_matrix` with columns `off_<player>` (all on-ice attackers), `def_<player>` (all on-ice defenders), then a trailing home-ice indicator and intercept column; `y` is the attacking team's xGF per 60; `w` is stint duration (seconds); `player_index` maps each `off_`/`def_` column pair's position to a `player_id` (so column `j` is `off_<player_index[j]>` and column `j + n_players` is `def_<player_index[j]>`).

**Example**

```python
from sportsdataverse.nhl.nhl_rapm import build_design
X, y, w, player_index = build_design(stints)
```

### build_stints {#build_stints}

`build_stints(shifts: 'pl.DataFrame', scored: 'pl.DataFrame', *, as_of: 'int | None' = None) -> 'pl.DataFrame'`

Fold `load_nhl_shifts` CHANGE events into contiguous constant-personnel intervals.

Per game: resolves each shift row's full team name (`event_team`) to home/away via
`team_fullname_to_abbr` + the game's `home_abbr`/`away_abbr` (from `scored`),
then folds `ids_on`/`ids_off` deltas chronologically into a running on-ice set per
side. A new interval begins at every distinct `game_seconds` boundary; the final
interval is closed at the last `scored` event's `game_seconds` + 1 for that game
(there is no explicit "end of game" CHANGE row in the shift-chart feed). A shot or goal
at a change second credits its xG to the interval that ends there (the players on the
ice before the change), following fastRhockey's within-second event order
(`R/nhl_game_feed.R`: shots, goals, stops and penalties before a CHANGE, faceoffs
after). So xG sums over `(start_s, end_s]` while goalie and `strength_state` read
the events in `[start_s, end_s)`, falling back to the xG window when that is empty. An
interval no event falls in (typically a line-change transient) keeps the goalies and
strength of the latest event before it (the game's first event, for an opening one), unless
a goalie the game's events name came on or went off at its start (then both stay null until the
next event), and its strength stays null when its skater counts match neither the label nor the
interval that set it (a penalty that expired with no event).

Shift-chart id lists do not distinguish position: `home_goalie`/`away_goalie` come
from the overlapping `scored` events' `home_goalie_id`/`away_goalie_id` (the modal
value in the interval, or the carried one) and are removed from `home_ids`/`away_ids`.
A null goalie leaves the id list as it is.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `shifts` | `DataFrame` |  | a `load_nhl_shifts`-shaped frame. A `team_abbr` column, when present, names each row's team directly (the PWHL adapter supplies it). |
| `scored` | `DataFrame` |  | an `nhl_xg`-scored frame (for the game's `home_abbr`/`away_abbr` and each interval's on-ice xG-for and goalie). |
| `as_of` | `int \| None` | `None` | an optional per-game `game_seconds` cutoff -- intervals starting at or after `as_of` are dropped and one that straddles it ends at `as_of`. This is the leakage boundary for any forward-looking use: features for a game/date must use only stints strictly before that game's cutoff. |

**Returns**

one row per interval -- `game_id:Int64, period:Int64, start_s:Int64, end_s:Int64, duration:Int64, home_ids:List(Int64), away_ids:List(Int64), home_goalie:Int64, away_goalie:Int64, strength_state:Utf8, xgf_home:Float64, xgf_away:Float64`. Empty/malformed `shifts` returns a zero-row frame with this schema.

No returns table is published for this function: no capture: it runs longer than the capture allows even on 53 games (build_stints makes one eager filter per shift change).

**Example**

```python
import polars as pl
from sportsdataverse.nhl.nhl_xg import nhl_xg
from sportsdataverse.nhl.nhl_rapm import build_stints
pbp = pl.read_parquet("tests/fixtures/nhl_player_impact/pbp_sample.parquet")
shifts = pl.read_parquet("tests/fixtures/nhl_player_impact/shifts_sample.parquet")
scored = nhl_xg(pbp, model_dir="tests/fixtures/nhl_player_impact/xg_models")
stints = build_stints(shifts, scored)
```

### calibration_table {#calibration_table}

`calibration_table(y_true: 'np.ndarray', p_pred: 'np.ndarray', n_bins: 'int' = 10) -> 'pl.DataFrame'`

Bucket predicted probabilities into bins and compare to actual outcome rates.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `y_true` | `ndarray` |  | Array of binary outcomes (0/1). |
| `p_pred` | `ndarray` |  | Array of predicted probabilities in [0, 1]. |
| `n_bins` | `int` | `10` | Number of equal-width probability bins. |

**Returns**

A `polars.DataFrame` with columns `bin_mid`, `mean_pred`, `mean_actual`, `n` (one row per non-empty bin).

| col_name | type | description |
|---|---|---|
| `bin_mid` | Float64 | Midpoint of the equal-width predicted-probability bin (0.05, 0.15, ... with the default 10 bins). |
| `mean_pred` | Float64 | Mean predicted probability of the rows in the bin. |
| `mean_actual` | Float64 | Observed outcome rate of the rows in the bin; a calibrated model has it close to mean_pred. |
| `n` | Int64 | Rows in the bin. Empty bins emit no row. |

**Example**

```python
import numpy as np
from sportsdataverse._common.metrics import calibration_table
calibration_table(np.array([1, 0, 1, 0]), np.array([0.9, 0.1, 0.8, 0.2]))
```

### ensure_xg_models {#ensure_xg_models}

`ensure_xg_models(model_dir: 'str | Path | None' = None) -> 'Path'`

Return a dir holding the published boosters, checked against the release manifest.

Mirrors the fastRhockey/nflverse download-on-demand + cache pattern -- the documented
exception to "no first-use download" (the boosters are a large, already-published,
already-validated artifact; see Decision D1 in the design spec). Each call fetches
the release's `xg_model_meta.json` manifest and re-downloads any cached booster
whose sha256 differs from it, so a retrained release replaces an old cache once the new
manifest is fetched. A refresh is staged: every replacement booster is downloaded and
verified before any file is written, and the manifest is written last, so a refresh
that fails part-way leaves the previous manifest and boosters intact. Offline, the
cached manifest is used. An explicit `model_dir` that already holds both
boosters (e.g. the committed offline test fixtures) is used as-is and never touches
the network.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `model_dir` | `str \| Path \| None` | `None` | directory of local models; `None` resolves the cache via `booster_cache_dir()` (env `NHL_XG_MODEL_DIR` override, else `~/.cache/nhl_xg_models`). An explicit dir missing a booster is filled from the release like the cache. |

**Returns**

The resolved directory containing `xg_model_5v5.json`, `xg_model_st.json` and (except for local models that ship without one) `xg_model_meta.json`.

**Raises**

| Exception | Description |
|---|---|
| `AssetFetchError` | The manifest could not be fetched and no copy is cached, or a downloaded booster does not match the manifest (the release may be mid-update; try again shortly). |
| `ValueError` | Neither the fetched nor the cached manifest pins both boosters. |
| `requests.RequestException` | A booster that is missing or stale in the cache could not be downloaded (after the retries of `download`). |
| `NoDataError` | A missing or stale booster is not on the release (404). |

**Example**

```python
from sportsdataverse.nhl.nhl_xg import ensure_xg_models
d = ensure_xg_models()  # downloads on first use, re-checked every load
```

### get_constants {#get_constants}

`get_constants(league: 'str') -> 'LeagueConstants'`

Resolve the fitted-constants row for a league.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `league` | `str` |  | `"nhl"` or `"pwhl"`. |

**Returns**

The `LeagueConstants` row for `league`.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league` is not a known key of `LEAGUE_CONSTANTS`. |

**Example**

```python
from sportsdataverse.nhl.nhl_prediction_constants import get_constants
get_constants("nhl").margin_sd
```

### load_xg_models {#load_xg_models}

`load_xg_models(model_dir: 'str | Path | None' = None) -> 'dict'`

Load the two published boosters (+ embedded feature names) and the penalty-shot constant.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `model_dir` | `str \| Path \| None` | `None` | `None` uses the canonical `nhl_xg_models` release, cached under `booster_cache_dir()` and checked against the release manifest on every load (see `ensure_xg_models`); pass a dir to use local models (the offline test suite always passes the committed fixture dir). |

**Returns**

dict with keys `m5v5`/`mst` (`xgboost.Booster`), `feats_5v5`/`feats_st` (embedded feature-name lists), and `ps` (penalty-shot constant probability).

**Example**

```python
from sportsdataverse.nhl.nhl_xg import load_xg_models
models = load_xg_models("tests/fixtures/nhl_player_impact/xg_models")
```

### log_loss_score {#log_loss_score}

`log_loss_score(y_true: 'np.ndarray', p_pred: 'np.ndarray', eps: 'float' = 1e-15) -> 'float'`

Binary cross-entropy loss between predicted probabilities and outcomes.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `y_true` | `ndarray` |  | Array of binary outcomes (0/1). |
| `p_pred` | `ndarray` |  | Array of predicted probabilities in [0, 1]. |
| `eps` | `float` | `1e-15` | Clipping bound to avoid `log(0)`. |

**Returns**

The mean log loss.

**Example**

```python
import numpy as np
from sportsdataverse._common.metrics import log_loss_score
log_loss_score(np.array([1, 0]), np.array([0.9, 0.1]))
```

### mae {#mae}

`mae(a: 'np.ndarray', b: 'np.ndarray') -> 'float'`

Mean absolute error between two arrays.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `a` | `ndarray` |  | First array of values. |
| `b` | `ndarray` |  | Second array of values (same length as `a`). |

**Returns**

The mean absolute error.

**Example**

```python
import numpy as np
from sportsdataverse._common.metrics import mae
mae(np.array([1.0, 2.0]), np.array([1.5, 2.5]))
```

### nhl_expected_assists {#nhl_expected_assists}

`nhl_expected_assists(pbp: 'pl.DataFrame', *, league: 'str' = 'nhl', xg_model: 'ShotXGModel | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Per-player expected primary/secondary assists from xG-weighted goal credit.

Each goal credits its `assist1` player its **relative danger**
`goal_xg / mean_goal_xg` as x_primary (and `assist2` likewise as
x_secondary). Normalizing to the league-mean goal xG is what makes the
total credit **unbiased** -- `Sum(x_primary + x_secondary) ~= Sum(actual
assists)` -- while still rewarding a playmaker who sets up high-danger
goals (relative danger > 1) over one who feeds tap-ins (< 1). Crediting
raw `goal_xg` (~0.1-0.2) instead would put expected assists on the xG
scale, an order of magnitude below the assist count, and could never be
unbiased against actual assists.
`assists_above_expected = (primary + secondary) - (x_primary + x_secondary)`
(positive = the player's assisted goals were lower-danger than average, so
they out-assisted their shot quality); `primary_share = primary /
(primary + secondary)`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | Parsed pbp frame (Task-0.1 contract). |
| `league` | `str` | `'nhl'` | League key (unused today -- assist credit is league-agnostic; kept for signature parity with the other microstat models and the PWHL shim). |
| `xg_model` | `ShotXGModel \| None` | `None` | A fitted `~sportsdataverse.nhl.nhl_microstat_constants.ShotXGModel`; fit on `pbp` when `None`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

Per-player frame: `player_id`, `primary_assists`, `secondary_assists`, `x_primary_assists`, `x_secondary_assists`, `assists_above_expected`, `primary_share`. Zero-row input returns a zero-row frame with this schema.

| col_name | type | description |
|---|---|---|
| `player_id` | String | Unique player identifier. |
| `primary_assists` | Int64 |  |
| `secondary_assists` | Int64 |  |
| `x_primary_assists` | Float64 |  |
| `x_secondary_assists` | Float64 |  |
| `assists_above_expected` | Float64 |  |
| `primary_share` | Float64 |  |

**Example**

```python
from sportsdataverse.nhl.nhl_expected_assists import nhl_expected_assists

out = nhl_expected_assists(pbp)

# PWHL

out_pwhl = nhl_expected_assists(pwhl_pbp, league="pwhl")
```

### nhl_goalie_gsax {#nhl_goalie_gsax}

`nhl_goalie_gsax(pbp: 'pl.DataFrame', shifts: 'pl.DataFrame', *, model_dir: "'str | None'" = None, league: 'str' = 'nhl', xg_scored: 'bool' = False, return_as_pandas: 'bool' = False) -> "'pl.DataFrame | pd.DataFrame'"`

Per-goalie goals-saved-above-expected (GSAx) for the games in `pbp`.

Scores every unblocked shot via `nhl_xg`, attributes each shot to the defending
goalie (`_attribute_goalie`), and aggregates `xga = sum(xg)`, `ga =
count(goals)`, `gsax = xga - ga`. `gsax_per_60` uses an on-ice-seconds proxy
derived from the pbp event span each goalie is credited on (see
`_toi_seconds_by_goalie`) -- `shifts` is accepted for interface parity with the
rest of the player-impact spine but is not currently required for TOI.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | a `load_nhl_pbp_full`-shaped frame (or an already `nhl_xg`-scored one -- re-scoring is idempotent since the prior `xg` column is dropped first). |
| `shifts` | `DataFrame` |  | a `load_nhl_shifts`-shaped frame (currently unused; accepted for interface parity -- see the module docstring). |
| `model_dir` | `str \| None` | `None` | passed through to `nhl_xg` (booster directory). |
| `league` | `str` | `'nhl'` | `"nhl"` or `"pwhl"`. |
| `xg_scored` | `bool` | `False` | `pbp` already carries the shot `xg` to use (the PWHL adapter scores HockeyTech shots with its own model), so skip the `nhl_xg` re-score. |
| `return_as_pandas` | `bool` | `False` | return a pandas DataFrame instead of polars. |

**Returns**

`player_id:Int64, goalie:Utf8, shots:Int64, xga:Float64, ga:Int64, gsax:Float64, gsax_per_60:Float64`. League-wide `sum(gsax) == sum(xga) - sum(goals)`, which is `~= 0` at large sample and exactly zero only under perfect league-wide xG calibration. Empty/malformed input returns a zero-row frame with this schema -- never raises.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Goalie's player id. |
| `goalie` | String | Full name of the goalie the shots were credited to (the defending side's goalie on each shot). |
| `shots` | Int64 | Unblocked shots faced (on-net shots for PWHL input), excluding empty-net shots. |
| `xga` | Float64 | Expected goals against, the sum of xg over the shots faced. |
| `ga` | Int64 | Goals allowed on those shots. |
| `gsax` | Float64 | Goals saved above expected, xga minus ga. |
| `gsax_per_60` | Float64 | gsax per 60 minutes of the event-span time-on-ice proxy. |

**Example**

```python
import polars as pl
from sportsdataverse.nhl.nhl_gsax import nhl_goalie_gsax
pbp = pl.read_parquet("tests/fixtures/nhl_player_impact/pbp_sample.parquet")
gsax = nhl_goalie_gsax(pbp, pl.DataFrame(), model_dir="tests/fixtures/nhl_player_impact/xg_models")
print(gsax.sort("gsax", descending=True))

# Pipeline next step

gsax.filter(pl.col("shots") >= 10).sort("gsax_per_60", descending=True).head()
```

### nhl_skater_rapm {#nhl_skater_rapm}

`nhl_skater_rapm(pbp: 'pl.DataFrame', shifts: 'pl.DataFrame', *, model_dir: "'str | None'" = None, league: 'str' = 'nhl', lam: 'float | None' = None, as_of: 'int | None' = None, strength_states: 'list[str] | None' = None, return_as_pandas: 'bool' = False, xg_scored: 'bool' = False, _stints: 'pl.DataFrame | None' = None) -> "'pl.DataFrame | pd.DataFrame'"`

Per-skater xG-based Regularized Adjusted Plus-Minus (RAPM), per 60 minutes.

Builds shift stints (`build_stints`), the sparse off/def design matrix
(`build_design`), and solves the weighted ridge (`weighted_ridge`). Offensive
rating is the `off_<player>` coefficient; defensive rating is the **negated**
`def_<player>` coefficient (suppressing xG-against is positive value) --
`xg_rapm = xg_rapm_off + xg_rapm_def`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | a `load_nhl_pbp_full`-shaped frame. |
| `shifts` | `DataFrame` |  | a `load_nhl_shifts`-shaped frame. |
| `model_dir` | `str \| None` | `None` | passed through to `nhl_xg`. |
| `league` | `str` | `'nhl'` | `"nhl"` or `"pwhl"` -- selects the ridge lambda-grid via `LEAGUE_CONSTANTS` when `lam` is not given. |
| `lam` | `float \| None` | `None` | an explicit ridge penalty; `None` selects via k-fold CV over `LEAGUE_CONSTANTS[league].rapm_lambda_grid`. |
| `as_of` | `int \| None` | `None` | forwarded to `build_stints` -- the leakage-boundary cutoff. |
| `strength_states` | `list[str] \| None` | `None` | restrict the design matrix to these `strength_state` values (e.g. `["5v5"]` for an even-strength-only fit, as used by `nhl_skater_war`'s `ev_off`/`ev_def` components so they don't overlap with `nhl_special_teams_value`'s PP/PK components). `None` (default) uses every strength state, matching the general-purpose all-situations RAPM. |
| `return_as_pandas` | `bool` | `False` | return a pandas DataFrame instead of polars. |
| `xg_scored` | `bool` | `False` | `pbp` already carries the shot `xg` to use (another league's own xG model); skip re-scoring with the NHL boosters, which would replace it. |
| `_stints` | `DataFrame \| None` | `None` | internal test hook -- inject a pre-built stints frame, bypassing `pbp`/`shifts`/scoring (not part of the public contract). |

**Returns**

`player_id:Int64, xg_rapm_off:Float64, xg_rapm_def:Float64, xg_rapm:Float64, toi_minutes:Float64`. Empty input returns a zero-row frame with this schema.

No returns table is published for this function: no capture: it runs longer than the capture allows even on 53 games (build_stints makes one eager filter per shift change).

**Example**

```python
import polars as pl
from sportsdataverse.nhl.nhl_rapm import nhl_skater_rapm
pbp = pl.read_parquet("tests/fixtures/nhl_player_impact/pbp_sample.parquet")
shifts = pl.read_parquet("tests/fixtures/nhl_player_impact/shifts_sample.parquet")
rapm = nhl_skater_rapm(pbp, shifts, model_dir="tests/fixtures/nhl_player_impact/xg_models")
print(rapm.sort("xg_rapm", descending=True).head(10))
```

### nhl_skater_war {#nhl_skater_war}

`nhl_skater_war(pbp: 'pl.DataFrame', shifts: 'pl.DataFrame', *, model_dir: "'str | None'" = None, league: 'str' = 'nhl', return_as_pandas: 'bool' = False, xg_scored: 'bool' = False) -> "'pl.DataFrame | pd.DataFrame'"`

Per-skater GAR/WAR composite -- EV + special-teams + faceoffs + penalties.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | a `load_nhl_pbp_full`-shaped frame. |
| `shifts` | `DataFrame` |  | a `load_nhl_shifts`-shaped frame. |
| `model_dir` | `str \| None` | `None` | passed through to `nhl_xg`/`nhl_skater_rapm`/ `nhl_special_teams_value`. |
| `league` | `str` | `'nhl'` | `"nhl"` or `"pwhl"`. |
| `return_as_pandas` | `bool` | `False` | return a pandas DataFrame instead of polars. |
| `xg_scored` | `bool` | `False` | `pbp` already carries the shot `xg` to use (another league's own xG model); skip re-scoring with the NHL boosters, which would replace it. |

**Returns**

`player_id:Int64, ev_off:Float64, ev_def:Float64, pp:Float64, pk:Float64, pens:Float64, faceoffs:Float64, gar:Float64, war:Float64`. `ev_off`/`ev_def` are `(5v5-only RAPM rate - replacement level) * EV TOI/60`, the replacement level on the RAPM scale (`ImpactConfig.replacement_rapm`), so a league-average skater earns positive EV GAR; `gar` sums every component; `war = gar / goals_per_win`. Empty input returns a zero-row frame with this schema.

No returns table is published for this function: no capture: it runs longer than the capture allows even on 53 games (build_stints makes one eager filter per shift change).

**Example**

```python
import polars as pl
from sportsdataverse.nhl.nhl_war import nhl_skater_war
pbp = pl.read_parquet("tests/fixtures/nhl_player_impact/pbp_sample.parquet")
shifts = pl.read_parquet("tests/fixtures/nhl_player_impact/shifts_sample.parquet")
war = nhl_skater_war(pbp, shifts, model_dir="tests/fixtures/nhl_player_impact/xg_models")
print(war.sort("war", descending=True).head(10))
```

### nhl_team_ratings {#nhl_team_ratings}

`nhl_team_ratings(seasons: 'Union[int, list[int]]', *, league: 'str' = 'nhl', as_of_date: '_dt.date | None' = None, pbp: 'Union[pl.DataFrame, pd.DataFrame, None]' = None, schedule: 'Union[pl.DataFrame, pd.DataFrame, None]' = None, return_as_pandas: 'bool' = False) -> 'Union[pl.DataFrame, pd.DataFrame]'`

Opponent-adjusted, shrunk even-strength xG (+ goal) team ratings.

Loads pbp + schedule for `seasons` (or takes them preloaded), restricts
to even strength, applies the as-of-date leakage split if requested,
opponent-adjusts + shrinks both the xG rate (primary) and the
realized-goal rate (concurrent sanity rating) via
`adjust_rate_opponent`, and derives off/def/net ranks.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `Union[int, list[int]]` |  | an int or iterable of seasons (end year, e.g. 2024 for 2023-24). Only played regular-season games of these seasons are rated (a scheduled game with no pbp, not yet played or postponed, is left out). Several seasons are pooled into one solve and every row is labelled with the first season; call once per season, or use `nhl_team_ratings_history`, for per-season ratings. |
| `league` | `str` | `'nhl'` | `"nhl"` or `"pwhl"` -- resolves HFA/avg/shrink_k via `sportsdataverse.nhl.nhl_prediction_constants.get_constants`. |
| `as_of_date` | `date \| None` | `None` | if given, only games strictly before this date are used (the leakage boundary for a predictive backtest). |
| `pbp` | `Union[DataFrame, DataFrame, None]` | `None` | a preloaded `load_nhl_pbp_full(seasons)` frame; `None` loads it. Passing it skips the download, so many as-of calls can share one load. |
| `schedule` | `Union[DataFrame, DataFrame, None]` | `None` | a preloaded `load_nhl_schedules(seasons)` frame; `None` loads it. |
| `return_as_pandas` | `bool` | `False` | return a pandas DataFrame instead of polars. |

**Returns**

A polars (or pandas) DataFrame, one row per (season, team). Empty input seasons return a zero-row frame with the documented schema. |col_name |type | |:----------|:------| |season |Int64 | |team |String | |adj_xgf |Float64| |adj_xga |Float64| |adj_xg_net |Float64| |adj_gf |Float64| |adj_ga |Float64| |games |Int64 | |off_rank |Int64 | |def_rank |Int64 | |net_rank |Int64 | |net_z |Float64|

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year (echoed from arg). |
| `team` | String | Team name. |
| `adj_xgf` | Float64 |  |
| `adj_xga` | Float64 |  |
| `adj_xg_net` | Float64 |  |
| `adj_gf` | Float64 |  |
| `adj_ga` | Float64 |  |
| `games` | Int64 | Games played. |
| `off_rank` | Int64 |  |
| `def_rank` | Int64 |  |
| `net_rank` | Int64 |  |
| `net_z` | Float64 |  |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `league` has no constants. |

**Example**

```python
import polars as pl
from sportsdataverse.nhl.nhl_team_ratings import nhl_team_ratings

ratings = nhl_team_ratings(2023)
print(ratings.sort("net_rank").head())

# As-of-date leakage-safe rating

import datetime as dt
ratings = nhl_team_ratings(2023, as_of_date=dt.date(2023, 1, 1))

# Several as-of dates from one download

from sportsdataverse.nhl import load_nhl_pbp_full, load_nhl_schedules
pbp, sched = load_nhl_pbp_full([2023]), load_nhl_schedules([2023])
jan = nhl_team_ratings(2023, as_of_date=dt.date(2023, 1, 1), pbp=pbp, schedule=sched)
feb = nhl_team_ratings(2023, as_of_date=dt.date(2023, 2, 1), pbp=pbp, schedule=sched)

# Pipeline next step (one line)

ratings.filter(pl.col("team") == "TOR")
```

### nhl_team_ratings_history {#nhl_team_ratings_history}

`nhl_team_ratings_history(seasons: 'Union[int, list[int]]', *, league: 'str' = 'nhl', as_of_dates: 'Iterable[_dt.date] | None' = None, pbp: 'Union[pl.DataFrame, pd.DataFrame, None]' = None, schedule: 'Union[pl.DataFrame, pd.DataFrame, None]' = None, return_as_pandas: 'bool' = False) -> 'Union[pl.DataFrame, pd.DataFrame]'`

The as-of team ratings for every game date of a season, from one load.

For each season and each as-of date `d`, the rows are exactly
`nhl_team_ratings(season, as_of_date=d)` with an `as_of_date` column
added: the ratings each team carried into that day, built only from
regular-season games strictly before `d`. The pbp and schedule are loaded
once per season (or taken preloaded) and the per-game rates are built once,
so a season costs one download instead of one per date. Each season is rated
on its own, as a per-season `nhl_team_ratings(season, ...)` call is.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `Union[int, list[int]]` |  | an int or iterable of seasons (end year, e.g. 2024 for 2023-24). |
| `league` | `str` | `'nhl'` | `"nhl"` or `"pwhl"` -- resolves the rating constants, as in `nhl_team_ratings`. |
| `as_of_dates` | `Iterable[date] \| None` | `None` | the dates to snapshot. `None` uses every scheduled regular-season game date through the first one after the season's last played game (so an in-progress season gets the snapshot for its next game day, and no repeats beyond it). Each date is applied to every season, as `nhl_team_ratings(season, as_of_date=d)` would be. A date with no earlier game in a season (such as the season's first game date) yields no rows for that season. |
| `pbp` | `Union[DataFrame, DataFrame, None]` | `None` | a preloaded `load_nhl_pbp_full(seasons)` frame; `None` loads each season's pbp once. |
| `schedule` | `Union[DataFrame, DataFrame, None]` | `None` | a preloaded `load_nhl_schedules(seasons)` frame; `None` loads each season's schedule once. |
| `return_as_pandas` | `bool` | `False` | return a pandas DataFrame instead of polars. |

**Returns**

A polars (or pandas) DataFrame, one row per (season, as_of_date, team), ordered by season, then as_of_date, then team. No rated date returns a zero-row frame with this schema. |col_name |type | |:----------|:------| |season |Int64 | |as_of_date |Date | |team |String | |adj_xgf |Float64| |adj_xga |Float64| |adj_xg_net |Float64| |adj_gf |Float64| |adj_ga |Float64| |games |Int64 | |off_rank |Int64 | |def_rank |Int64 | |net_rank |Int64 | |net_z |Float64|

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season's end year (2024 for 2023-24). |
| `as_of_date` | Date | Date the snapshot is for; the ratings use only that season's regular-season games strictly before it. |
| `team` | String | Team abbreviation (e.g. "TOR"). |
| `adj_xgf` | Float64 | Opponent-adjusted even-strength xG for per game, shrunk toward the league mean by games played. |
| `adj_xga` | Float64 | Opponent-adjusted even-strength xG against per game, shrunk toward the league mean by games played. |
| `adj_xg_net` | Float64 | adj_xgf minus adj_xga. |
| `adj_gf` | Float64 | Opponent-adjusted even-strength goals for per game, shrunk the same way (a sanity rating beside the xG one). |
| `adj_ga` | Float64 | Opponent-adjusted even-strength goals against per game, shrunk the same way. |
| `games` | Int64 | Regular-season games the team played before as_of_date. |
| `off_rank` | Int64 | Rank of adj_xgf among the teams rated on that date, 1 the highest. |
| `def_rank` | Int64 | Rank of adj_xga among the teams rated on that date, 1 the lowest. |
| `net_rank` | Int64 | Rank of adj_xg_net among the teams rated on that date, 1 the highest. |
| `net_z` | Float64 | adj_xg_net as a z-score across the teams rated on that date. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `league` has no constants. |

**Example**

```python
import polars as pl
from sportsdataverse.nhl.nhl_team_ratings import nhl_team_ratings_history

history = nhl_team_ratings_history(2024)
print(history.filter(pl.col("team") == "TOR").tail())
```

### nhl_unit_ratings {#nhl_unit_ratings}

`nhl_unit_ratings(pbp: 'pl.DataFrame', shifts: 'pl.DataFrame', *, model_dir: "'str | None'" = None, league: 'str' = 'nhl', unit_type: 'str' = 'forward_line', min_toi: 'float' = 20.0, return_as_pandas: 'bool' = False, xg_scored: 'bool' = False, _stints: 'pl.DataFrame | None' = None, _rapm: 'pl.DataFrame | None' = None) -> "'pl.DataFrame | pd.DataFrame'"`

Per on-ice skater combination: observed xGF/xGA + shrinkage-blended summed RAPM.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | a `load_nhl_pbp_full`-shaped frame. |
| `shifts` | `DataFrame` |  | a `load_nhl_shifts`-shaped frame. |
| `model_dir` | `str \| None` | `None` | passed through to `nhl_xg`/`nhl_skater_rapm`. |
| `league` | `str` | `'nhl'` | `"nhl"` or `"pwhl"`. |
| `unit_type` | `str` | `'forward_line'` | `"forward_line"` (3-skater combinations) or `"defense_pair"` (2-skater combinations) -- see the module's data-availability caveat. |
| `min_toi` | `float` | `20.0` | minimum minutes-together for a unit to be reported. |
| `return_as_pandas` | `bool` | `False` | return a pandas DataFrame instead of polars. |
| `xg_scored` | `bool` | `False` | `pbp` already carries the shot `xg` to use (another league's own xG model); skip re-scoring with the NHL boosters, which would replace it. |
| `_stints` | `DataFrame \| None` | `None` | internal test hook -- inject a pre-built stints frame. |
| `_rapm` | `DataFrame \| None` | `None` | internal test hook -- inject a pre-built skater-RAPM frame (paired with `_stints`; both must be given together to bypass real computation). |

**Returns**

`team:Utf8, unit_ids:Utf8 (sorted "id-id-id"), unit_players:Utf8, toi_minutes:Float64, on_ice_xgf:Float64, on_ice_xga:Float64, on_ice_xgf_pct:Float64, summed_rapm:Float64, unit_value:Float64`. Empty input returns a zero-row frame with this schema.

| col_name | type | description |
|---|---|---|
| `team` | String | Team name. |
| `unit_ids` | String |  |
| `unit_players` | String |  |
| `toi_minutes` | Float64 | Time on ice in minutes. |
| `on_ice_xgf` | Float64 |  |
| `on_ice_xga` | Float64 |  |
| `on_ice_xgf_pct` | Float64 |  |
| `summed_rapm` | Float64 |  |
| `unit_value` | Float64 |  |

**Example**

```python
import polars as pl
from sportsdataverse.nhl.nhl_unit_ratings import nhl_unit_ratings
pbp = pl.read_parquet("tests/fixtures/nhl_player_impact/pbp_sample.parquet")
shifts = pl.read_parquet("tests/fixtures/nhl_player_impact/shifts_sample.parquet")
units = nhl_unit_ratings(pbp, shifts, model_dir="tests/fixtures/nhl_player_impact/xg_models")
print(units.sort("unit_value", descending=True).head(10))
```

### nhl_xg {#nhl_xg}

`nhl_xg(pbp: 'pl.DataFrame', *, model_dir: 'str | Path | None' = None, league: 'str' = 'nhl', return_as_pandas: 'bool' = False) -> "'pl.DataFrame | pd.DataFrame'"`

Score every unblocked shot in `pbp` with the published `nhl_xg_models` boosters.

Ports fastRhockey's `helper_nhl_calculate_xg` -- routes 5v5 shots to the 5v5
booster and every other strength state to the special-teams booster, overrides
penalty shots with the constant `xg_model_ps`, then left-joins `xg` back onto
`pbp` by `event_id`. Attaches the danger/distance/angle expansion
(`add_shot_geometry`) after scoring.

**Known issue -- the published boosters over-predict for seasons through 2023-24.**
Measured 2026-09-02 against the 2026-04 boosters currently in the `nhl_xg_models`
release: observed goals / sum(`xg`) is **0.771** at 5v5 (n=1,724,290 shots) and
**0.768** on special teams (n=349,232), where a correctly-levelled model gives 1.0 --
i.e. `xg` is inflated by roughly 25-30% for every season from 2009-10 through
2023-24. At 5v5 the two most recent seasons are much closer (2024-25 **0.949**,
2025-26 **0.913**). The cause is **not identified**. It is not a defect in the
feature frame this function builds, and it is not the missing-`MISSED_SHOT`
training corpus recorded here previously: every season carries missed shots
(27.7-34.8% of Fenwick events), the trainer's Fenwick selector takes
`MISSED_SHOT` alongside `SHOT` and `GOAL`, and the published artifacts'
`base_score` (0.07368 / 0.10533) matches the Fenwick goal rate (0.0695) rather
than the shots-on-goal rate (0.0977). Leave-one-season-out refits land at
goals / sum(`xg`) of 0.95-1.05 per season, so the miscalibration is a property
of the published artifact rather than of the data it was trained on.
Shot RANKING is far less affected (rank AUC 0.778 / 0.760), so `xg` is still usable
for ordering chances -- but any SUM of `xg` (per game, per player, team totals,
goals-above-expected, and `nhl_gsax` downstream) is inflated for pre-2024-25
seasons. Tracking:
[sportsdataverse-py#444](https://github.com/sportsdataverse/sportsdataverse-py/issues/444);
evidence:
[fastRhockey-nhl-data#11](https://github.com/sportsdataverse/fastRhockey-nhl-data/pull/11).
To check whether this still applies to the boosters you have, restrict to the rows
this function actually scored -- `xg` non-null, i.e. unblocked shots only -- and
compare `sum(xg)` against the goals **on those same rows**, separately for
`strength_state == "5v5"` and for the rest, since the two come from different
boosters and are quoted separately above; a corrected booster gives a ratio near 1.0
for each. Comparing against a season's full goal total instead would fold in
shootout and penalty-shot goals and every unscored row, and would not validate the
numbers above. The same measurement is packaged as
`nhl_data_build.xg_parity.artifact_calibration(pbp, booster, variant=...)`
(`variant` is `"5v5"` or `"st"`) in `fastRhockey-nhl-data`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | a `load_nhl_pbp_full`-shaped frame. |
| `model_dir` | `str \| Path \| None` | `None` | booster directory; `None` downloads-and-caches on first use (see `ensure_xg_models`). Offline callers should pass the committed fixture dir. |
| `league` | `str` | `'nhl'` | `"nhl"` or `"pwhl"` -- selects the danger-zone geometry bands (the PWHL borrows the NHL boosters themselves; see `xg_booster_league`). |
| `return_as_pandas` | `bool` | `False` | return a pandas DataFrame instead of polars. |

**Returns**

`pbp` with `xg:Float64`, `distance_to_net:Float64`, `shot_angle:Float64`, `shot_danger:Utf8` appended (null/absent for non-shot rows). Empty/malformed input returns the input frame with a null `xg` column -- never raises.

| col_name | type | description |
|---|---|---|
| `event_type` | String | Standardized event type code. |
| `event` | String | Event description label. |
| `secondary_type` | String | Secondary event type (e.g. shot type). |
| `event_team_abbr` | String | Abbreviation of the team credited with the event. |
| `event_team_type` | String | Whether the event team is home or away. |
| `description` | String | Full text description of the event. |
| `period` | Int64 | Period number. |
| `period_type` | String | Period type (REG/OT/SO). |
| `period_time` | String | Elapsed time in the period (MM:SS). |
| `period_seconds` | Int64 | Elapsed seconds in the period. |
| `period_seconds_remaining` | Int64 | Seconds remaining in the period. |
| `period_time_remaining` | String | Time remaining in the period (MM:SS). |
| `game_seconds` | Int64 | Elapsed seconds in the game. |
| `game_seconds_remaining` | Int64 | Seconds remaining in regulation. |
| `home_score` | Int64 | Home team final score. |
| `away_score` | Int64 | Away team final score. |
| `event_player_1_name` | String | Name of the primary event player. |
| `event_player_1_type` | String | Role of the primary event player. |
| `event_player_1_id` | Int64 | Player id of the primary event player. |
| `event_player_2_name` | String | Name of the secondary event player. |
| `event_player_2_type` | String | Role of the secondary event player. |
| `event_player_2_id` | Int64 | Player id of the secondary event player. |
| `event_player_3_name` | String | Name of the tertiary event player. |
| `event_player_3_type` | String | Role of the tertiary event player. |
| `event_player_3_id` | Int64 | Player ID of the tertiary event player. |
| `event_goalie_name` | String | Name of the goalie on the event. |
| `event_goalie_id` | Int64 | Player id of the goalie on the event. |
| `penalty_severity` | String | Severity of the penalty. |
| `penalty_minutes` | Int64 | Penalty minutes. |
| `strength_state` | String | Strength state (e.g. 5v5, 5v4). |
| `strength_code` | String | Strength state code (e.g., all, even, pp, pk). |
| `strength` | String | Strength label (Even, Power Play, Shorthanded). |
| `empty_net` | Boolean | Whether the net was empty. |
| `extra_attacker` | Boolean | Whether an extra attacker was on the ice. |
| `x` | Int64 | Raw x-coordinate of the event. |
| `y` | Int64 | Raw y-coordinate of the event. |
| `x_fixed` | Int64 | Normalized x coordinate (home shoots right). |
| `y_fixed` | Int64 | Normalized y coordinate (home shoots right). |
| `shot_distance` | Float64 | Distance of the shot from the net. |
| `shot_angle` | Float64 | Angle of the shot relative to the net. |
| `home_skaters` | Int64 | Number of home skaters on the ice. |
| `away_skaters` | Int64 | Number of away skaters on the ice. |
| `home_on_1` | String | Name of home skater 1 on the ice. |
| `home_on_2` | String | Name of home skater 2 on the ice. |
| `home_on_3` | String | Name of home skater 3 on the ice. |
| `home_on_4` | String | Name of home skater 4 on the ice. |
| `home_on_5` | String | Name of home skater 5 on the ice. |
| `home_on_6` | String | Name of home skater 6 on the ice. |
| `home_on_7` | String | Name of home skater 7 on the ice. |
| `away_on_1` | String | Name of away skater 1 on the ice. |
| `away_on_2` | String | Name of away skater 2 on the ice. |
| `away_on_3` | String | Name of away skater 3 on the ice. |
| `away_on_4` | String | Name of away skater 4 on the ice. |
| `away_on_5` | String | Name of away skater 5 on the ice. |
| `away_on_6` | String | Name of away skater 6 on the ice. |
| `away_on_7` | String | Name of away skater 7 on the ice. |
| `home_goalie` | String | Name of the home goalie on the ice. |
| `away_goalie` | String | Name of the away goalie on the ice. |
| `num_on` | Int64 | Number of players coming on (line change). |
| `players_on` | String | Names of players coming on. |
| `num_off` | Int64 | Number of players going off (line change). |
| `players_off` | String | Names of players going off. |
| `game_id` | Int64 | Unique game identifier. |
| `season` | String | Season year (echoed from arg). |
| `season_type` | String | Season type code (echoed from arg). |
| `home_abbr` | String | Home team abbreviation. |
| `away_abbr` | String | Away team abbreviation. |
| `event_idx` | Int64 | Sequential event index within the game. |
| `event_id` | Int64 | ESPN event id (echoed from arg). |
| `pptReplayUrl` | String | URL to the play replay, if available. |
| `away_goalie_in` | Int64 | Whether the away goalie is on the ice (1/0). |
| `home_goalie_in` | Int64 | Whether the home goalie is on the ice (1/0). |
| `reason` | String | Reason for the event (e.g. stoppage reason). |
| `secondaryReason` | String | Secondary reason for a stoppage. |
| `ids_on` | String | Player ids coming on. |
| `ids_off` | String | Player ids going off. |
| `home_on_1_id` | Int64 | Player id of home skater 1 on the ice. |
| `away_on_1_id` | Int64 | Player id of away skater 1 on the ice. |
| `home_on_2_id` | Int64 | Player id of home skater 2 on the ice. |
| `away_on_2_id` | Int64 | Player id of away skater 2 on the ice. |
| `home_on_3_id` | Int64 | Player id of home skater 3 on the ice. |
| `away_on_3_id` | Int64 | Player id of away skater 3 on the ice. |
| `home_on_4_id` | Int64 | Player id of home skater 4 on the ice. |
| `away_on_4_id` | Int64 | Player id of away skater 4 on the ice. |
| `home_on_5_id` | Int64 | Player id of home skater 5 on the ice. |
| `away_on_5_id` | Int64 | Player id of away skater 5 on the ice. |
| `home_on_6_id` | Int64 | Player id of home skater 6 on the ice. |
| `away_on_6_id` | Int64 | Player id of away skater 6 on the ice. |
| `home_on_7_id` | Int64 | Player id of home skater 7 on the ice. |
| `away_on_7_id` | Int64 | Player id of away skater 7 on the ice. |
| `home_goalie_id` | Int64 | Player ID of the home goalie on the ice. |
| `away_goalie_id` | Int64 | Player ID of the away goalie on the ice. |
| `game_date` | String | Game date. |
| `xg` | Float64 | Expected goals value for the shot event. |
| `distance_to_net` | Float64 |  |
| `shot_danger` | String |  |

**Example**

```python
import polars as pl
from sportsdataverse.nhl.nhl_xg import nhl_xg
pbp = pl.read_parquet("tests/fixtures/nhl_player_impact/pbp_sample.parquet")
scored = nhl_xg(pbp, model_dir="tests/fixtures/nhl_player_impact/xg_models")
print(scored.filter(pl.col("xg").is_not_null()).height)

# Pandas round-trip

scored_pd = nhl_xg(pbp, return_as_pandas=True)
```

### prepare_xg_features {#prepare_xg_features}

`prepare_xg_features(pbp: 'pl.DataFrame') -> 'pl.DataFrame'`

Port of `helper_nhl_prepare_xg_data` -- one row per unblocked shot, model features.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | a `load_nhl_pbp_full`-shaped frame (`x`, `x_fixed`, `strength_state`, `home_skaters`/`away_skaters`, `game_seconds`, `event_id`, `secondary_type`, `event_team_abbr`, `home_abbr`/`away_abbr`, `season`, `empty_net` -- see `load_nhl_pbp_full`'s returns table). |

**Returns**

one row per unblocked shot (`SHOT`/`MISSED_SHOT`/`GOAL`) carrying every era one-hot, shot-type one-hot, last-event one-hot, and the derived `rebound`/`rush`/`cross_ice_event`/`total_skaters_on`/ `event_team_advantage`/`empty_net` columns the boosters expect. Empty/ malformed input returns a zero-row frame (never raises).

| col_name | type | description |
|---|---|---|
| `event_type` | String | Standardized event type code. |
| `event` | String | Event description label. |
| `secondary_type` | String | Secondary event type (e.g. shot type). |
| `event_team_abbr` | String | Abbreviation of the team credited with the event. |
| `event_team_type` | String | Whether the event team is home or away. |
| `description` | String | Full text description of the event. |
| `period` | Int64 | Period number. |
| `period_type` | String | Period type (REG/OT/SO). |
| `period_time` | String | Elapsed time in the period (MM:SS). |
| `period_seconds` | Int64 | Elapsed seconds in the period. |
| `period_seconds_remaining` | Int64 | Seconds remaining in the period. |
| `period_time_remaining` | String | Time remaining in the period (MM:SS). |
| `game_seconds` | Int64 | Elapsed seconds in the game. |
| `game_seconds_remaining` | Int64 | Seconds remaining in regulation. |
| `home_score` | Int64 | Home team final score. |
| `away_score` | Int64 | Away team final score. |
| `event_player_1_name` | String | Name of the primary event player. |
| `event_player_1_type` | String | Role of the primary event player. |
| `event_player_1_id` | Int64 | Player id of the primary event player. |
| `event_player_2_name` | String | Name of the secondary event player. |
| `event_player_2_type` | String | Role of the secondary event player. |
| `event_player_2_id` | Int64 | Player id of the secondary event player. |
| `event_player_3_name` | String | Name of the tertiary event player. |
| `event_player_3_type` | String | Role of the tertiary event player. |
| `event_player_3_id` | Int64 | Player ID of the tertiary event player. |
| `event_goalie_name` | String | Name of the goalie on the event. |
| `event_goalie_id` | Int64 | Player id of the goalie on the event. |
| `penalty_severity` | String | Severity of the penalty. |
| `penalty_minutes` | Int64 | Penalty minutes. |
| `strength_state` | String | Strength state (e.g. 5v5, 5v4). |
| `strength_code` | String | Strength state code (e.g., all, even, pp, pk). |
| `strength` | String | Strength label (Even, Power Play, Shorthanded). |
| `empty_net` | Int64 | Whether the net was empty. |
| `extra_attacker` | Boolean | Whether an extra attacker was on the ice. |
| `x` | Int64 | Raw x-coordinate of the event. |
| `y` | Int64 | Raw y-coordinate of the event. |
| `x_fixed` | Int64 | Normalized x coordinate (home shoots right). |
| `y_fixed` | Int64 | Normalized y coordinate (home shoots right). |
| `shot_distance` | Float64 | Distance of the shot from the net. |
| `shot_angle` | Float64 | Angle of the shot relative to the net. |
| `home_skaters` | Int64 | Number of home skaters on the ice. |
| `away_skaters` | Int64 | Number of away skaters on the ice. |
| `home_on_1` | String | Name of home skater 1 on the ice. |
| `home_on_2` | String | Name of home skater 2 on the ice. |
| `home_on_3` | String | Name of home skater 3 on the ice. |
| `home_on_4` | String | Name of home skater 4 on the ice. |
| `home_on_5` | String | Name of home skater 5 on the ice. |
| `home_on_6` | String | Name of home skater 6 on the ice. |
| `home_on_7` | String | Name of home skater 7 on the ice. |
| `away_on_1` | String | Name of away skater 1 on the ice. |
| `away_on_2` | String | Name of away skater 2 on the ice. |
| `away_on_3` | String | Name of away skater 3 on the ice. |
| `away_on_4` | String | Name of away skater 4 on the ice. |
| `away_on_5` | String | Name of away skater 5 on the ice. |
| `away_on_6` | String | Name of away skater 6 on the ice. |
| `away_on_7` | String | Name of away skater 7 on the ice. |
| `home_goalie` | String | Name of the home goalie on the ice. |
| `away_goalie` | String | Name of the away goalie on the ice. |
| `num_on` | Int64 | Number of players coming on (line change). |
| `players_on` | String | Names of players coming on. |
| `num_off` | Int64 | Number of players going off (line change). |
| `players_off` | String | Names of players going off. |
| `game_id` | Int64 | Unique game identifier. |
| `season` | String | Season year (echoed from arg). |
| `season_type` | String | Season type code (echoed from arg). |
| `home_abbr` | String | Home team abbreviation. |
| `away_abbr` | String | Away team abbreviation. |
| `event_idx` | Int64 | Sequential event index within the game. |
| `event_id` | Int64 | ESPN event id (echoed from arg). |
| `pptReplayUrl` | String | URL to the play replay, if available. |
| `away_goalie_in` | Int64 | Whether the away goalie is on the ice (1/0). |
| `home_goalie_in` | Int64 | Whether the home goalie is on the ice (1/0). |
| `reason` | String | Reason for the event (e.g. stoppage reason). |
| `secondaryReason` | String | Secondary reason for a stoppage. |
| `ids_on` | String | Player ids coming on. |
| `ids_off` | String | Player ids going off. |
| `home_on_1_id` | Int64 | Player id of home skater 1 on the ice. |
| `away_on_1_id` | Int64 | Player id of away skater 1 on the ice. |
| `home_on_2_id` | Int64 | Player id of home skater 2 on the ice. |
| `away_on_2_id` | Int64 | Player id of away skater 2 on the ice. |
| `home_on_3_id` | Int64 | Player id of home skater 3 on the ice. |
| `away_on_3_id` | Int64 | Player id of away skater 3 on the ice. |
| `home_on_4_id` | Int64 | Player id of home skater 4 on the ice. |
| `away_on_4_id` | Int64 | Player id of away skater 4 on the ice. |
| `home_on_5_id` | Int64 | Player id of home skater 5 on the ice. |
| `away_on_5_id` | Int64 | Player id of away skater 5 on the ice. |
| `home_on_6_id` | Int64 | Player id of home skater 6 on the ice. |
| `away_on_6_id` | Int64 | Player id of away skater 6 on the ice. |
| `home_on_7_id` | Int64 | Player id of home skater 7 on the ice. |
| `away_on_7_id` | Int64 | Player id of away skater 7 on the ice. |
| `home_goalie_id` | Int64 | Player ID of the home goalie on the ice. |
| `away_goalie_id` | Int64 | Player ID of the away goalie on the ice. |
| `xg` | Float64 | Expected goals value for the shot event. |
| `game_date` | String | Game date. |
| `event_zone` | String |  |
| `last_event_type` | String |  |
| `last_event_team` | String |  |
| `time_since_last` | Int64 |  |
| `last_x` | Int64 |  |
| `last_y` | Int64 |  |
| `last_event_zone` | String |  |
| `distance_from_last` | Float64 |  |
| `era_2011_2013` | Int64 |  |
| `era_2014_2018` | Int64 |  |
| `era_2019_2021` | Int64 |  |
| `era_2022_2024` | Int64 |  |
| `era_2025_on` | Int64 |  |
| `total_skaters_on` | Int64 |  |
| `event_team_advantage` | Int64 |  |
| `rebound` | Int64 |  |
| `rush` | Int64 |  |
| `cross_ice_event` | Int64 |  |
| `wrist_shot` | Int64 |  |
| `snap_shot` | Int64 |  |
| `slap_shot` | Int64 |  |
| `backhand` | Int64 |  |
| `wrap_around` | Int64 |  |
| `tip_in` | Int64 |  |
| `deflected` | Int64 |  |
| `poke` | Int64 |  |
| `batted` | Int64 |  |
| `between_legs` | Int64 |  |
| `cradle` | Int64 |  |
| `last_faceoff` | Int64 |  |
| `last_giveaway` | Int64 |  |
| `last_takeaway` | Int64 |  |
| `last_blocked_shot` | Int64 |  |
| `last_hit` | Int64 |  |
| `last_missed_shot` | Int64 |  |
| `last_shot` | Int64 |  |
| `last_stop` | Int64 |  |
| `last_penalty` | Int64 |  |
| `last_goal` | Int64 |  |

**Example**

```python
import polars as pl
from sportsdataverse.nhl.nhl_xg import prepare_xg_features
pbp = pl.read_parquet("tests/fixtures/nhl_player_impact/pbp_sample.parquet")
feat = prepare_xg_features(pbp)
print(feat.shape)
```
