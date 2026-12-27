---
title: "NHL — additional Python functions — Models and calculators: ImpactConfig–nhl_shooting"
sidebar_label: "Models and calculators: ImpactConfig–nhl_shooting"
sidebar_position: 8
description: "NHL — additional Python functions — Models and calculators: ImpactConfig–nhl_shooting — function reference in sdv-py, the SportsDataverse Python package."
---
# NHL — additional Python functions — Models and calculators: ImpactConfig–nhl_shooting

### ImpactConfig {#ImpactConfig}

`ImpactConfig(goals_per_win: 'float', replacement_ev_off: 'float', replacement_ev_def: 'float', league_xg_rate_ev: 'float', league_xg_rate_pp: 'float', league_xg_rate_pk: 'float', rapm_lambda_grid: 'list[float]' = <factory>, penalty_goal_weight: 'float' = 0.18, faceoff_goal_weight: 'float' = 0.02, rink_x_goal_line: 'float' = 89.0, danger_high: 'dict' = <factory>, danger_medium: 'dict' = <factory>, xg_booster_league: 'str' = 'nhl') -> None`

League-specific constants consumed by every player-impact engine function.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `goals_per_win` | `float` |  | goals-per-win denominator for GAR->WAR (NHL: fitted from team wins vs goal differential, see the note above `LEAGUE_CONSTANTS`; PWHL: seeded). |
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
a whole earns zero EV GAR; the PWHL's come from `tools/fit_pwhl_impact_rates.py`.

**Returns**

`((replacement_ev_off - league_xg_rate_ev) / 5, (league_xg_rate_ev - replacement_ev_def) / 5)`; both negative for a below-average replacement unit.

**Example**

```python
from sportsdataverse.nhl.nhl_player_impact_constants import get_constants
off, dfn = get_constants("nhl").replacement_rapm()  # (-0.038, -0.018)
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
| `distance_to_net` | Float64 | Straight-line distance in feet from the shot location to the goal, computed from the absolute x_fixed and y coordinates against the league's goal-line x-coordinate. |
| `shot_danger` | String | Shot-quality bucket, "high", "medium" or "low". It is assigned by checking distance_to_net and shot_angle against the league's high- and medium-danger distance and angle limits, and anything outside both bands is "low". |

**Example**

```python
import polars as pl
from sportsdataverse.nhl.nhl_xg import add_shot_geometry
out = add_shot_geometry(pl.DataFrame({"x_fixed": [80], "y": [0]}))
```

### adjust_rate_opponent {#adjust_rate_opponent}

`adjust_rate_opponent(game_rates: 'pl.DataFrame', *, for_col: 'str', against_col: 'str', hfa: 'float', avg: 'float', shrink_k: 'float', max_iter: 'int' = 5000, tol: 'float' = 0.0001) -> 'pl.DataFrame'`

Opponent-adjust a per-game for/against rate by iterative fixed-point, then shrink.

League-agnostic: every constant (`hfa`, `avg`, `shrink_k`) is passed
in -- no NHL/PWHL number is hard-coded here. This is the flagged T7.2
"rate-iterative + shrinkage" shared-solver candidate (the hockey
counterpart of the NFL/CFB per-play ridge); `for_col`/`against_col`
are symmetric (offense sees opponent defense). Each pass moves half way to
the new estimate, so the ratings settle from a season's first game on.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_rates` | `DataFrame` |  | one row per (team, opponent, game) with columns `season`, `team`, `opp_team`, `is_home`, `neutral_site`, and the two numeric rate columns named by `for_col`/`against_col`. |
| `for_col` | `str` |  | name of the team's own-side rate column (e.g. `"xgf"`). |
| `against_col` | `str` |  | name of the team's against-side rate column (e.g. `"xga"`). |
| `hfa` | `float` |  | home-ice edge added to the home side / subtracted from the away side. |
| `avg` | `float` |  | league mean rate to adjust and shrink toward. The ratings are centered on it, not on the mean of `game_rates`, within each group of teams that games tie together. |
| `shrink_k` | `float` |  | games-played prior strength for the post-convergence shrink. |
| `max_iter` | `int` | `5000` | maximum fixed-point passes. A full season takes about 15, the first week up to about 1,300. |
| `tol` | `float` | `0.0001` | stop once a full pass would move no rating by more than this. |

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
| `series_letter` | String | Letter identifying the playoff series the game belongs to, such as G. |
| `playoff_round` | Int64 | Playoff round identifier. |
| `series_game_number` | Int64 | Number of the game within its playoff series, starting at 1. |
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
| `scoring` | Boolean | Whether scoring data is available. |
| `penalties` | Boolean | Penalty count. |
| `scratches` | Boolean | Whether scratches data is available. |
| `linescore` | Boolean | Whether linescore data is available. |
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
value in the interval, or the carried one, or the one goalie the chart has on that side).
No goalie the game's events name stays in `home_ids`/`away_ids`. The NHL play-by-play's own
line-change rows (`event_type` `CHANGE`) are not read as events.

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
from sportsdataverse.nhl.nhl_rapm import build_stints
from sportsdataverse.nhl.nhl_xg import nhl_xg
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

### load_shot_quality_models {#load_shot_quality_models}

`load_shot_quality_models(model_dir: 'str | Path | None' = None) -> 'dict'`

Load the shot-quality boosters and the penalty-shot constant.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `model_dir` | `str \| Path \| None` | `None` | a directory holding the model files; `None` reads the `nhl_xg_models` release through the same checked cache as `ensure_xg_models`, against this model's own manifest, `xg_v2_meta.json`. |

**Returns**

`("goal" | "outcome" | "on_goal", "early" | "recent")` to its `xgboost.Booster`, and `"ps"` to the chance a penalty shot scores.

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | The release does not carry these models. |
| `AssetFetchError` | The models could not be fetched and none are cached, or a file is not the one the manifest names (another process may be refreshing the cache). |

**Example**

```python
from sportsdataverse.nhl import load_shot_quality_models
models = load_shot_quality_models("tests/fixtures/nhl_player_impact/xg_v2_models")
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

### nhl_arena_adjusted_shots {#nhl_arena_adjusted_shots}

`nhl_arena_adjusted_shots(pbp: 'pl.DataFrame', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Shot distance and location with each arena's recording habit taken out.

The method is the one Schuckers and Curro proposed: the distances recorded in a team's home games are matched,
quantile by quantile, to those in the same team's road games, and the shot is moved along its own line to the net.
Each season is fitted on its own, and every rink's change is shrunk by the share of the spread between rinks that
chance explains, so a season whose rinks agree is left almost alone. Pass whole seasons: a rink with fewer than
500 offensive-zone shots, or a team with fewer on the road, isn't changed.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | `load_nhl_pbp_full()` plays, one or more whole seasons. |
| `return_as_pandas` | `bool` | `False` | Return pandas instead of polars. |

**Returns**

one row per unblocked shot with a location. `distance` is as recorded, in feet from the middle of the goal line; the `arena_adjusted_*` columns are corrected. `arena_adjusted_x` and `arena_adjusted_y` are on the rink as `x_fixed` and `y_fixed` are, and the `_abs` ones drop the sign. Shots from outside the offensive zone, or from behind the goal line, keep their location, and so do all shots of the 2020 playoffs, which were played in two rinks. Other neutral-site games count as home games. No shot is moved past the boards.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | The league's id for the game. |
| `event_id` | Int64 | Event id, unique within a game. |
| `distance` | Float64 | Feet from the net as recorded. |
| `arena_adjusted_distance` | Float64 | Feet from the net with the arena's recording habit taken out. |
| `arena_adjusted_x` | Float64 | x of the corrected spot, on the same line to the net and in the same direction as x_fixed. |
| `arena_adjusted_y` | Float64 | y of the corrected spot, on the same line to the net as recorded. |
| `arena_adjusted_x_abs` | Float64 | arena_adjusted_x without its sign. |
| `arena_adjusted_y_abs` | Float64 | arena_adjusted_y without its sign. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `pbp` lacks a column this needs. |

**Example**

```python
import polars as pl
from sportsdataverse.nhl import load_nhl_pbp_full, nhl_arena_adjusted_shots
shots = nhl_arena_adjusted_shots(load_nhl_pbp_full([2012]))

# Pipeline next step (one line)

shots.with_columns(moved=pl.col("arena_adjusted_distance") - pl.col("distance")).describe()
```

### nhl_deserve_to_win {#nhl_deserve_to_win}

`nhl_deserve_to_win(shots: 'pl.DataFrame', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

How often each team would win a game if its shots were taken again, by exact calculation.

Each flurry scores at most once, with the chance that any of its shots goes in. A team's goals are
the sum of those independent yes/no draws, so the score distribution is computed exactly instead
of simulated. `home_deserve_to_win` is the chance of leading after regulation plus half the
chance of a tie. Only regulation shots at a goalie count: empty-net and overtime shots
depend on the score, not the other way round.

It describes the shots, not the future: over 2025-26 and 2026-27 to date, the team above 50% won
about 57% of games, and a side at 84% won about 68%, because goaltending and trailing teams'
extra shots are not in it.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `shots` | `DataFrame` |  | `nhl_shot_value` output, whole games. |
| `return_as_pandas` | `bool` | `False` | return a pandas DataFrame instead of polars. |

**Returns**

one row per game with a shot, in the order the games appear.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | The league's id for the game. |
| `home_abbr` | String | The home team, abbreviated. |
| `away_abbr` | String | The away team, abbreviated. |
| `home_xg` | Float64 | Home team's expected goals in regulation, empty-net shots left out. |
| `away_xg` | Float64 | Away team's expected goals in regulation, empty-net shots left out. |
| `home_flurry_adjusted_xg` | Float64 | Home team's flurry-adjusted expected goals on the same shots. |
| `away_flurry_adjusted_xg` | Float64 | Away team's flurry-adjusted expected goals on the same shots. |
| `home_goals` | Int64 | Goals the home team scored outside the shootout. |
| `away_goals` | Int64 | Goals the away team scored outside the shootout. |
| `home_win_prob` | Float64 | Chance the home team outscores the other when every flurry is played out once. |
| `tie_prob` | Float64 | Chance the teams score the same number. |
| `away_win_prob` | Float64 | Chance the away team outscores the other when every flurry is played out once. |
| `home_deserve_to_win` | Float64 | home_win_prob plus half of tie_prob. |

**Example**

```python
from sportsdataverse.nhl import load_nhl_pbp_full, nhl_deserve_to_win, nhl_shot_value
games = nhl_deserve_to_win(nhl_shot_value(load_nhl_pbp_full([2026]), xg_scored=True))
games.sort("home_deserve_to_win").head()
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
| `primary_assists` | Int64 | Count of goals in the play-by-play input on which the player was credited as the first (primary) assister. |
| `secondary_assists` | Int64 | Count of goals in the play-by-play input on which the player was credited as the second (secondary) assister. |
| `x_primary_assists` | Float64 | Expected primary assists. This is the sum, over the player's primary assists, of each goal's relative danger: the goal's modeled xG divided by the mean xG of all goals in the input. Values above the primary-assist count mean the setups were higher-danger than average. |
| `x_secondary_assists` | Float64 | Expected secondary assists. This is the sum, over the player's secondary assists, of each goal's relative danger: the goal's modeled xG divided by the mean xG of all goals in the input. |
| `assists_above_expected` | Float64 | Actual assists (primary plus secondary) minus expected assists (x_primary plus x_secondary). Positive values mean the player's assisted goals were lower-danger than average. |
| `primary_share` | Float64 | Fraction of the player's assists that were primary, computed as primary_assists / (primary_assists + secondary_assists), on a 0-1 scale. |

**Example**

```python
from sportsdataverse.nhl.nhl_expected_assists import nhl_expected_assists

out = nhl_expected_assists(pbp)

# PWHL

out_pwhl = nhl_expected_assists(pwhl_pbp, league="pwhl")
```

### nhl_goalie_games {#nhl_goalie_games}

`nhl_goalie_games(pbp: 'pl.DataFrame', shots: 'pl.DataFrame', *, shifts: 'pl.DataFrame | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

One row per goalie, game and situation: time in goal, shots and expected goals faced, goals saved.

`situation` is read from the goalie's side: `5v4` means their own team has the power play. Shots into an
empty net belong to nobody, and neither does a shot the plays name no goalie for.

Every column of `nhl_shot_value_summary` counts what the goalie faced, by danger and by what came next.
`goals_saved_above_expected` is `xg` less `goals`, unadjusted; `nhl_goalie_gsax` rates goalies from it.
A goal whose shot has no `xg` is in `goals` but not in that difference.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | the `load_nhl_pbp_full`-shaped frame `shots` came from, line changes included. |
| `shots` | `DataFrame` |  | `nhl_shot_value` output for the same games. |
| `shifts` | `DataFrame \| None` | `None` | line changes for plays that carry none, as in `nhl_skater_games`. |
| `return_as_pandas` | `bool` | `False` | return a pandas DataFrame instead of polars. |

**Returns**

one row per goalie, game and situation played, plus `all`. `started` marks the goalie in net when the game began. Games without line changes are absent.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season as its two years, 20252026 for 2025-26. |
| `game_id` | Int64 | The league's id for the game. |
| `player_id` | Int64 | Player id of the goalie. |
| `team_abbr` | String | The goalie's team. |
| `opponent_abbr` | String | The other team. |
| `is_home` | Boolean | True for the home team. |
| `started` | Boolean | True for the goalie who was in goal first for the team. |
| `situation` | String | all, 5v5, 5v4 (own power play), 4v5 (own penalty kill) or other (any other strength, or an empty net). |
| `ice_time` | Int64 | Seconds in goal. |
| `goals_saved_above_expected` | Float64 | Expected goals faced less goals allowed. |
| `saves` | Int64 | Shots on goal faced less goals allowed. |
| `shot_attempts` | Int64 | Faced in goal: shot attempts, blocked ones included. |
| `unblocked_attempts` | Int64 | Faced in goal: unblocked attempts: shots on goal, misses and goals. |
| `shots_on_goal` | Int64 | Faced in goal: shots on goal, goals included. |
| `goals` | Int64 | Faced in goal: goals. |
| `xg` | Float64 | Faced in goal: expected goals. |
| `flurry_adjusted_xg` | Float64 | Faced in goal: expected goals with each shot of a flurry counted only as far as the earlier ones had not scored. |
| `score_venue_adjusted_xg` | Float64 | Faced in goal: expected goals weighted for the score and venue at 5v5. |
| `flurry_score_venue_adjusted_xg` | Float64 | Faced in goal: flurry-adjusted expected goals weighted for the score and venue at 5v5. |
| `score_venue_adjusted_attempts` | Float64 | Faced in goal: shot attempts weighted for the score and venue at 5v5. |
| `score_venue_adjusted_unblocked` | Float64 | Faced in goal: unblocked attempts weighted for the score and venue at 5v5. |
| `rebound_shots` | Int64 | Faced in goal: unblocked shots that were rebounds. |
| `rebound_goals` | Int64 | Faced in goal: goals scored on rebounds. |
| `rebound_xg` | Float64 | Faced in goal: expected goals of the rebound shots. |
| `rebound_xg_generated` | Float64 | Faced in goal: expected goals of the rebounds the shots really left. |
| `low_danger_shots` | Int64 | Faced in goal: unblocked shots with an xg under 0.08. |
| `low_danger_xg` | Float64 | Faced in goal: expected goals of the low-danger shots. |
| `low_danger_goals` | Int64 | Faced in goal: goals on low-danger shots. |
| `medium_danger_shots` | Int64 | Faced in goal: unblocked shots with an xg from 0.08 up to 0.20. |
| `medium_danger_xg` | Float64 | Faced in goal: expected goals of the medium-danger shots. |
| `medium_danger_goals` | Int64 | Faced in goal: goals on medium-danger shots. |
| `high_danger_shots` | Int64 | Faced in goal: unblocked shots with an xg of 0.20 and over. |
| `high_danger_xg` | Float64 | Faced in goal: expected goals of the high-danger shots. |
| `high_danger_goals` | Int64 | Faced in goal: goals on high-danger shots. |
| `rebounds_generated` | Int64 | Faced in goal: shots the same team followed with a rebound shot. |
| `shots_frozen` | Int64 | Faced in goal: shots the goalie covered within three seconds. |
| `shots_play_stopped` | Int64 | Faced in goal: shots followed by another whistle within three seconds. |
| `shots_continued_in_zone` | Int64 | Faced in goal: shots after which play went on in the attacking zone. |
| `shots_continued_out_of_zone` | Int64 | Faced in goal: shots after which play went on outside the attacking zone. |
| `x_rebound` | Float64 | Faced in goal: expected rebounds generated. Null when the plays were scored by nhl_xg. |
| `x_frozen` | Float64 | Faced in goal: expected shots covered by the goalie. Null when the plays were scored by nhl_xg. |
| `x_stopped` | Float64 | Faced in goal: expected other whistles. Null when the plays were scored by nhl_xg. |
| `x_in_zone` | Float64 | Faced in goal: expected shots after which play goes on in the attacking zone. Null when the plays were scored by nhl_xg. |
| `x_out_of_zone` | Float64 | Faced in goal: expected shots after which play goes on outside it. Null when the plays were scored by nhl_xg. |
| `x_on_goal` | Float64 | Faced in goal: expected shots on goal. Null when the plays were scored by nhl_xg. |
| `created_xg` | Float64 | Faced in goal: expected goals made: shots that were not rebounds, plus the expected goals of the rebounds expected from every shot. Null when the plays were scored by nhl_xg. |
| `score_venue_adjusted_created_xg` | Float64 | Faced in goal: created_xg weighted for the score and venue at 5v5. Null when the plays were scored by nhl_xg. |
| `flurry_score_venue_adjusted_created_xg` | Float64 | Faced in goal: created_xg adjusted for flurries and weighted for the score and venue at 5v5. Null when the plays were scored by nhl_xg. |
| `penalties_taken` | Int64 | Penalties the goalie took. |
| `penalty_minutes` | Int64 | Penalty minutes of the goalie's own penalties. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `pbp` or `shifts` lacks a column the calculation needs. |

**Example**

```python
import polars as pl
from sportsdataverse.nhl import load_nhl_pbp_full, nhl_goalie_games, nhl_shot_value
pbp = load_nhl_pbp_full([2026])
goalies = nhl_goalie_games(pbp, nhl_shot_value(pbp, xg_scored=True))

# Goals saved above expected this season

whole = goalies.filter(pl.col("situation") == "all")
whole.group_by("player_id").agg(pl.col("goals_saved_above_expected").sum()).sort("goals_saved_above_expected")
```

### nhl_goalie_gsax {#nhl_goalie_gsax}

`nhl_goalie_gsax(pbp: 'pl.DataFrame', shifts: 'pl.DataFrame', *, model_dir: 'str | None' = None, league: 'str' = 'nhl', xg_scored: 'bool' = False, xg_model: 'str | None' = None, players: 'pl.DataFrame | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Per-goalie goals-saved-above-expected (GSAx) for the games in `pbp`.

Scores the unblocked shots with the model `xg_model` names, attributes each shot to the defending
goalie (`_attribute_goalie`), and aggregates `xga = sum(xg)`, `ga =
count(goals)`, `gsax = xga - ga`. `gsax_per_60` uses an on-ice-seconds proxy
derived from the pbp event span each goalie is credited on (see
`_toi_seconds_by_goalie`) -- `shifts` is accepted for interface parity with the
rest of the player-impact spine but is not currently required for TOI.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | a `load_nhl_pbp_full`-shaped frame. An `xg` it carries is replaced by the scores of `xg_model` (the NHL's default is not the model of the published `xg`); `xg_scored=True` keeps it. |
| `shifts` | `DataFrame` |  | a `load_nhl_shifts`-shaped frame (currently unused; accepted for interface parity -- see the module docstring). |
| `model_dir` | `str \| None` | `None` | local models for the scorer `xg_model` names. |
| `league` | `str` | `'nhl'` | `"nhl"` or `"pwhl"`. |
| `xg_scored` | `bool` | `False` | `pbp` already carries the shot `xg` to use (the PWHL adapter scores HockeyTech shots with its own model), so skip the `nhl_xg` re-score. |
| `xg_model` | `str \| None` | `None` | `"v1"` scores with `nhl_xg`; `"v2"` (NHL only) with `nhl_shot_quality`. `None` is `"v2"` for the NHL and `"v1"` for the PWHL. With `xg_scored=True` it names the model the `xg` came from, and `None` reads it off `pbp`: `"v2"` when `nhl_shot_quality` scored it. |
| `players` | `DataFrame \| None` | `None` | `load_nhl_rosters`-shaped, for the `"v2"` model: shooters' positions and shooting sides. |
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
gsax = nhl_goalie_gsax(pbp, pl.DataFrame(), model_dir="tests/fixtures/nhl_player_impact/xg_v2_models")
print(gsax.sort("gsax", descending=True))

# Pipeline next step

gsax.filter(pl.col("shots") >= 10).sort("gsax_per_60", descending=True).head()
```

### nhl_line_games {#nhl_line_games}

`nhl_line_games(pbp: 'pl.DataFrame', shots: 'pl.DataFrame', positions: 'pl.DataFrame', *, shifts: 'pl.DataFrame | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Forward trios and defence pairs at 5v5: ice time together, and shots for and against, per game.

A line is exactly three forwards (or two defencemen) on the ice together with both teams at five
skaters and both goalies in; seconds with four forwards and one defenceman belong to no line. Sum
over `game_id` for a season. `nhl_unit_ratings(players=...)` rates the same lines from their players'
ratings; these are the plain totals.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | the `load_nhl_pbp_full`-shaped frame `shots` came from, line changes included. |
| `shots` | `DataFrame` |  | `nhl_shot_value` output for the same games. |
| `positions` | `DataFrame` |  | a frame with `player_id` and `position` or `position_code` (`"D"`, `"LD"` or `"RD"` for defencemen). A skater it leaves out is placed by who they played with, with a warning that names them. |
| `shifts` | `DataFrame \| None` | `None` | line changes for plays that carry none, as in `nhl_skater_games`. |
| `return_as_pandas` | `bool` | `False` | return a pandas DataFrame instead of polars. |

**Returns**

one row per line and game, most ice time first. `unit_ids` is the players' ids in ascending order joined by `-`; `line_type` is `line` or `pair`. `ice_time_rank` is 1 for the team's most used line (or pair) of the game. Every line that shared a second has a row; MoneyPuck counts and ranks only those with about 15 seconds, so filter `ice_time >= 15` first to compare with its lines. `on_for_*` / `on_against_*` hold every column of `nhl_shot_value_summary` plus each side's hits, takeaways, giveaways, faceoffs won, blocks and penalties while the line was on. `on_against_penalties_taken` runs about 10% low for trios: on a delayed call the line's team often has a sixth skater on for its goalie, and four forwards are no line.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season as its two years, 20252026 for 2025-26. |
| `game_id` | Int64 | The league's id for the game. |
| `team_abbr` | String | The line's team. |
| `opponent_abbr` | String | The other team. |
| `is_home` | Boolean | True for the home team. |
| `line_type` | String | line for three forwards, pair for two defenders. |
| `unit_ids` | String | The players' ids in ascending order, joined by a hyphen. |
| `ice_time` | Int64 | Seconds the line spent on the ice together at 5v5. |
| `ice_time_rank` | Int64 | Rank of the line's ice time among its team's lines (or pairs) of the game, 1 for the most. |
| `on_for_shot_attempts` | Int64 | Line on the ice, its team: shot attempts, blocked ones included. |
| `on_for_unblocked_attempts` | Int64 | Line on the ice, its team: unblocked attempts: shots on goal, misses and goals. |
| `on_for_shots_on_goal` | Int64 | Line on the ice, its team: shots on goal, goals included. |
| `on_for_goals` | Int64 | Line on the ice, its team: goals. |
| `on_for_xg` | Float64 | Line on the ice, its team: expected goals. |
| `on_for_flurry_adjusted_xg` | Float64 | Line on the ice, its team: expected goals with each shot of a flurry counted only as far as the earlier ones had not scored. |
| `on_for_score_venue_adjusted_xg` | Float64 | Line on the ice, its team: expected goals weighted for the score and venue at 5v5. |
| `on_for_flurry_score_venue_adjusted_xg` | Float64 | Line on the ice, its team: flurry-adjusted expected goals weighted for the score and venue at 5v5. |
| `on_for_score_venue_adjusted_attempts` | Float64 | Line on the ice, its team: shot attempts weighted for the score and venue at 5v5. |
| `on_for_score_venue_adjusted_unblocked` | Float64 | Line on the ice, its team: unblocked attempts weighted for the score and venue at 5v5. |
| `on_for_rebound_shots` | Int64 | Line on the ice, its team: unblocked shots that were rebounds. |
| `on_for_rebound_goals` | Int64 | Line on the ice, its team: goals scored on rebounds. |
| `on_for_rebound_xg` | Float64 | Line on the ice, its team: expected goals of the rebound shots. |
| `on_for_rebound_xg_generated` | Float64 | Line on the ice, its team: expected goals of the rebounds the shots really left. |
| `on_for_low_danger_shots` | Int64 | Line on the ice, its team: unblocked shots with an xg under 0.08. |
| `on_for_low_danger_xg` | Float64 | Line on the ice, its team: expected goals of the low-danger shots. |
| `on_for_low_danger_goals` | Int64 | Line on the ice, its team: goals on low-danger shots. |
| `on_for_medium_danger_shots` | Int64 | Line on the ice, its team: unblocked shots with an xg from 0.08 up to 0.20. |
| `on_for_medium_danger_xg` | Float64 | Line on the ice, its team: expected goals of the medium-danger shots. |
| `on_for_medium_danger_goals` | Int64 | Line on the ice, its team: goals on medium-danger shots. |
| `on_for_high_danger_shots` | Int64 | Line on the ice, its team: unblocked shots with an xg of 0.20 and over. |
| `on_for_high_danger_xg` | Float64 | Line on the ice, its team: expected goals of the high-danger shots. |
| `on_for_high_danger_goals` | Int64 | Line on the ice, its team: goals on high-danger shots. |
| `on_for_rebounds_generated` | Int64 | Line on the ice, its team: shots the same team followed with a rebound shot. |
| `on_for_shots_frozen` | Int64 | Line on the ice, its team: shots the goalie covered within three seconds. |
| `on_for_shots_play_stopped` | Int64 | Line on the ice, its team: shots followed by another whistle within three seconds. |
| `on_for_shots_continued_in_zone` | Int64 | Line on the ice, its team: shots after which play went on in the attacking zone. |
| `on_for_shots_continued_out_of_zone` | Int64 | Line on the ice, its team: shots after which play went on outside the attacking zone. |
| `on_for_x_rebound` | Float64 | Line on the ice, its team: expected rebounds generated. Null when the plays were scored by nhl_xg. |
| `on_for_x_frozen` | Float64 | Line on the ice, its team: expected shots covered by the goalie. Null when the plays were scored by nhl_xg. |
| `on_for_x_stopped` | Float64 | Line on the ice, its team: expected other whistles. Null when the plays were scored by nhl_xg. |
| `on_for_x_in_zone` | Float64 | Line on the ice, its team: expected shots after which play goes on in the attacking zone. Null when the plays were scored by nhl_xg. |
| `on_for_x_out_of_zone` | Float64 | Line on the ice, its team: expected shots after which play goes on outside it. Null when the plays were scored by nhl_xg. |
| `on_for_x_on_goal` | Float64 | Line on the ice, its team: expected shots on goal. Null when the plays were scored by nhl_xg. |
| `on_for_created_xg` | Float64 | Line on the ice, its team: expected goals made: shots that were not rebounds, plus the expected goals of the rebounds expected from every shot. Null when the plays were scored by nhl_xg. |
| `on_for_score_venue_adjusted_created_xg` | Float64 | Line on the ice, its team: created_xg weighted for the score and venue at 5v5. Null when the plays were scored by nhl_xg. |
| `on_for_flurry_score_venue_adjusted_created_xg` | Float64 | Line on the ice, its team: created_xg adjusted for flurries and weighted for the score and venue at 5v5. Null when the plays were scored by nhl_xg. |
| `on_against_shot_attempts` | Int64 | Line on the ice, the other team: shot attempts, blocked ones included. |
| `on_against_unblocked_attempts` | Int64 | Line on the ice, the other team: unblocked attempts: shots on goal, misses and goals. |
| `on_against_shots_on_goal` | Int64 | Line on the ice, the other team: shots on goal, goals included. |
| `on_against_goals` | Int64 | Line on the ice, the other team: goals. |
| `on_against_xg` | Float64 | Line on the ice, the other team: expected goals. |
| `on_against_flurry_adjusted_xg` | Float64 | Line on the ice, the other team: expected goals with each shot of a flurry counted only as far as the earlier ones had not scored. |
| `on_against_score_venue_adjusted_xg` | Float64 | Line on the ice, the other team: expected goals weighted for the score and venue at 5v5. |
| `on_against_flurry_score_venue_adjusted_xg` | Float64 | Line on the ice, the other team: flurry-adjusted expected goals weighted for the score and venue at 5v5. |
| `on_against_score_venue_adjusted_attempts` | Float64 | Line on the ice, the other team: shot attempts weighted for the score and venue at 5v5. |
| `on_against_score_venue_adjusted_unblocked` | Float64 | Line on the ice, the other team: unblocked attempts weighted for the score and venue at 5v5. |
| `on_against_rebound_shots` | Int64 | Line on the ice, the other team: unblocked shots that were rebounds. |
| `on_against_rebound_goals` | Int64 | Line on the ice, the other team: goals scored on rebounds. |
| `on_against_rebound_xg` | Float64 | Line on the ice, the other team: expected goals of the rebound shots. |
| `on_against_rebound_xg_generated` | Float64 | Line on the ice, the other team: expected goals of the rebounds the shots really left. |
| `on_against_low_danger_shots` | Int64 | Line on the ice, the other team: unblocked shots with an xg under 0.08. |
| `on_against_low_danger_xg` | Float64 | Line on the ice, the other team: expected goals of the low-danger shots. |
| `on_against_low_danger_goals` | Int64 | Line on the ice, the other team: goals on low-danger shots. |
| `on_against_medium_danger_shots` | Int64 | Line on the ice, the other team: unblocked shots with an xg from 0.08 up to 0.20. |
| `on_against_medium_danger_xg` | Float64 | Line on the ice, the other team: expected goals of the medium-danger shots. |
| `on_against_medium_danger_goals` | Int64 | Line on the ice, the other team: goals on medium-danger shots. |
| `on_against_high_danger_shots` | Int64 | Line on the ice, the other team: unblocked shots with an xg of 0.20 and over. |
| `on_against_high_danger_xg` | Float64 | Line on the ice, the other team: expected goals of the high-danger shots. |
| `on_against_high_danger_goals` | Int64 | Line on the ice, the other team: goals on high-danger shots. |
| `on_against_rebounds_generated` | Int64 | Line on the ice, the other team: shots the same team followed with a rebound shot. |
| `on_against_shots_frozen` | Int64 | Line on the ice, the other team: shots the goalie covered within three seconds. |
| `on_against_shots_play_stopped` | Int64 | Line on the ice, the other team: shots followed by another whistle within three seconds. |
| `on_against_shots_continued_in_zone` | Int64 | Line on the ice, the other team: shots after which play went on in the attacking zone. |
| `on_against_shots_continued_out_of_zone` | Int64 | Line on the ice, the other team: shots after which play went on outside the attacking zone. |
| `on_against_x_rebound` | Float64 | Line on the ice, the other team: expected rebounds generated. Null when the plays were scored by nhl_xg. |
| `on_against_x_frozen` | Float64 | Line on the ice, the other team: expected shots covered by the goalie. Null when the plays were scored by nhl_xg. |
| `on_against_x_stopped` | Float64 | Line on the ice, the other team: expected other whistles. Null when the plays were scored by nhl_xg. |
| `on_against_x_in_zone` | Float64 | Line on the ice, the other team: expected shots after which play goes on in the attacking zone. Null when the plays were scored by nhl_xg. |
| `on_against_x_out_of_zone` | Float64 | Line on the ice, the other team: expected shots after which play goes on outside it. Null when the plays were scored by nhl_xg. |
| `on_against_x_on_goal` | Float64 | Line on the ice, the other team: expected shots on goal. Null when the plays were scored by nhl_xg. |
| `on_against_created_xg` | Float64 | Line on the ice, the other team: expected goals made: shots that were not rebounds, plus the expected goals of the rebounds expected from every shot. Null when the plays were scored by nhl_xg. |
| `on_against_score_venue_adjusted_created_xg` | Float64 | Line on the ice, the other team: created_xg weighted for the score and venue at 5v5. Null when the plays were scored by nhl_xg. |
| `on_against_flurry_score_venue_adjusted_created_xg` | Float64 | Line on the ice, the other team: created_xg adjusted for flurries and weighted for the score and venue at 5v5. Null when the plays were scored by nhl_xg. |
| `on_for_hits` | Int64 | Line on the ice, its team: hits given. |
| `on_for_takeaways` | Int64 | Line on the ice, its team: takeaways. |
| `on_for_giveaways` | Int64 | Line on the ice, its team: giveaways. |
| `on_for_defensive_zone_giveaways` | Int64 | Line on the ice, its team: giveaways in their own zone. |
| `on_for_faceoffs_won` | Int64 | Line on the ice, its team: faceoffs won. |
| `on_for_blocks` | Int64 | Line on the ice, its team: shots blocked, a teammate's own shot left out. |
| `on_for_penalties_taken` | Int64 | Line on the ice, its team: penalties taken. |
| `on_for_penalty_minutes` | Int64 | Line on the ice, its team: minutes of the penalties taken. |
| `on_against_hits` | Int64 | Line on the ice, the other team: hits given. |
| `on_against_takeaways` | Int64 | Line on the ice, the other team: takeaways. |
| `on_against_giveaways` | Int64 | Line on the ice, the other team: giveaways. |
| `on_against_defensive_zone_giveaways` | Int64 | Line on the ice, the other team: giveaways in their own zone. |
| `on_against_faceoffs_won` | Int64 | Line on the ice, the other team: faceoffs won. |
| `on_against_blocks` | Int64 | Line on the ice, the other team: shots blocked, a teammate's own shot left out. |
| `on_against_penalties_taken` | Int64 | Line on the ice, the other team: penalties taken. About 10% low for forward trios, which often share the ice with a sixth skater on a delayed call. |
| `on_against_penalty_minutes` | Int64 | Line on the ice, the other team: minutes of the penalties taken. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `pbp` or `shifts` lacks a column the calculation needs. |

**Example**

```python
import polars as pl
from sportsdataverse.nhl import load_nhl_pbp_full, load_nhl_rosters, nhl_line_games, nhl_shot_value
pbp = load_nhl_pbp_full([2026])
lines = nhl_line_games(pbp, nhl_shot_value(pbp, xg_scored=True), load_nhl_rosters([2026]))
lines.group_by("unit_ids").agg(pl.col("ice_time").sum()).sort("ice_time").tail()
```

### nhl_shooting_talent {#nhl_shooting_talent}

`nhl_shooting_talent(shots: 'pl.DataFrame', positions: 'pl.DataFrame | None' = None, *, priors: 'dict[str, tuple[float, float]] | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Each shooter's finishing talent: goals per expected goal, shrunk to their position's average.

Goals are treated as Poisson with mean `talent * xg` and talent as Gamma around the position
average, so `talent = (goals + k) / (xg + k / mean)`. `k` is how many expected goals of evidence
the average is worth (62 for forwards, 109 for defencemen): a season is a fraction of that, so
one hot year moves the number little. Checked on seasons it had not seen, a forward's own talent predicted their
goals better than the average forward's did in 2023-24 and 2024-25 and about as well in 2025-26. A defenceman's
never did, so read theirs as the average.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `shots` | `DataFrame` |  | `nhl_shot_value` output, ideally several seasons. Empty-net shots are left out. |
| `positions` | `DataFrame \| None` | `None` | a frame with `player_id` and `position`, or `position_code` as `load_nhl_rosters` names it (`"D"`, `"LD"` or `"RD"` for defencemen; goalies are dropped; anyone else, or everyone when `None`, uses the forward average). |
| `priors` | `dict[str, tuple[float, float]] \| None` | `None` | `{"F": (k, mean), "D": (k, mean)}` to use instead of the fitted NHL ones. |
| `return_as_pandas` | `bool` | `False` | return a pandas DataFrame instead of polars. |

**Returns**

one row per shooter, best talent first. `talent_adjusted_xg` is `xg * talent`.

| col_name | type | description |
|---|---|---|
| `shooter_id` | Int64 | Player id of the shooter. |
| `position_group` | String | F for forwards, D for defenders; F when no positions are given. |
| `unblocked_attempts` | Int64 | Unblocked attempts at a goalie. |
| `goals` | Int64 | Goals on those attempts. |
| `xg` | Float64 | Expected goals of those attempts. |
| `goals_above_expected` | Float64 | goals minus xg. |
| `talent` | Float64 | Goals per expected goal, shrunk toward the average of the position group; 1.1 scores 10% more than expected. |
| `talent_se` | Float64 | Standard deviation of the talent estimate. |
| `talent_adjusted_xg` | Float64 | xg times talent. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `positions` lacks a column the calculation needs. |

**Example**

```python
from sportsdataverse.nhl import load_nhl_pbp_full, nhl_shooting_talent, nhl_shot_value
shots = nhl_shot_value(load_nhl_pbp_full([2024, 2025, 2026]), xg_scored=True)
nhl_shooting_talent(shots).head(10)
```
