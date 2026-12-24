---
title: "NHL — additional Python functions — Models and calculators: nhl_team–weighted_ridge"
sidebar_label: "Models and calculators: nhl_team–weighted_ridge"
sidebar_position: 9
description: "NHL — additional Python functions — Models and calculators: nhl_team–weighted_ridge — function reference in sdv-py, the SportsDataverse Python package."
---
# NHL — additional Python functions — Models and calculators: nhl_team–weighted_ridge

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
| `unit_ids` | String | Player ids of the skaters in the unit, sorted ascending and joined with hyphens in "id-id-id" form; three ids for forward lines, two for defense pairs. |
| `unit_players` | String | Identifier string for the unit's skaters. It is currently built the same way as unit_ids, as sorted player ids joined with hyphens, not player names. |
| `toi_minutes` | Float64 | Time on ice in minutes. |
| `on_ice_xgf` | Float64 | Expected goals for while the unit was on ice together. Each stint's xG is split evenly across every same-size skater combination on the ice in that stint. |
| `on_ice_xga` | Float64 | Expected goals against while the unit was on ice together. Each stint's xG is split evenly across every same-size skater combination on the ice in that stint. |
| `on_ice_xgf_pct` | Float64 | Share of on-ice expected goals in the unit's favor, as a 0-1 fraction: on_ice_xgf / (on_ice_xgf + on_ice_xga). It is 0.5 when both are zero. |
| `summed_rapm` | Float64 | Sum of the unit members' individual xG-based RAPM ratings, which are per 60 minutes and combine offense and defense. Players without a rating count as 0. |
| `unit_value` | Float64 | Shrinkage-blended unit rating that weights summed_rapm by toi_minutes / (toi_minutes + K) and the team's mean summed_rapm by the remainder, so units with little ice time are pulled toward the team average. The table is sorted by this value, descending. |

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

Ports fastRhockey's `helper_nhl_calculate_xg` -- routes 5v5 shots (including missing strength) to the 5v5
booster and every other strength state to the special-teams booster, overrides
penalty shots with the constant `xg_model_ps`, then left-joins `xg` back onto
`pbp` by `(game_id, event_id)`. Attaches the danger/distance/angle expansion
(`add_shot_geometry`) after scoring.

**Historical calibration.** The 2026-11-13 release replaced the April
boosters after the producer corrected rink orientation and restricted the
5v5 fit to 5v5 shots. Replaying this scorer on the 17 completed seasons
from 2009-10 through 2025-26 reproduced the published shot probabilities.
Observed goals divided by summed xG on scored unblocked shots were 1.002
at 5v5 (1,431,744 shots) and 0.997 at other strengths (405,228 shots),
excluding shootouts and penalty shots. These are descriptive checks on
the historical corpus. See the
[producer holdout](https://github.com/sportsdataverse/fastRhockey-nhl-data/pull/27)
for independent evaluation.

Explicit local directories and offline caches can still contain the old
boosters, which inflated historical totals through 2023-24 by roughly
25-30% ([issue 444](https://github.com/sportsdataverse/sportsdataverse-py/issues/444)).
Use the default online cache to refresh from the release manifest. Recompute
saved aggregates from the corrected play-by-play if they used the old fit.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | a `load_nhl_pbp_full`-shaped frame. |
| `model_dir` | `str \| Path \| None` | `None` | booster directory; `None` downloads-and-caches on first use (see `ensure_xg_models`). Offline callers should pass the committed fixture dir. |
| `league` | `str` | `'nhl'` | `"nhl"` or `"pwhl"` -- selects the danger-zone geometry bands (the PWHL borrows the NHL boosters themselves; see `xg_booster_league`). |
| `return_as_pandas` | `bool` | `False` | return a pandas DataFrame instead of polars. |

**Returns**

`pbp` with `xg:Float64`, `distance_to_net:Float64`, `shot_angle:Float64`, `shot_danger:Utf8` appended (null/absent for non-shot rows). Empty input returns the input frame with a null `xg` column.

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
| `distance_to_net` | Float64 | Distance in feet from the event location (x_fixed, y) to the center of the nearer goal, using the league's goal-line x coordinate. Computed for every row that has coordinates, not only shots; null when x_fixed or y is missing. |
| `shot_danger` | String | Danger-zone label for the shot, assigned from league-specific rink geometry bands based on shot location; null for non-shot rows. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | A shot frame lacks a required booster feature such as `shot_distance` or `shot_angle`. Supply the producer geometry before scoring. For HockeyTech play-by-play use `pwhl_shot_xg`. |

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
| `event_zone` | String | Zone of the event relative to the event team: "NZ" when raw x is between -25 and 25, otherwise "OZ" or "DZ" from x_fixed and whether the event team is home or away. Null when none of these rules applies. |
| `last_event_type` | String | Event type of the preceding event in the same game and period (e.g., "SHOT"). Shootout, penalty-shot and line-change events are excluded before the lag is taken. |
| `last_event_team` | String | Team abbreviation of the preceding event in the same game and period, after shootout, penalty-shot and line-change events are dropped. |
| `time_since_last` | Int64 | Seconds of game time elapsed since the preceding event in the same game and period (game_seconds minus the previous row's game_seconds). |
| `last_x` | Int64 | Raw x coordinate of the preceding event in the same game and period. |
| `last_y` | Int64 | Raw y coordinate of the preceding event in the same game and period. |
| `last_event_zone` | String | Zone ("OZ", "NZ" or "DZ") of the preceding event in the same game and period, computed relative to that event's own team. |
| `distance_from_last` | Float64 | Straight-line distance between this shot's raw x/y and the preceding event's x/y, in rink coordinate units, rounded to one decimal. |
| `era_2011_2013` | Int64 | One-hot era flag: 1 when the season is 2010-11, 2011-12 or 2012-13, otherwise 0. |
| `era_2014_2018` | Int64 | One-hot era flag: 1 when the season is one of 2013-14 through 2017-18, otherwise 0. |
| `era_2019_2021` | Int64 | One-hot era flag: 1 when the season is 2018-19, 2019-20 or 2020-21, otherwise 0. |
| `era_2022_2024` | Int64 | One-hot era flag: 1 when the season is 2021-22, 2022-23 or 2023-24, otherwise 0. |
| `era_2025_on` | Int64 | One-hot era flag: 1 when the season comes after 2023-24 (2024-25 onward), otherwise 0. |
| `total_skaters_on` | Int64 | Total skaters on the ice at the time of the shot: the event team's skater count plus the opponent's. |
| `event_team_advantage` | Int64 | Skater differential from the shooting team's view: its skater count minus the opponent's. Positive values mean a man advantage. |
| `rebound` | Int64 | 1 when the preceding event was a SHOT, MISSED_SHOT or GOAL no more than 2 seconds earlier, otherwise 0. |
| `rush` | Int64 | 1 when the preceding event was in the neutral or defensive zone (relative to its own team) no more than 4 seconds earlier, otherwise 0. |
| `cross_ice_event` | Int64 | 1 when the preceding event was in the offensive zone, occurred no more than 2 seconds earlier, and the y coordinate switched sides across the middle (from above 3 to below -3, or the reverse), otherwise 0. |
| `wrist_shot` | Int64 | 1 when the shot was a wrist shot, 0 for any other recorded shot type. |
| `snap_shot` | Int64 | 1 when the shot was a snap shot, 0 for any other recorded shot type. |
| `slap_shot` | Int64 | 1 when the shot was a slap shot, 0 for any other recorded shot type. |
| `backhand` | Int64 | 1 when the shot was a backhand, 0 for any other recorded shot type. |
| `wrap_around` | Int64 | 1 when the shot was a wrap-around, 0 for any other recorded shot type. |
| `tip_in` | Int64 | 1 when the shot was a tip-in, 0 for any other recorded shot type. |
| `deflected` | Int64 | 1 when the shot type was recorded as deflected, 0 for any other recorded shot type. |
| `poke` | Int64 | 1 when the shot type was recorded as a poke, 0 for any other recorded shot type. |
| `batted` | Int64 | 1 when the shot type was recorded as batted, 0 for any other recorded shot type. |
| `between_legs` | Int64 | 1 when the shot type was recorded as between the legs, 0 for any other recorded shot type. |
| `cradle` | Int64 | 1 when the shot type was recorded as a cradle, 0 for any other recorded shot type. |
| `last_faceoff` | Int64 | 1 when the event immediately before the shot in the same period was a faceoff, otherwise 0. |
| `last_giveaway` | Int64 | 1 when the event immediately before the shot in the same period was a giveaway, otherwise 0. |
| `last_takeaway` | Int64 | 1 when the event immediately before the shot in the same period was a takeaway, otherwise 0. |
| `last_blocked_shot` | Int64 | 1 when the event immediately before the shot in the same period was a blocked shot, otherwise 0. |
| `last_hit` | Int64 | 1 when the event immediately before the shot in the same period was a hit, otherwise 0. |
| `last_missed_shot` | Int64 | 1 when the event immediately before the shot in the same period was a missed shot, otherwise 0. |
| `last_shot` | Int64 | 1 when the event immediately before the shot in the same period had type `SHOT`, otherwise 0, with missed shots, blocked shots and goals flagged separately. |
| `last_stop` | Int64 | 1 when the event immediately before the shot in the same period was a stoppage in play, otherwise 0. |
| `last_penalty` | Int64 | 1 when the event immediately before the shot in the same period was a penalty, otherwise 0. |
| `last_goal` | Int64 | 1 when the event immediately before the shot in the same game and period was a goal, otherwise 0. |

**Example**

```python
import polars as pl
from sportsdataverse.nhl.nhl_xg import prepare_xg_features
pbp = pl.read_parquet("tests/fixtures/nhl_player_impact/pbp_sample.parquet")
feat = prepare_xg_features(pbp)
print(feat.shape)
```

### spearman_corr {#spearman_corr}

`spearman_corr(a: 'np.ndarray', b: 'np.ndarray') -> 'float'`

Spearman rank correlation between two arrays.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `a` | `ndarray` |  | First array of values. |
| `b` | `ndarray` |  | Second array of values (same length as `a`). |

**Returns**

The Spearman rank correlation coefficient.

**Example**

```python
import numpy as np
from sportsdataverse._common.metrics import spearman_corr
spearman_corr(np.array([1, 2, 3]), np.array([3, 1, 2]))
```

### team_fullname_to_abbr {#team_fullname_to_abbr}

`team_fullname_to_abbr(name: 'str') -> 'str | None'`

Map an NHL full team display name to its abbreviation, or `None` if unknown.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `name` | `str` |  | a full team display name as it appears in `load_nhl_shifts`'s `event_team` column (e.g. `"Buffalo Sabres"`). |

**Returns**

The team abbreviation matching `load_nhl_pbp_full`'s `event_team_abbr` / `home_abbr` / `away_abbr` convention, or `None` for an unmapped name.

**Example**

```python
from sportsdataverse.nhl.nhl_player_impact_constants import team_fullname_to_abbr
team_fullname_to_abbr("Buffalo Sabres")  # "BUF"
```

### team_game_xg_rates {#team_game_xg_rates}

`team_game_xg_rates(pbp: 'pl.DataFrame', schedule: 'pl.DataFrame', *, even_strength_only: 'bool' = True) -> 'pl.DataFrame'`

Per-(game, team) even-strength xG-for/against + realized goals.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | a play-by-play frame shaped like `load_nhl_pbp_full`/`load_nhl_pbp_lite` (needs `game_id`, `event_team_abbr`, `home_abbr`, `away_abbr`, `home_skaters`, `away_skaters`, `home_goalie_in`, `away_goalie_in`, `xg`). |
| `schedule` | `DataFrame` |  | a schedule frame with `game_id`, `season`, `date`, `home_abbr`, `away_abbr`, `neutral_site` (`home_goals`/`away_goals` are accepted but ignored -- realized `gf`/`ga` are derived from the pbp's own GOAL events, never from schedule scores; see the module note on the `load_nhl_schedule(s)` placeholder-score bug for seasons <= 2023). |
| `even_strength_only` | `bool` | `True` | restrict to `home_skaters == away_skaters == 5` with both goalies in net (filters out PP/PK/empty-net distortion). |

**Returns**

A polars DataFrame, one row per (game_id, team), both home and away. |col_name |type | |:------------|:------| |game_id |String | |season |Int64 | |date |Date | |team |String | |opp_team |String | |is_home |Boolean| |neutral_site |Boolean| |xgf |Float64| |xga |Float64| |gf |Int64 | |ga |Int64 |

No returns table is published for this function: no capture: it needs a schedule with date / home_abbr / away_abbr / neutral_site, and no loader returns one (load_nhl_schedules carries game_date / home_team_abbr).

**Example**

```python
from sportsdataverse.nhl.nhl_team_ratings import team_game_xg_rates
from sportsdataverse.nhl import load_nhl_pbp_full, load_nhl_schedules

pbp = load_nhl_pbp_full([2023])
sched = load_nhl_schedules([2023])
rates = team_game_xg_rates(pbp, sched)
print(rates.filter(pl.col("team") == "TOR").head())
```

### weighted_ridge {#weighted_ridge}

`weighted_ridge(X: 'Any', y: 'np.ndarray', w: 'np.ndarray', lam: 'float') -> 'np.ndarray'`

Solve the weighted ridge normal equations `(X'WX + lam*I)^-1 X'Wy`.

Dense path (`numpy.linalg.solve`) for small/dense `X`; a direct sparse solve
(`scipy.sparse.linalg.spsolve`) for `scipy.sparse` `X` (the skater-RAPM design
matrix, ~thousands of columns). Both are exact to rounding, so another implementation
(fastRhockey's R port) can match the coefficients.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `X` | `Any` |  | design matrix, dense `numpy.ndarray` or any `scipy.sparse` matrix. |
| `y` | `ndarray` |  | response vector. |
| `w` | `ndarray` |  | nonnegative observation weights (e.g. stint duration in seconds). |
| `lam` | `float` |  | ridge penalty; with `lam > 0` and `w >= 0` the system is positive definite. |

**Returns**

the coefficients, length `X.shape[1]`.

**Raises**

| Exception | Description |
|---|---|
| `numpy.linalg.LinAlgError` | The system is singular (for example `lam=0` with a rank-deficient `X`), on both paths; on the sparse path also when `y` or `w` holds a non-finite value. |

**Example**

```python
import numpy as np
from sportsdataverse.nhl.nhl_player_impact_constants import weighted_ridge
X = np.array([[1.0, 0.0], [0.0, 1.0], [1.0, 1.0]])
y = np.array([2.0, -1.0, 1.0])
beta = weighted_ridge(X, y, np.ones(3), lam=1e-6)
```
