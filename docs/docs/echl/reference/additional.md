---
title: ECHL — additional Python functions
sidebar_label: Additional functions
description: "ECHL — additional Python functions — additional functions in sdv-py, the SportsDataverse Python package."
sidebar_position: 50
---
# ECHL — additional Python functions

Hand-written wrappers, loaders, and helpers in `sportsdataverse.hockey.echl` that are not
generated API-endpoint wrappers (those have their own reference pages).

## HockeyTech / LeagueStat

### build_family {#build_family}

`build_family(league: 'str') -> 'dict[str, Any]'`

Return a dict of public callables for *league*.

All callables are fully independent closures over the single `league`
string; none share mutable state.  The dict is ready to be spread into
a module namespace via `globals().update(...)`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `league` | `str` |  | HockeyTech league code, for example `"ahl"`, `"ohl"`, `"whl"`, or `"qmjhl"`. |

**Returns**

Keys are the public function names (e.g. `"ahl_schedule"`). The AHL, OHL, QMJHL and ECHL get five shot tables on top of the thirteen every league has.

### echl_arena_adjusted_shots {#echl_arena_adjusted_shots}

`echl_arena_adjusted_shots(pbp: 'Any', *, return_as_pandas: 'bool' = False) -> 'Any'`

ECHL shot locations with each arena's recording habit taken out.

Give it whole seasons: an arena is compared with the same teams' road games, and one with under 500 shots
stays as recorded. `xg` in the other tables is of the locations as recorded.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `Any` |  | `echl_pbp` output of one or more finished games, stacked in game order. Stack a whole playoff season rather than one game: the feed does not mark playoff overtime, and a single game's can be read as a three-a-side one. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per shot with a location (a few penalty shots have none): `event_id` as in the shot values, `distance` as recorded, and the `arena_adjusted_*` distance and coordinates, in feet. A pandas DataFrame when `return_as_pandas` is True.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | The league's id for the game. |
| `event_id` | Int64 | Event id, unique within a game. |
| `distance` | Float64 | Feet from the net as recorded. |
| `arena_adjusted_distance` | Float64 | Feet from the net with the arena's recording habit taken out. |
| `arena_adjusted_x` | Float64 | x of the corrected spot, on the same line to the net and in the same direction as x_coord_fixed. |
| `arena_adjusted_y` | Float64 | y of the corrected spot, on the same line to the net as recorded. |
| `arena_adjusted_x_abs` | Float64 | arena_adjusted_x without its sign. |
| `arena_adjusted_y_abs` | Float64 | arena_adjusted_y without its sign. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `pbp` lacks a column the calculation needs. |

**Example**

```python
import polars as pl
import sportsdataverse as sdv
games = sdv.echl_schedule(season=2026).head(5)
pbp = pl.concat([sdv.echl_pbp(g) for g in games['game_id']], how='diagonal_relaxed')
rows = sdv.echl_arena_adjusted_shots(pbp)

# Pipeline next step (one line)

rows.with_columns(moved=pl.col('arena_adjusted_distance') - pl.col('distance')).describe()
```

### echl_game_corsi {#echl_game_corsi}

`echl_game_corsi(game_id: 'int', return_as_pandas: 'bool' = False) -> 'Any'`

Player-level on-ice Corsi and Fenwick for a single ECHL game.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int` |  | The HockeyTech game id. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per player on ice for a shot attempt: `player_id` (Int64), `corsi_for` / `corsi_against` / `corsi_for_pct`, `fenwick_for` / `fenwick_against` / `fenwick_for_pct`, `corsi_includes_missed` (Boolean), `toi_seconds` (Int64) and `corsi_for_per60` (Float64, null without time on ice). A pandas DataFrame when `return_as_pandas` is True.

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | The feed answered 404. |
| `AssetFetchError` | The fetch failed: a non-2xx status, an empty or unparseable body, or an `Undefined Tab` / `InvalidView` sentinel. |

### echl_game_shifts {#echl_game_shifts}

`echl_game_shifts(game_id: 'int', return_as_pandas: 'bool' = False) -> 'Any'`

Parsed shift stints for a single ECHL game.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int` |  | The HockeyTech game id. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per shift: `game_id` and `player_id` (Int64), `first_name`, `last_name`, `jersey_number`, `home` (Int64, 1 = home), `period`, `start_time` / `end_time` / `length` (clock strings), `start_s` / `end_s` (Int64 seconds) and the `goal_on_shift` / `penalty_on_shift` flags. A pandas DataFrame when `return_as_pandas` is True.

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | The feed answered 404. |
| `AssetFetchError` | The fetch failed: a non-2xx status, an empty or unparseable body, or an `Undefined Tab` / `InvalidView` sentinel. |

### echl_game_summary {#echl_game_summary}

`echl_game_summary(game_id: 'int') -> 'dict'`

ECHL game summary — dict of frames (game/goals/penalties/shots_by_period/three_stars).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int` |  | The HockeyTech game id. |

**Returns**

`game` (one row: `game_id`, `date`, `status`, `venue`, `attendance`, both teams and scores), `goals` (one row per goal with the scorer, both assists and the plus / minus skaters), `penalties` (one row per penalty), `shots_by_period` (`side`, `period`, `shots`) and `three_stars`. When the league denies the summary view, the event frames are empty and `game` is a `game_id` stub row.

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | The feed answered 404. |
| `AssetFetchError` | The fetch failed: a non-2xx status, an empty or unparseable body, or an `Undefined Tab` / `InvalidView` sentinel. |

### echl_goalie_games {#echl_goalie_games}

`echl_goalie_games(pbp: 'Any', *, return_as_pandas: 'bool' = False) -> 'Any'`

One row per ECHL goalie, game and situation: time, shots faced, goals saved above expected.

`situation` is `all`, `5v5`, `5v4` (on the power play), `4v5` or `other`,
seen from the goalie's team. Shots on an empty net are nobody's.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `Any` |  | `echl_pbp` output of one or more finished games, stacked in game order. Stack a whole playoff season rather than one game: the feed does not mark playoff overtime, and a single game's can be read as a three-a-side one. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

`started`, `ice_time` in seconds, `goals_saved_above_expected`, `saves`, and of the shots faced `shots_on_goal`, `goals`, `xg`, `flurry_adjusted_xg`, the same split by danger (`low` / `medium` / `high`) and for rebounds (`shots_on_goal` counts a penalty shot that misses, as the feed doesn't tell it from a save). A penalty shot that misses the net counts as one faced; the feed doesn't tell it from a save. A pandas DataFrame when `return_as_pandas` is True.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season as its two years, 20252026 for 2025-26. |
| `game_id` | Int64 | The league's id for the game. |
| `player_id` | Int64 | Player id of the goalie. |
| `team_abbr` | String | Name of the goalie's team. |
| `opponent_abbr` | String | Name of the other team. |
| `is_home` | Boolean | True for the home team. |
| `started` | Boolean | True for the goalie who was in goal first for the team. |
| `situation` | String | all, 5v5, 5v4 (own power play), 4v5 (own penalty kill) or other (any other strength, or an empty net). |
| `ice_time` | Int64 | Seconds in goal. |
| `goals_saved_above_expected` | Float64 | Expected goals faced less goals allowed. |
| `saves` | Int64 | Shots on goal faced less goals allowed. |
| `shots_on_goal` | Int64 | Faced in goal: shots on goal, goals included. |
| `goals` | Int64 | Faced in goal: goals. |
| `xg` | Float64 | Faced in goal: expected goals. |
| `flurry_adjusted_xg` | Float64 | Faced in goal: expected goals with each shot of a flurry counted only as far as the earlier ones had not scored. |
| `rebound_shots` | Int64 | Faced in goal: shots on goal that were rebounds. |
| `rebound_goals` | Int64 | Faced in goal: goals scored on rebounds. |
| `rebound_xg` | Float64 | Faced in goal: expected goals of the rebound shots. |
| `rebound_xg_generated` | Float64 | Faced in goal: expected goals of the rebounds the shots really left. |
| `low_danger_shots` | Int64 | Faced in goal: shots on goal with an xg under 0.08. |
| `low_danger_xg` | Float64 | Faced in goal: expected goals of the low-danger shots. |
| `low_danger_goals` | Int64 | Faced in goal: goals on low-danger shots. |
| `medium_danger_shots` | Int64 | Faced in goal: shots on goal with an xg from 0.08 up to 0.20. |
| `medium_danger_xg` | Float64 | Faced in goal: expected goals of the medium-danger shots. |
| `medium_danger_goals` | Int64 | Faced in goal: goals on medium-danger shots. |
| `high_danger_shots` | Int64 | Faced in goal: shots on goal with an xg of 0.20 and over. |
| `high_danger_xg` | Float64 | Faced in goal: expected goals of the high-danger shots. |
| `high_danger_goals` | Int64 | Faced in goal: goals on high-danger shots. |
| `rebounds_generated` | Int64 | Faced in goal: shots the same team followed with a rebound shot. |
| `penalties_taken` | Int64 | Penalties the goalie took. |
| `penalty_minutes` | Int64 | Penalty minutes of the goalie's own penalties. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `pbp` lacks a column the calculation needs. |

**Example**

```python
import polars as pl
import sportsdataverse as sdv
games = sdv.echl_schedule(season=2026).head(5)
pbp = pl.concat([sdv.echl_pbp(g) for g in games['game_id']], how='diagonal_relaxed')
rows = sdv.echl_goalie_games(pbp)

# Pipeline next step (one line)

rows.filter(pl.col('situation') == 'all').group_by('player_id').agg(pl.col('goals_saved_above_expected').sum())
```

### echl_leaders {#echl_leaders}

`echl_leaders(season: 'Optional[int]' = None, season_id: 'Optional[int]' = None, return_as_pandas: 'bool' = False) -> 'Any'`

ECHL statistical leaders for a given season.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `Optional[int]` | `None` | Season as an END year (2026 = the 2025-26 season). Defaults to the newest regular season when neither `season` nor `season_id` is given. |
| `season_id` | `Optional[int]` | `None` | The HockeyTech season id, when it is already known. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per ranked skater (points and goals leaders): `rank` (Int64), `player_id`, `name`, `jersey_number`, `position`, `team_id` / `team_name` / `team_code`, `stat_formatted` and `type_formatted` (`player_id` / `team_id` Int64, the rest String), plus photo and logo URLs. A pandas DataFrame when `return_as_pandas` is True.

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | The feed answered 404. |
| `AssetFetchError` | The fetch failed: a non-2xx status, an empty or unparseable body, or an `Undefined Tab` / `InvalidView` sentinel. |

### echl_pbp {#echl_pbp}

`echl_pbp(game_id: 'int', return_as_pandas: 'bool' = False) -> 'Any'`

ECHL play-by-play — one row per event, fully enriched.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int` |  | The HockeyTech game id. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per event (shot, goal, penalty, faceoff, hit, goalie change ...): `game_id`, `event`, `team_id`, `period_of_game`, `time_of_period`, rink `x_coord` / `y_coord` (Float64, feet, center ice at (0, 0); the raw 600×300 feed canvas values are `x_coord_original` / `y_coord_original`), the feet frames `x_coord_fixed` / `y_coord_fixed` (home team shoots right) and `x_coord_right` / `y_coord_right` (every team shoots right), the primary / second / third player and goalie ids (Int64) and names, the plus / minus skaters on a goal, game metadata from the game summary, and derived `shot_distance` / `shot_angle` / `scoring_chance` and the `on_ice_home` / `on_ice_away` skaters from the shift feed. Some leagues (USHL, MJHL) publish only goals, penalties and goalie changes, with no coordinates. A pandas DataFrame when `return_as_pandas` is True.

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | The feed answered 404. |
| `AssetFetchError` | The fetch failed: a non-2xx status, an empty or unparseable body, or an `Undefined Tab` / `InvalidView` sentinel. |

### echl_player_stats {#echl_player_stats}

`echl_player_stats(player_id: 'int', return_as_pandas: 'bool' = False) -> 'Any'`

ECHL player season stats across all seasons.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `player_id` | `int` |  | The HockeyTech player id. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per season (and team) the player played: `season_id`, `season_name`, `playoff`, `team_id` / `team_name` / `team_code`, `games_played`, `goals`, `assists`, `points`, `plus_minus`, `penalty_minutes`, power-play / short-handed / shootout splits, `shots`, `faceoff_wins` / `faceoff_attempts`, `ice_time` and `stat_type`. `season_id` and `team_id` are Int64; the rest are String, as the feed ships them. A pandas DataFrame when `return_as_pandas` is True.

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | The feed answered 404. |
| `AssetFetchError` | The fetch failed: a non-2xx status, an empty or unparseable body, or an `Undefined Tab` / `InvalidView` sentinel. |

### echl_player_toi {#echl_player_toi}

`echl_player_toi(game_id: 'int', return_as_pandas: 'bool' = False) -> 'Any'`

Per-player time-on-ice totals for a single ECHL game.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int` |  | The HockeyTech game id. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per player: `player_id` (Int64), `first_name`, `last_name`, `toi_seconds` (Int64), `num_shifts` and `avg_shift_s` (Float64). A pandas DataFrame when `return_as_pandas` is True.

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | The feed answered 404. |
| `AssetFetchError` | The fetch failed: a non-2xx status, an empty or unparseable body, or an `Undefined Tab` / `InvalidView` sentinel. |

### echl_schedule {#echl_schedule}

`echl_schedule(season: 'Optional[int]' = None, season_id: 'Optional[int]' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

ECHL schedule — one row per game of one season.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `Optional[int]` | `None` | Season as an END year (2026 = the 2025-26 season). Defaults to the newest regular season when neither `season` nor `season_id` is given. |
| `season_id` | `Optional[int]` | `None` | The HockeyTech season id, when it is already known. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per game: `game_id`, `game_date`, `game_status`, `home_team` / `home_team_id` / `home_score`, `away_team` / `away_team_id` / `away_score`, `venue`, `season_id` and `game_type`; the `*_id` columns are Int64, the rest String. Only the requested season's games: a regular season, its playoffs and its preseason are separate season ids, so pass `season_id` (from `echl_season_id()`) for the playoffs. A pandas DataFrame when `return_as_pandas` is True.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | Unique game identifier. |
| `game_date` | String | Game date. |
| `game_status` | String | Game status text. |
| `home_team` | String | Home team name. |
| `home_team_id` | Int64 | Home team identifier. |
| `home_score` | String | Home team final score. |
| `away_team` | String | Away team name. |
| `away_team_id` | Int64 | Away team identifier. |
| `away_score` | String | Away team final score. |
| `venue` | String | Venue where the game was played. |
| `season_id` | Int64 | Season identifier. |
| `game_type` | String | Game type the row belongs to. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | The feed answered 404. With no season given, the seasons feed lists no regular season. |
| `AssetFetchError` | The fetch failed: a non-2xx status, an empty or unparseable body, or an `Undefined Tab` / `InvalidView` sentinel. |
| `ValueError` | No season matches `season`. |

### echl_shooter_games {#echl_shooter_games}

`echl_shooter_games(pbp: 'Any', *, return_as_pandas: 'bool' = False) -> 'Any'`

What each ECHL shooter did in each game, from the shots of `echl_shot_value`.

A skater without a shot on goal or a penalty shot has no row, and there is no ice time: the feed has no
shift charts.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `Any` |  | `echl_pbp` output of one or more finished games, stacked in game order. Stack a whole playoff season rather than one game: the feed does not mark playoff overtime, and a single game's can be read as a three-a-side one. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per shooter and game: `shots_on_goal`, `goals`, `xg`, `flurry_adjusted_xg`, the same split by danger (`low` / `medium` / `high`) and for rebounds (`shots_on_goal` counts a penalty shot that misses, as the feed doesn't tell it from a save). A pandas DataFrame when `return_as_pandas` is True.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season as its two years, 20252026 for 2025-26. |
| `game_id` | Int64 | The league's id for the game. |
| `player_id` | Int64 | Player id of the shooter. |
| `team_abbr` | String | Name of the shooter's team. |
| `opponent_abbr` | String | Name of the other team. |
| `is_home` | Boolean | True for the home team. |
| `shots_on_goal` | Int64 | The shooter's own: shots on goal, goals included. |
| `goals` | Int64 | The shooter's own: goals. |
| `xg` | Float64 | The shooter's own: expected goals. |
| `flurry_adjusted_xg` | Float64 | The shooter's own: expected goals with each shot of a flurry counted only as far as the earlier ones had not scored. |
| `rebound_shots` | Int64 | The shooter's own: shots on goal that were rebounds. |
| `rebound_goals` | Int64 | The shooter's own: goals scored on rebounds. |
| `rebound_xg` | Float64 | The shooter's own: expected goals of the rebound shots. |
| `rebound_xg_generated` | Float64 | The shooter's own: expected goals of the rebounds the shots really left. |
| `low_danger_shots` | Int64 | The shooter's own: shots on goal with an xg under 0.08. |
| `low_danger_xg` | Float64 | The shooter's own: expected goals of the low-danger shots. |
| `low_danger_goals` | Int64 | The shooter's own: goals on low-danger shots. |
| `medium_danger_shots` | Int64 | The shooter's own: shots on goal with an xg from 0.08 up to 0.20. |
| `medium_danger_xg` | Float64 | The shooter's own: expected goals of the medium-danger shots. |
| `medium_danger_goals` | Int64 | The shooter's own: goals on medium-danger shots. |
| `high_danger_shots` | Int64 | The shooter's own: shots on goal with an xg of 0.20 and over. |
| `high_danger_xg` | Float64 | The shooter's own: expected goals of the high-danger shots. |
| `high_danger_goals` | Int64 | The shooter's own: goals on high-danger shots. |
| `rebounds_generated` | Int64 | The shooter's own: shots the same team followed with a rebound shot. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `pbp` lacks a column the calculation needs. |

**Example**

```python
import polars as pl
import sportsdataverse as sdv
games = sdv.echl_schedule(season=2026).head(5)
pbp = pl.concat([sdv.echl_pbp(g) for g in games['game_id']], how='diagonal_relaxed')
rows = sdv.echl_shooter_games(pbp)

# Pipeline next step (one line)

rows.group_by('player_id').agg(pl.col('goals', 'xg').sum())
```

### echl_shot_value {#echl_shot_value}

`echl_shot_value(pbp: 'Any', *, return_as_pandas: 'bool' = False) -> 'Any'`

ECHL shots on goal with expected goals, danger, rebounds and flurries.

`xg` comes from a model fitted on the four leagues whose feed locates every shot on goal. The feed names no
skaters except at goals, so `strength_state` is worked out from the penalties, the goals that end them
and the goalie changes. A pulled goalie shows as `empty_net` only on goals, where the feed says so.

Two values are fixed, not the model's: 0.268 for a penalty shot, and 0.989 for a goal into an empty net.
The feed marks an empty net on goals alone, so leave those rows out when you judge the model.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `Any` |  | `echl_pbp` output of one or more finished games, stacked in game order. Stack a whole playoff season rather than one game: the feed does not mark playoff overtime, and a single game's can be read as a three-a-side one. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per shot on goal, and per penalty shot, which the feed lists even when it misses the net; shootouts left out: who, where in the game, `strength_state` (shooting team first), `is_goal`, `xg`, `danger`, `is_rebound`, `flurry_id`, `flurry_adjusted_xg`, `rebound_xg_generated`, and `x` / `y` / `distance` in feet, the net shot at being at x = 89 (a negative x is most often a spot recorded at the wrong end). A flurry is one team's run of shots without a whistle; without faceoffs in the feed, 30 quiet seconds count as one. A pandas DataFrame when `return_as_pandas` is True.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | The league's id for the game. |
| `event_id` | Int64 | Event id, unique within a game. |
| `season` | Int64 | Season as its two years, 20252026 for 2025-26. |
| `period` | Int64 | Period number; 4 and up are overtime. |
| `period_type` | String | REGULAR or OVERTIME; shootouts are left out. |
| `game_seconds` | Int64 | Seconds played since the opening faceoff. |
| `event_type` | String | SHOT for a shot on goal that was saved, GOAL for one that scored. |
| `team_abbr` | String | Name of the team that shot. |
| `opponent_abbr` | String | Name of the team shot at. |
| `is_home` | Boolean | True when the home team shot. |
| `shooter_id` | Int64 | Player id of the shooter. |
| `goalie_id` | Int64 | Player id of the goalie in the net shot at; null on goals into an empty net. |
| `strength_state` | String | Skaters on the ice, the shooting team's first (5v4), worked out from penalties, goals and goalie changes. |
| `empty_net` | Boolean | True on a goal into an empty net; the feed says so only on goals. |
| `score_diff` | Int64 | Shooting team's lead before the shot. |
| `is_goal` | Boolean | True for a goal. |
| `xg` | Float64 | Expected goals: the chance the shot scores. |
| `danger` | String | low (xg under 0.08), medium (0.08 up to 0.20) or high (0.20 and over). |
| `is_rebound` | Boolean | True when the play just before, at most three seconds earlier in the same period, was a shot on goal of the same team that did not score. A penalty shot is never a rebound. |
| `seconds_until_next_event` | Int64 | Seconds to the next play; line changes and delayed-penalty signals don't count, the end of the period does. Null for a period's last play when the feed has no end-of-period row, and when the next play is timed earlier. |
| `flurry_id` | Int64 | Number of the flurry within its game: the shots on goal of one team in one stretch of pressure. |
| `flurry_adjusted_xg` | Float64 | xg times the chance that none of the earlier shots of the flurry scored. |
| `rebound_xg_generated` | Float64 | Expected goals of the rebound the shot really left, 0 when it left none. |
| `x` | Float64 | Feet from center ice toward the net shot at, which is at 89; a negative x is most often a spot recorded at the wrong end. |
| `y` | Float64 | Feet from the middle of the rink, seen from the shooter: the sign means the same side for both teams. |
| `distance` | Float64 | Feet from the net as recorded. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `pbp` lacks a column the calculation needs. |

**Example**

```python
import polars as pl
import sportsdataverse as sdv
games = sdv.echl_schedule(season=2026).head(5)
pbp = pl.concat([sdv.echl_pbp(g) for g in games['game_id']], how='diagonal_relaxed')
rows = sdv.echl_shot_value(pbp)

# Pipeline next step (one line)

rows.sort('xg', descending=True).head()
```

### echl_standings {#echl_standings}

`echl_standings(season: 'Optional[int]' = None, season_id: 'Optional[int]' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

ECHL standings — one row per team.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `Optional[int]` | `None` | Season as an END year (2026 = the 2025-26 season). Defaults to the newest regular season when neither `season` nor `season_id` is given. |
| `season_id` | `Optional[int]` | `None` | The HockeyTech season id, when it is already known. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per team: `team`, `team_code`, `team_rank` and `wins` (Int64), and `games_played`, `losses`, `regulation_wins`, `non_reg_wins`, `non_reg_losses`, `points`, `goals_for`, `goals_against`, `games_remaining`, `percentage` and `overall_rank` (String, as the feed ships them). A pandas DataFrame when `return_as_pandas` is True.

| col_name | type | description |
|---|---|---|
| `team_code` | String | Team abbreviation. |
| `wins` | String | Wins. |
| `losses` | String | Losses. |
| `ot_losses` | String | Overtime losses. |
| `shootout_losses` | String | Shootout losses. |
| `points` | Int64 | Total points (goals + assists). |
| `penalty_minutes` | String | Penalty minutes. |
| `streak` | String | Current streak value. |
| `goals_for` | String | Goals for. |
| `goals_against` | String | Goals against. |
| `percentage` | String | Points percentage (feed header 'Percentage'): points earned divided by the maximum points available from games played, as a three-decimal string, e.g. '0.833' for 5 of 6 possible points; '0.000' before a team has played. |
| `games_played` | String | Games played. |
| `team_rank` | Int64 | Team rank in the standings. |
| `past_10` | String | Record over the team's most recent 10 games (feed header 'Past 10 Games') as a hyphenated string: W-L-OTL-SOL when four parts are shipped (e.g. '2-0-0-1'), W-L-OTL when three are (e.g. '0-2-1'). |
| `team` | String | Team name. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | The feed answered 404. |
| `AssetFetchError` | The fetch failed: a non-2xx status, an empty or unparseable body, or an `Undefined Tab` / `InvalidView` sentinel. |

### echl_team_games {#echl_team_games}

`echl_team_games(pbp: 'Any', *, return_as_pandas: 'bool' = False) -> 'Any'`

One row per ECHL team, game and situation: time, shot value for and against, penalties.

`situation` is `all`, `5v5`, `5v4` (on the power play), `4v5` or `other`,
seen from the team. The four add up to `all`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `Any` |  | `echl_pbp` output of one or more finished games, stacked in game order. Stack a whole playoff season rather than one game: the feed does not mark playoff overtime, and a single game's can be read as a three-a-side one. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

`ice_time` in seconds, then `for_*` and `against_*`: `shots_on_goal`, `goals`, `xg`, `flurry_adjusted_xg`, the same split by danger (`low` / `medium` / `high`) and for rebounds (`shots_on_goal` counts a penalty shot that misses, as the feed doesn't tell it from a save), penalties, and faceoffs or hits where the feed has them. `*_share` is the team's part of the two; recompute it after summing. A pandas DataFrame when `return_as_pandas` is True.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season as its two years, 20252026 for 2025-26. |
| `game_id` | Int64 | The league's id for the game. |
| `team_abbr` | String | Name of the team the row is about. |
| `opponent_abbr` | String | Name of the other team. |
| `is_home` | Boolean | True for the home team. |
| `situation` | String | all, 5v5, 5v4 (own power play), 4v5 (own penalty kill) or other (any other strength, or an empty net). |
| `ice_time` | Int64 | Seconds the team played in this situation. |
| `shots_on_goal_share` | Float64 | The team's part of both sides' shots on goal; null when there were none. |
| `goal_share` | Float64 | The team's part of both sides' goals; null when there were none. |
| `xg_share` | Float64 | The team's part of both sides' expected goals; null when there were none. |
| `for_shots_on_goal` | Int64 | The team: shots on goal, goals included. |
| `for_goals` | Int64 | The team: goals. |
| `for_xg` | Float64 | The team: expected goals. |
| `for_flurry_adjusted_xg` | Float64 | The team: expected goals with each shot of a flurry counted only as far as the earlier ones had not scored. |
| `for_rebound_shots` | Int64 | The team: shots on goal that were rebounds. |
| `for_rebound_goals` | Int64 | The team: goals scored on rebounds. |
| `for_rebound_xg` | Float64 | The team: expected goals of the rebound shots. |
| `for_rebound_xg_generated` | Float64 | The team: expected goals of the rebounds the shots really left. |
| `for_low_danger_shots` | Int64 | The team: shots on goal with an xg under 0.08. |
| `for_low_danger_xg` | Float64 | The team: expected goals of the low-danger shots. |
| `for_low_danger_goals` | Int64 | The team: goals on low-danger shots. |
| `for_medium_danger_shots` | Int64 | The team: shots on goal with an xg from 0.08 up to 0.20. |
| `for_medium_danger_xg` | Float64 | The team: expected goals of the medium-danger shots. |
| `for_medium_danger_goals` | Int64 | The team: goals on medium-danger shots. |
| `for_high_danger_shots` | Int64 | The team: shots on goal with an xg of 0.20 and over. |
| `for_high_danger_xg` | Float64 | The team: expected goals of the high-danger shots. |
| `for_high_danger_goals` | Int64 | The team: goals on high-danger shots. |
| `for_rebounds_generated` | Int64 | The team: shots the same team followed with a rebound shot. |
| `for_penalties_taken` | Int64 | The team: penalties taken, bench penalties included. |
| `for_penalty_minutes` | Int64 | The team: penalty minutes, bench penalties included. |
| `against_shots_on_goal` | Int64 | The other team: shots on goal, goals included. |
| `against_goals` | Int64 | The other team: goals. |
| `against_xg` | Float64 | The other team: expected goals. |
| `against_flurry_adjusted_xg` | Float64 | The other team: expected goals with each shot of a flurry counted only as far as the earlier ones had not scored. |
| `against_rebound_shots` | Int64 | The other team: shots on goal that were rebounds. |
| `against_rebound_goals` | Int64 | The other team: goals scored on rebounds. |
| `against_rebound_xg` | Float64 | The other team: expected goals of the rebound shots. |
| `against_rebound_xg_generated` | Float64 | The other team: expected goals of the rebounds the shots really left. |
| `against_low_danger_shots` | Int64 | The other team: shots on goal with an xg under 0.08. |
| `against_low_danger_xg` | Float64 | The other team: expected goals of the low-danger shots. |
| `against_low_danger_goals` | Int64 | The other team: goals on low-danger shots. |
| `against_medium_danger_shots` | Int64 | The other team: shots on goal with an xg from 0.08 up to 0.20. |
| `against_medium_danger_xg` | Float64 | The other team: expected goals of the medium-danger shots. |
| `against_medium_danger_goals` | Int64 | The other team: goals on medium-danger shots. |
| `against_high_danger_shots` | Int64 | The other team: shots on goal with an xg of 0.20 and over. |
| `against_high_danger_xg` | Float64 | The other team: expected goals of the high-danger shots. |
| `against_high_danger_goals` | Int64 | The other team: goals on high-danger shots. |
| `against_rebounds_generated` | Int64 | The other team: shots the same team followed with a rebound shot. |
| `against_penalties_taken` | Int64 | The other team: penalties taken, bench penalties included. |
| `against_penalty_minutes` | Int64 | The other team: penalty minutes, bench penalties included. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `pbp` lacks a column the calculation needs. |

**Example**

```python
import polars as pl
import sportsdataverse as sdv
games = sdv.echl_schedule(season=2026).head(5)
pbp = pl.concat([sdv.echl_pbp(g) for g in games['game_id']], how='diagonal_relaxed')
rows = sdv.echl_team_games(pbp)

# Pipeline next step (one line)

rows.filter(pl.col('situation') == '5v5').group_by('team_abbr').agg(pl.col('for_xg', 'against_xg').sum())
```

### echl_team_roster {#echl_team_roster}

`echl_team_roster(team_id: 'int', season: 'Optional[int]' = None, season_id: 'Optional[int]' = None, return_as_pandas: 'bool' = False) -> 'Any'`

ECHL team roster for a given team + season.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `team_id` | `int` |  | The HockeyTech team id. |
| `season` | `Optional[int]` | `None` | Season as an END year (2026 = the 2025-26 season). Defaults to the newest regular season when neither `season` nor `season_id` is given. |
| `season_id` | `Optional[int]` | `None` | The HockeyTech season id, when it is already known. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per rostered player: `player_id`, `person_id`, names (`first_name`, `last_name`, `display_name`), `position`, `tp_jersey_number`, `shoots` / `catches`, `height` / `weight`, `birthdate`, home and birth places, `rookie`, `veteran_status`, `draft_status` and `player_image`. The `id` / `*_id` columns are Int64; the rest are String, as the feed ships them. A pandas DataFrame when `return_as_pandas` is True.

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | The feed answered 404. |
| `AssetFetchError` | The fetch failed: a non-2xx status, an empty or unparseable body, or an `Undefined Tab` / `InvalidView` sentinel. |

### echl_teams {#echl_teams}

`echl_teams(season: 'Optional[int]' = None, season_id: 'Optional[int]' = None, return_as_pandas: 'bool' = False) -> 'Any'`

ECHL teams for a given season.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `Optional[int]` | `None` | Season as an END year (2026 = the 2025-26 season). Defaults to the newest regular season when neither `season` nor `season_id` is given. |
| `season_id` | `Optional[int]` | `None` | The HockeyTech season id, when it is already known. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per team: `team_id`, `team_name`, `team_code`, `team_nickname`, `team_label`, `division` and `team_logo`; `team_id` is Int64, the rest String. A pandas DataFrame when `return_as_pandas` is True.

| col_name | type | description |
|---|---|---|
| `team_name` | String | Team name. |
| `team_id` | Int64 | Unique team identifier. |
| `team_code` | String | Team abbreviation. |
| `team_nickname` | String | Team nickname. |
| `team_label` | String | Short city label. |
| `division` | String | Division identifier. |
| `team_logo` | String | URL to the team logo image. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | The feed answered 404. |
| `AssetFetchError` | The fetch failed: a non-2xx status, an empty or unparseable body, or an `Undefined Tab` / `InvalidView` sentinel. |

## Dates and seasons

### echl_season_id {#echl_season_id}

`echl_season_id(return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

All ECHL seasons with end-year + game-type labels.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per season: `season_id` (Int64), `season_name`, `season_short`, `career`, `playoff`, `start_date`, `end_date`, `season_yr` (Int64, the END year) and `game_type_label`. A pandas DataFrame when `return_as_pandas` is True.

| col_name | type | description |
|---|---|---|
| `season_id` | Int64 | Season identifier. |
| `season_name` | String | Full season name (e.g., "2024-25 Regular Season"). |
| `season_short` | String | Short season name. |
| `career` | String | Whether this is a career-stats season. |
| `playoff` | String | Whether the row is playoff statistics. |
| `start_date` | String | Season start date. |
| `end_date` | String | Season end date. |
| `season_yr` | Int64 | End year of the season the row belongs to, read from its name: "2025-26", "2025/26" and "2025-2026" are 2026, "26-27" is 2027, a compact "2425" is 2025. A preseason or exhibition named with the one year it starts in belongs to the next season ("2026 Pre-season" is 2027). Null when the name holds no year. |
| `game_type_label` | String | Game type read from the season name, first match wins: "preseason" (pre-season, preseason), "playoffs" (playoff, post), "exhibition", else "regular". One-off events such as all-star games are labeled "regular" too; season resolution skips them. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | The feed answered 404. |
| `AssetFetchError` | The fetch failed: a non-2xx status, an empty or unparseable body, or an `Undefined Tab` / `InvalidView` sentinel. |

### most_recent_echl_season {#most_recent_echl_season}

`most_recent_echl_season() -> 'int'`

Newest ECHL regular season as an end-year integer: the highest `season_yr` of a regular season that is not a one-off event, so a preseason listed first is not a default.

**Returns**

The newest regular season's END year (2026 = the 2025-26 season).

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | The seasons feed lists no regular season. |
| `AssetFetchError` | The seasons feed failed. |
