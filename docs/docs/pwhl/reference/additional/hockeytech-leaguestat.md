---
title: "PWHL — additional Python functions — HockeyTech / LeagueStat: arena_adjusted–playoff_bracket"
sidebar_label: "HockeyTech / LeagueStat: arena_adjusted–playoff_bracket"
sidebar_position: 2
description: "PWHL — additional Python functions — HockeyTech / LeagueStat: arena_adjusted–playoff_bracket — function reference in sdv-py, the SportsDataverse Python package."
---
# PWHL — additional Python functions — HockeyTech / LeagueStat: arena_adjusted–playoff_bracket

### pwhl_arena_adjusted_shots {#pwhl_arena_adjusted_shots}

`pwhl_arena_adjusted_shots(pbp: 'pl.DataFrame', *, xg_model: 'Any' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

PWHL shot locations with each arena's recording habit taken out -- shim over `nhl_arena_adjusted_shots`.

In 2024-25 some rinks recorded shots 3.5 feet nearer the net, or farther from it, than the same teams' road games.
In 2025-26 the rinks agree to within chance, and nothing is changed.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | a `load_pwhl_pbp` frame, whole seasons. |
| `xg_model` | `Any` | `None` | a fitted `PwhlCoordXGModel`; it doesn't change the locations, only saves fitting one on `pbp`. |
| `return_as_pandas` | `bool` | `False` | return a pandas DataFrame instead of polars. |

**Returns**

the schema of `nhl_arena_adjusted_shots`, one row per shot on goal. `event_id` is the one `pwhl_shot_value` gives the same plays.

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
| `ValueError` | `pbp` is not a HockeyTech frame, or a column the calculation needs is missing. |

**Example**

```python
import polars as pl
from sportsdataverse.pwhl import load_pwhl_pbp, pwhl_arena_adjusted_shots
shots = pwhl_arena_adjusted_shots(load_pwhl_pbp(2025))

# Pipeline next step (one line)

shots.with_columns(moved=pl.col("arena_adjusted_distance") - pl.col("distance")).describe()
```

### pwhl_game_corsi {#pwhl_game_corsi}

`pwhl_game_corsi(game_id: 'int', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Player-level on-ice Corsi and Fenwick for a single PWHL game.

Computes shot-attempt counts for every player found on ice during a
shot/blocked_shot/goal event, then joins their time-on-ice so per-60
rates are available.

**Corsi/Fenwick note**: the HockeyTech feed has no missed-shot event,
so both metrics are proxies that count only shot + blocked_shot + goal.
Every output row carries `corsi_includes_missed = False`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int` |  | HockeyTech game identifier (integer or string). |
| `return_as_pandas` | `bool` | `False` | If `True`, return a `pandas.DataFrame` instead of a `polars.DataFrame`. |

**Returns**

One row per on-ice player with columns: - `player_id` (Int64) - `corsi_for`, `corsi_against` (Int64) - `corsi_for_pct` (Float64) - `fenwick_for`, `fenwick_against` (Int64) - `fenwick_for_pct` (Float64) - `toi_seconds` (Int64, from shifts; null if player not in shift data) - `corsi_for_per60` (Float64) - `corsi_includes_missed` (Boolean, always False)

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `corsi_for` | Int64 | Total shot attempts (on goal, missed, and blocked) directed toward the opponent by this team while at the tracked strength in the PWHL game. |
| `corsi_against` | Int64 | Total shot attempts (on goal, missed, and blocked) directed against this team while at the tracked strength in the PWHL game. |
| `corsi_for_pct` | Float64 | Share of all tracked shot attempts belonging to this team, expressed as a decimal (Corsi For percentage). |
| `fenwick_for` | Int64 | Unblocked shot attempts (on goal and missed only) directed toward the opponent by this team at the tracked strength in the PWHL game. |
| `fenwick_against` | Int64 | Unblocked shot attempts (on goal and missed only) directed against this team at the tracked strength in the PWHL game. |
| `fenwick_for_pct` | Float64 | Share of all unblocked shot attempts belonging to this team, expressed as a decimal (Fenwick For percentage). |
| `corsi_includes_missed` | Boolean | Boolean flag indicating whether missed shots are included in the Corsi totals for this record. |
| `toi_seconds` | Float64 | Total time on ice in seconds for this team at the tracked strength during the PWHL game. |
| `corsi_for_per60` | Float64 | This team's Corsi For rate projected to a full 60 minutes of ice time. |

### pwhl_game_info {#pwhl_game_info}

`pwhl_game_info(game_id: 'int', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

PWHL single-game metadata from the `statviewfeed` `gameSummary` view.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int` |  | The HockeyTech game id. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row: `game_id`, `game_number`, `game_date` / `game_date_iso`, `start_time` / `end_time` / `game_duration`, `game_venue`, `attendance`, `game_status`, `game_season_id`, `started` / `final` flags, `home_team_id` / `home_team` / `home_team_abbr` / `home_score`, the same `away_*` columns, `has_shootout` and the official report / text box score URLs (ids, scores and flags Int64). The published `load_pwhl_game_info` fields are followed by `game_season` (ending year) and `game_type` (preseason, regular or playoffs). Both are null for IDs outside the local PWHL season table. A zero-row frame of that schema when the reply carries no game. A pandas DataFrame when `return_as_pandas` is True.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | HockeyTech game id (the game_id pwhl_game_info was called with). |
| `game_number` | String | Game number within the season as the feed labels it, as text (e.g. '72'). |
| `game_date` | String | Game date as a long display string (e.g. 'Wednesday, March 19, 2025'). |
| `game_date_iso` | String | Scheduled start as an ISO 8601 date-time with UTC offset (e.g. '2025-03-19T19:00:00-04:00'). |
| `start_time` | String | Actual puck-drop time as a local display string with time zone (e.g. '7:08 pm EDT'). |
| `end_time` | String | Time the game ended as a local display string with time zone (e.g. '9:47 pm EDT'). |
| `game_duration` | String | Elapsed real time from start to end as 'h:mm' (e.g. '2:39'). |
| `game_venue` | String | Arena and city as one display string (e.g. 'Coca-Cola Coliseum \| Toronto'). |
| `attendance` | Int64 | Announced attendance. |
| `game_status` | String | Game status label (e.g. 'Final'). |
| `game_season_id` | Int64 | HockeyTech season id the game belongs to (resolve to a season with pwhl_season_id). |
| `started` | Int64 | 1 when the game has started, 0 otherwise. |
| `final` | Int64 | 1 when the game is final, 0 otherwise. |
| `home_team_id` | Int64 | HockeyTech team id of the home team. |
| `home_team` | String | Full name of the home team (e.g. 'Toronto Sceptres'). |
| `home_team_abbr` | String | Abbreviation of the home team (e.g. 'TOR'). |
| `home_score` | Int64 | Goals scored by the home team. |
| `away_team_id` | Int64 | HockeyTech team id of the visiting team. |
| `away_team` | String | Full name of the visiting team (e.g. 'New York Sirens'). |
| `away_team_abbr` | String | Abbreviation of the visiting team (e.g. 'NY'). |
| `away_score` | Int64 | Goals scored by the visiting team. |
| `has_shootout` | Int64 | 1 when the game went to a shootout, 0 otherwise. |
| `game_report_url` | String | URL of the official HockeyTech game report. |
| `boxscore_url` | String | URL of the HockeyTech text box score. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | The feed answered 404. |
| `AssetFetchError` | The fetch failed: a non-2xx status, an empty or unparseable body, or an `Undefined Tab` / `InvalidView` sentinel. |

**Example**

```python
from sportsdataverse.pwhl import pwhl_game_info
df = pwhl_game_info(game_id=164)
print(df.select("game_id", "home_team", "home_score", "away_team", "away_score"))

# As pandas

pdf = pwhl_game_info(game_id=164, return_as_pandas=True)
```

### pwhl_game_shifts {#pwhl_game_shifts}

`pwhl_game_shifts(game_id: 'int', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Parsed shift stints for a single PWHL game.

Calls the HockeyTech `modulekit/gameshifts` endpoint and returns one
row per player-shift stint via `~sportsdataverse.hockeytech._parsers.parse_shifts`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int` |  | HockeyTech game identifier (integer or string). |
| `return_as_pandas` | `bool` | `False` | If `True`, return a `pandas.DataFrame` instead of a `polars.DataFrame`. |

**Returns**

Columns include `player_id`, `first_name`, `last_name`, `home`, `period`, `start_time`, `end_time`, `start_s`, `end_s`, `goal_on_shift`, `penalty_on_shift`.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | Unique game identifier. |
| `player_id` | Int64 | Unique player identifier. |
| `first_name` | String | Player first name. |
| `last_name` | String | Player last name. |
| `jersey_number` | String | Jersey number. |
| `home` | Int64 | Whether the player's team was home. |
| `period` | Int64 | Period number. |
| `start_time` | String | Shift start time (MM:SS countdown clock). |
| `end_time` | String | Shift end time (MM:SS countdown clock). |
| `length` | String | Length of the streak in games. |
| `start_s` | Int64 | Shift start time in seconds elapsed from the start of the period. |
| `end_s` | Int64 | Shift end time in seconds elapsed from the start of the period. |
| `goal_on_shift` | Int64 | Number of goals scored while this shift was active (0 or 1 in most cases). |
| `penalty_on_shift` | Int64 | Number of penalties called while this shift was active. |

### pwhl_game_summary {#pwhl_game_summary}

`pwhl_game_summary(game_id: 'int') -> 'dict'`

PWHL game summary — dict of frames (game/goals/penalties/shots_by_period/three_stars).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int` |  | The HockeyTech game id. |

**Returns**

`game` (one row: `game_id`, `date`, `status`, `venue`, `attendance`, both teams and scores), `goals` (one row per goal with the scorer, both assists and the plus / minus skaters), `penalties` (one row per penalty), `shots_by_period` (`side`, `period`, `shots`) and `three_stars`.

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | The feed answered 404. |
| `AssetFetchError` | The fetch failed: a non-2xx status, an empty or unparseable body, or an `Undefined Tab` / `InvalidView` sentinel. |

**Example**

```python
from sportsdataverse.pwhl import pwhl_game_summary
out = pwhl_game_summary(game_id=164)

# Next step

out["goals"].head()
```

### pwhl_goalie_games {#pwhl_goalie_games}

`pwhl_goalie_games(pbp: 'pl.DataFrame', shifts: 'pl.DataFrame', *, xg_model: 'Any' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

One row per PWHL goalie, game and situation -- shim over `nhl_goalie_games`.

Time in goal comes from the play-by-play's own goalie changes, pulled goalies included, since the league's shift
chart leaves goalies out. Goals against and starts match the league's box scores in every game of 2024-25 and
2025-26, and time in goal is within a second in 90%. It stops where a game's shift chart does: two of those 235
charts miss whole periods.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | a `load_pwhl_pbp` frame. |
| `shifts` | `DataFrame` |  | the `load_pwhl_shifts` frame of the same games. |
| `xg_model` | `Any` | `None` | a fitted `PwhlCoordXGModel`; `None` fits one on `pbp`. |
| `return_as_pandas` | `bool` | `False` | return a pandas DataFrame instead of polars. |

**Returns**

the schema of `nhl_goalie_games`.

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
| `ValueError` | `pbp` is not a HockeyTech frame, or a column the calculation needs is missing. |

**Example**

```python
import polars as pl
from sportsdataverse.pwhl import load_pwhl_pbp, load_pwhl_shifts, pwhl_goalie_games
goalies = pwhl_goalie_games(load_pwhl_pbp(2025), load_pwhl_shifts(2025))
goalies.filter(pl.col("situation") == "all").group_by("player_id").agg(pl.col("ice_time", "xg", "goals").sum())
```

### pwhl_goalie_gsax {#pwhl_goalie_gsax}

`pwhl_goalie_gsax(pbp: 'pl.DataFrame', shifts: 'pl.DataFrame', *, model_dir: 'str | None' = None, xg_model: 'Any' = None, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

④ PWHL goalie GSAx -- shim over `nhl_goalie_gsax` with `league='pwhl'`.

A `load_pwhl_pbp` frame is adapted like the other shims (see the module docstring): each
on-net shot is credited to the goalie HockeyTech names on it (`goalie_id`), empty-net shots
to no goalie, and its `xg` is the PWHL coordinate model. `gsax_per_60` uses
`nhl_goalie_gsax`'s event-span TOI proxy, which on HockeyTech input spans the first to
the last shot a goalie faced.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | a `load_pwhl_pbp` frame (adapted, see the module docstring) or a frame already shaped like `load_nhl_pbp_full`. |
| `shifts` | `DataFrame` |  | the matching `load_pwhl_shifts` frame, or one shaped like `load_nhl_shifts` (unused by the GSAx math -- see `nhl_goalie_gsax`'s TOI-proxy note). |
| `model_dir` | `str \| None` | `None` | booster directory for NHL-shaped input (the borrowed NHL xG boosters). |
| `xg_model` | `Any` | `None` | a fitted `PwhlCoordXGModel` scoring HockeyTech input; `None` fits one on `pbp` (see `sportsdataverse.pwhl.pwhl_xg_proxy.pwhl_shot_xg`). That default is an in-sample fit; for a backtest, pass a model fit on prior seasons only. |

**Returns**

Same schema as `nhl_goalie_gsax`: `player_id:Int64, goalie:Utf8, shots:Int64, xga:Float64, ga:Int64, gsax:Float64, gsax_per_60:Float64`.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Goalie's player id. |
| `goalie` | String | Full name of the goalie the shots were credited to (the defending side's goalie on each shot). |
| `shots` | Int64 | Unblocked shots faced (on-net shots for PWHL input), excluding empty-net shots. |
| `xga` | Float64 | Expected goals against, the sum of xg over the shots faced. |
| `ga` | Int64 | Goals allowed on those shots. |
| `gsax` | Float64 | Goals saved above expected, xga minus ga. |
| `gsax_per_60` | Float64 | gsax per 60 minutes of the event-span time-on-ice proxy. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | A HockeyTech pbp column the NHL contract needs is missing. |

**Example**

```python
from sportsdataverse.pwhl import load_pwhl_pbp, load_pwhl_shifts
from sportsdataverse.pwhl.pwhl_player_impact import pwhl_goalie_gsax
gsax = pwhl_goalie_gsax(load_pwhl_pbp(2025), load_pwhl_shifts(2025))
```

### pwhl_leaders {#pwhl_leaders}

`pwhl_leaders(season: 'int | None' = None, season_id: 'int | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

PWHL statistical leaders for a given season.

NOTE: the `leadersExtended` endpoint uses `season_id` (integer) to filter
by season, not `season` (name string). The resolved integer is passed as the
`season_id` param so historical-season requests return results.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int \| None` | `None` | Season as an END year (2026 = the 2025-26 season). Defaults to the newest regular season when neither `season` nor `season_id` is given. |
| `season_id` | `int \| None` | `None` | The HockeyTech season id, when it is already known. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per ranked skater (points and goals leaders): `rank` (Int64), `player_id`, `name`, `jersey_number`, `position`, `team_id` / `team_name` / `team_code`, `stat_formatted` and `type_formatted` (`player_id` / `team_id` Int64, the rest String), plus photo and logo URLs. A pandas DataFrame when `return_as_pandas` is True.

| col_name | type | description |
|---|---|---|
| `rank` | Int64 | Rank of the streak. |
| `player_id` | Int64 | Unique player identifier. |
| `jersey_number` | String | Jersey number. |
| `name` | String | Player full name (e.g. 'Hilary Knight'). |
| `team_id` | Int64 | Unique team identifier. |
| `team_name` | String | Team name. |
| `team_code` | String | Team abbreviation. |
| `team_logo` | String | URL to the team logo image. |
| `team_logo_small` | String | URL of the small-format team logo image for the PWHL leader-board entry. |
| `stat_formatted` | String | The leader's value in the type_formatted category as a display string; for the Points and Goals leaderboards requested here it is a whole-number count (e.g. '29'), and '0' on every row when the season has no games yet. |
| `type_formatted` | String | Human-readable label for the statistical category driving the leader-board ranking (e.g., "Goals", "Save Percentage"). |
| `photo` | String | URL to the player photo. |
| `photo_small` | String | URL of the small-format headshot image for the PWHL leader-board player. |
| `position` | String | Player position. |
| `division` | String | Division identifier. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | The feed answered 404. |
| `AssetFetchError` | The fetch failed: a non-2xx status, an empty or unparseable body, or an `Undefined Tab` / `InvalidView` sentinel. |

**Example**

```python
from sportsdataverse.pwhl import pwhl_leaders
df = pwhl_leaders(season=2025)

# Next step

import polars as pl
df.filter(pl.col("type_formatted") == "Goals").head()
```

### pwhl_line_games {#pwhl_line_games}

`pwhl_line_games(pbp: 'pl.DataFrame', shifts: 'pl.DataFrame', positions: 'pl.DataFrame', *, xg_model: 'Any' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

PWHL forward trios and defence pairs at 5v5, per game -- shim over `nhl_line_games`.

The feed has no giveaways, takeaways or missed shots: the giveaway and takeaway columns are 0, and attempts are
shots on goal and blocked shots.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | a `load_pwhl_pbp` frame. |
| `shifts` | `DataFrame` |  | the `load_pwhl_shifts` frame of the same games. |
| `positions` | `DataFrame` |  | a frame with `player_id` and `position`, such as `load_pwhl_rosters`. |
| `xg_model` | `Any` | `None` | a fitted `PwhlCoordXGModel`; `None` fits one on `pbp`. |
| `return_as_pandas` | `bool` | `False` | return a pandas DataFrame instead of polars. |

**Returns**

the schema of `nhl_line_games`, one row per line and game, most ice time first.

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
| `ValueError` | `pbp` is not a HockeyTech frame, or a column the calculation needs is missing. |

**Example**

```python
import polars as pl
from sportsdataverse.pwhl import load_pwhl_pbp, load_pwhl_rosters, load_pwhl_shifts, pwhl_line_games
lines = pwhl_line_games(load_pwhl_pbp(2025), load_pwhl_shifts(2025), load_pwhl_rosters(2025))
lines.group_by("unit_ids").agg(pl.col("ice_time").sum()).sort("ice_time").tail()
```

### pwhl_pbp {#pwhl_pbp}

`pwhl_pbp(game_id: 'int', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

PWHL play-by-play — one row per event, fully enriched.

Matches fastRhockey `pwhl_pbp` column parity, adding:

- Coordinate transforms (`*_original`, `*_neutral`, `*_fixed`,
  `*_right`, `*_vertical`).
- Clock columns (`minute_start`, `second_start`, `clock`,
  `sec_from_start`).
- Shot geometry (`shot_distance`, `shot_angle`, `scoring_chance`).
- Game-meta join (`game_date`, `game_season`, `game_season_id`,
  `home_team`, `home_team_id`, `away_team`, `away_team_id`).
- On-ice player strings (`on_ice_home`, `on_ice_away`) derived from
  shift data.

Goal double-rowing: the HockeyTech feed emits both a `goal` row and a
twin `shot` row for (nearly) every goal. The twin shot row is flagged
`is_goal_twin = True` — shot rows (twins included) match the official
boxscore shots-on-goal totals, while dropping flagged rows yields a
deduplicated event stream. See `sportsdataverse.hockeytech._parsers.parse_pbp`.

Shooters and blockers: `player_*` is the shooter on a `shot`, `blocked_shot`, `penaltyshot` and
`shootout` row, and `player_two_*` the blocker on a `blocked_shot` row (its team is the other side; `team_id`
stays the shooter's). A scored penalty shot has its own `goal` row, so it is a goal twin; a shootout goal has none.
On a `faceoff` row `player_*` is the home taker and `player_two_*` the visiting one (`home_win` says who won);
on a `hit` row `player_two_*` was hit; on a `penalty` row `player_two_*` took it and `player_*` served it (a
bench minor has no taker). A `goalie_change` row names the goalie coming in (`goalie_*`) or out (`goalie_out_*`).

The three network fetches (PBP payload, game summary meta, and shift data)
all go through the module-level `hockeytech_api` reference so tests can
monkeypatch `sportsdataverse.pwhl.pwhl_api.hockeytech_api` to intercept
all calls without touching the shared core.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int` |  | The HockeyTech game id. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per event (shot, goal, penalty, faceoff, hit, goalie change ...): `game_id`, `event`, `team_id`, `period_of_game`, `time_of_period`, rink `x_coord` / `y_coord` (Float64, feet, center ice at (0, 0), as in fastRhockey and the `load_pwhl_pbp` release; the raw 600×300 feed canvas values are `x_coord_original` / `y_coord_original`) and the transforms above (`x_coord_fixed` / `x_coord_right` and their `y_` pairs, also feet), the primary / second / third player and goalie ids (Int64) and names, the plus / minus skaters on a goal, `is_goal_twin`, and the clock, geometry, game-meta and on-ice columns listed above. A pandas DataFrame when `return_as_pandas` is True.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | Unique game identifier. |
| `event` | String | Event description label. |
| `team_id` | Int64 | Unique team identifier. |
| `period_of_game` | String | Period in which the event occurred. |
| `time_of_period` | String | Elapsed time within the period (MM:SS). |
| `x_coord` | Float64 | Transformed x-coordinate of the event (feet scale). |
| `y_coord` | Float64 | Transformed y-coordinate of the event (feet scale). |
| `player_id` | Int64 | Unique player identifier. |
| `player_name_first` | String | Primary player first name. |
| `player_name_last` | String | Primary player last name. |
| `player_position` | String | Primary player position. |
| `goal` | Boolean | Flag for whether the event was a goal. |
| `is_goal_twin` | Boolean | True on the duplicate shot row the feed emits alongside a goal row; twin shot rows count toward boxscore shots-on-goal totals, and dropping them gives a deduplicated event stream. |
| `goalie_id` | Int64 | Goalie identifier on the play. |
| `goalie_first` | String | Goalie first name. |
| `goalie_last` | String | Goalie last name. |
| `goalie_out_id` | Int64 | Identifier of the goalie leaving the ice on a goalie change; the goalie coming in is `goalie_id`. |
| `goalie_out_first` | String | First name of the goalie leaving the ice on a goalie change. |
| `goalie_out_last` | String | Last name of the goalie leaving the ice on a goalie change. |
| `home_win` | String | Whether the home player won the faceoff. |
| `player_team_id` | Int64 | Unique team identifier of the primary player. |
| `event_type` | String | Standardized event type code. |
| `shot_quality` | String | Shot quality descriptor. |
| `empty_net` | String | Whether the net was empty. |
| `game_winner` | String | Whether the goal was the game-winning goal. |
| `penalty_shot` | String | Whether the goal came on a penalty shot. |
| `insurance` | String | Whether the goal was an insurance goal. |
| `short_handed` | String | Whether the event occurred while short-handed. |
| `power_play` | String | Whether the event occurred on a power play. |
| `player_two_id` | Int64 | Second player's unique identifier. |
| `player_two_name_first` | String | Second player first name. |
| `player_two_name_last` | String | Second player last name. |
| `player_two_position` | String | Second player position. |
| `plus_player_one_id` | Int64 | On-ice plus player one unique identifier. |
| `plus_player_one_first` | String | On-ice plus player one first name. |
| `plus_player_one_last` | String | On-ice plus player one last name. |
| `plus_player_one_position` | String | On-ice plus player one position. |
| `plus_player_two_id` | Int64 | On-ice plus player two unique identifier. |
| `plus_player_two_first` | String | On-ice plus player two first name. |
| `plus_player_two_last` | String | On-ice plus player two last name. |
| `plus_player_two_position` | String | On-ice plus player two position. |
| `plus_player_three_id` | Int64 | On-ice plus player three unique identifier. |
| `plus_player_three_first` | String | On-ice plus player three first name. |
| `plus_player_three_last` | String | On-ice plus player three last name. |
| `plus_player_three_position` | String | On-ice plus player three position. |
| `plus_player_four_id` | Int64 | On-ice plus player four unique identifier. |
| `plus_player_four_first` | String | On-ice plus player four first name. |
| `plus_player_four_last` | String | On-ice plus player four last name. |
| `plus_player_four_position` | String | On-ice plus player four position. |
| `plus_player_five_id` | Int64 | On-ice plus player five unique identifier. |
| `plus_player_five_first` | String | On-ice plus player five first name. |
| `plus_player_five_last` | String | On-ice plus player five last name. |
| `plus_player_five_position` | String | On-ice plus player five position. |
| `minus_player_one_id` | Int64 | On-ice minus player one unique identifier. |
| `minus_player_one_first` | String | On-ice minus player one first name. |
| `minus_player_one_last` | String | On-ice minus player one last name. |
| `minus_player_one_position` | String | On-ice minus player one position. |
| `minus_player_two_id` | Int64 | On-ice minus player two unique identifier. |
| `minus_player_two_first` | String | On-ice minus player two first name. |
| `minus_player_two_last` | String | On-ice minus player two last name. |
| `minus_player_two_position` | String | On-ice minus player two position. |
| `minus_player_three_id` | Int64 | On-ice minus player three unique identifier. |
| `minus_player_three_first` | String | On-ice minus player three first name. |
| `minus_player_three_last` | String | On-ice minus player three last name. |
| `minus_player_three_position` | String | On-ice minus player three position. |
| `minus_player_four_id` | Int64 | On-ice minus player four unique identifier. |
| `minus_player_four_first` | String | On-ice minus player four first name. |
| `minus_player_four_last` | String | On-ice minus player four last name. |
| `minus_player_four_position` | String | On-ice minus player four position. |
| `minus_player_five_id` | Int64 | On-ice minus player five unique identifier. |
| `minus_player_five_first` | String | On-ice minus player five first name. |
| `minus_player_five_last` | String | On-ice minus player five last name. |
| `minus_player_five_position` | String | On-ice minus player five position. |
| `penalty_length` | String | Penalty length in minutes. |
| `player_three_id` | Int64 | Third player's unique identifier. |
| `player_three_name_first` | String | Third player first name. |
| `player_three_name_last` | String | Third player last name. |
| `player_three_position` | String | Third player position. |
| `game_date` | String | Game date. |
| `game_season` | Int64 | Calendar year of game_date, not the season's end year (a game on 2024-12-01 gives 2024); game_season_id identifies the season itself. |
| `game_season_id` | Int64 | HockeyTech season identifier. |
| `home_team` | String | Home team name. |
| `home_team_id` | Int64 | Home team identifier. |
| `away_team` | String | Away team name. |
| `away_team_id` | Int64 | Away team identifier. |
| `x_coord_original` | Float64 | Original raw x-coordinate from the feed. |
| `y_coord_original` | Float64 | Original raw y-coordinate from the feed. |
| `x_coord_neutral` | Float64 | Neutral-zone-centered x-coordinate. |
| `y_coord_neutral` | Float64 | Neutral-zone-centered y-coordinate. |
| `x_coord_fixed` | Float64 | Fixed-orientation x-coordinate. |
| `y_coord_fixed` | Float64 | Fixed-orientation y-coordinate. |
| `x_coord_right` | Float64 | Right-orientation x-coordinate. |
| `y_coord_right` | Float64 | Right-orientation y-coordinate. |
| `x_coord_vertical` | Float64 | Vertical-orientation x-coordinate. |
| `y_coord_vertical` | Float64 | Vertical-orientation y-coordinate. |
| `minute_start` | Int64 | Minute mark of the period when the event started. |
| `second_start` | Int64 | Second mark of the period when the event started. |
| `clock` | String | Game clock time remaining (MM:SS). |
| `sec_from_start` | Int64 | Seconds elapsed since the start of the game. |
| `shot_distance` | Float64 | Distance of the shot from the net. |
| `shot_angle` | Float64 | Angle of the shot relative to the net. |
| `scoring_chance` | Boolean | TRUE when event is a shot-type within 25 ft of the net. |
| `on_ice_home` | String | Comma-joined sorted player_ids on ice for the home team. |
| `on_ice_away` | String | Comma-joined sorted player_ids on ice for the away team. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | The feed answered 404. |
| `AssetFetchError` | The fetch failed: a non-2xx status, an empty or unparseable body, or an `Undefined Tab` / `InvalidView` sentinel. |

**Example**

```python
from sportsdataverse.pwhl import pwhl_pbp
df = pwhl_pbp(game_id=164)

# Next step

import polars as pl
df.filter(pl.col("event") == "goal").head()
```

### pwhl_player_box {#pwhl_player_box}

`pwhl_player_box(game_id: 'int', return_as_pandas: 'bool' = False) -> 'dict[str, Any]'`

PWHL player box score for a single game, skaters and goalies (fastRhockey `pwhl_player_box`).

Reads the `statviewfeed` `gameSummary` view. The return is a dict, as in fastRhockey and as
the `fastRhockey-pwhl-raw` producer reads it (`box["skaters"]` / `box["goalies"]`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int` |  | The HockeyTech game id. |
| `return_as_pandas` | `bool` | `False` | Return pandas DataFrames instead of polars. |

**Returns**

`skaters` -- one row per dressed skater, home team first: `player_id`, `first_name`, `last_name`, `position`, `team_id`, `game_id`, `league`, `toi` ("mm:ss"), `time_on_ice` (Float64 minutes), `goals`, `assists`, `points`, `shots`, `hits`, `blocked_shots`, `penalty_minutes`, `plus_minus`, `faceoff_attempts` / `faceoff_wins` / `faceoff_losses`, `faceoff_pct` (Float64, null on no attempts) and `starting` (1 = starting lineup). `goalies` -- one row per dressed goalie with the same id / name / time columns, `saves`, `goals_against`, `shots_against`, the scoring, penalty and faceoff columns and `starting`; a goalie who did not play has null `toi` / `time_on_ice`. Ids and counts are Int64. Both frames are zero-row with these columns when the reply carries no players. pandas DataFrames when `return_as_pandas` is True.

`skaters`:

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `first_name` | String | Player first name. |
| `last_name` | String | Player last name. |
| `position` | String | Player position. |
| `team_id` | Int64 | Unique team identifier. |
| `game_id` | Int64 | Unique game identifier. |
| `league` | String | League code. |
| `toi` | String | Time on ice. |
| `time_on_ice` | Float64 | Time on ice in seconds. |
| `goals` | Int64 | Goals scored. |
| `assists` | Int64 | Assists. |
| `points` | Int64 | Total points (goals + assists). |
| `shots` | Int64 | Shots on goal. |
| `hits` | Int64 | Hits. |
| `blocked_shots` | Int64 | Blocked shots. |
| `penalty_minutes` | Int64 | Penalty minutes. |
| `plus_minus` | Int64 | Plus/minus rating. |
| `faceoff_attempts` | Int64 | Faceoff attempts. |
| `faceoff_wins` | Int64 | Faceoff wins. |
| `faceoff_losses` | Int64 | Faceoff losses. |
| `faceoff_pct` | Float64 | Faceoff win percentage. |
| `starting` | Int64 | Whether the player started the game. |

`goalies`:

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `first_name` | String | Player first name. |
| `last_name` | String | Player last name. |
| `position` | String | Player position. |
| `team_id` | Int64 | Unique team identifier. |
| `game_id` | Int64 | Unique game identifier. |
| `league` | String | League code. |
| `toi` | String | Time on ice. |
| `time_on_ice` | Float64 | Time on ice in seconds. |
| `saves` | Int64 | Saves made. |
| `goals_against` | Int64 | Goals against. |
| `shots_against` | Int64 | Shots faced. |
| `goals` | Int64 | Goals scored. |
| `assists` | Int64 | Assists. |
| `points` | Int64 | Total points (goals + assists). |
| `penalty_minutes` | Int64 | Penalty minutes. |
| `faceoff_attempts` | Int64 | Faceoff attempts. |
| `faceoff_wins` | Int64 | Faceoff wins. |
| `faceoff_losses` | Int64 | Faceoff losses. |
| `faceoff_pct` | Float64 | Faceoff win percentage. |
| `starting` | Int64 | Whether the player started the game. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | The feed answered 404. |
| `AssetFetchError` | The fetch failed: a non-2xx status, an empty or unparseable body, or an `Undefined Tab` / `InvalidView` sentinel. |

**Example**

```python
from sportsdataverse.pwhl import pwhl_player_box
box = pwhl_player_box(game_id=164)
print(box["skaters"].shape, box["goalies"].shape)

# Goalies who played

import polars as pl
box["goalies"].filter(pl.col("time_on_ice").is_not_null())
```

### pwhl_player_game_log {#pwhl_player_game_log}

`pwhl_player_game_log(player_id: 'int', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

PWHL player game-by-game log.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `player_id` | `int` |  | The HockeyTech player id. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per game played: `id` (the game id), `date_played`, `home_team_code` / `visiting_team_code` and names, `player_team`, `goals`, `assists`, `points`, `plus_minus`, `shots`, `hits`, `penalty_minutes`, `ice_time_minutes_seconds`, faceoff, power-play, short-handed and shootout counts. Most counts arrive as strings. The game ID and points are integers. `shooting_percentage` is an integer for integer-only responses and a string when the feed mixes formatted percentages with integers. Returns a pandas DataFrame when `return_as_pandas` is True and a zero-row frame for a player with no games.

| col_name | type | description |
|---|---|---|
| `g_month` | String | Month the game was played. |
| `id` | Int64 | HockeyTech game ID for this appearance. |
| `home_team` | String | HockeyTech ID of the home team. |
| `visiting_team` | String | HockeyTech ID of the visiting team. |
| `date_played` | String | Date the game was played. |
| `home` | String | Whether the player's team was home. |
| `shots` | String | Shots on goal. |
| `goalie` | String | Whether the player was the goalie. |
| `home_team_code` | String | Home team abbreviation. |
| `home_team_name` | String | Home team name. |
| `home_division` | String | Home team division. |
| `visiting_team_code` | String | Visiting team abbreviation. |
| `visiting_team_name` | String | Visiting team name. |
| `visiting_division` | String | Visiting team division. |
| `goals` | String | Goals scored. |
| `ice_time_minutes_seconds` | String | Ice time in minutes and seconds. |
| `hits` | String | Hits. |
| `shots_blocked_by_player` | String | Shots blocked by the player. |
| `plusminus` | String | Plus/minus as displayed by HockeyTech. This field can be blank when plus_minus is zero. |
| `assists` | String | Assists. |
| `shootout_goals` | String | Shootout goals. |
| `shootout_attempts` | String | Shootout attempts. |
| `shootout_goals_win` | String | Game-deciding shootout goals credited to the player. |
| `shootout_shots` | String | Shootout shots recorded for the player in this game. |
| `penalty_minutes` | String | Penalty minutes. |
| `shooting_percentage` | Int64 / String | Shooting percentage. |
| `shootout_shots_percentage` | Int64 | Shootout shot percentage reported by HockeyTech for this game. |
| `points` | Int64 | Total points (goals + assists). |
| `player_team` | String | HockeyTech ID of the team the player represented in this game. |
| `plus_minus` | String | Player's plus/minus for the game. |
| `power_play_goals` | String | Power-play goals. |
| `short_handed_goals` | String | Short-handed goals. |
| `empty_net_goals` | String | Empty-net goals. |
| `insurange_goals` | String | Insurance goals credited to the player. The column preserves HockeyTech's spelling. |
| `game_winning_goals` | String | Game-winning goals. |
| `first_goals_scored` | String | Opening goals credited to the player in this game. |
| `game_tieing_goals` | String | Game-tying goals. |
| `faceoffs_taken` | String | Faceoffs taken by the player in this game. |
| `faceoffs_won` | String | Faceoffs won by the player in this game. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | The feed answered 404. |
| `AssetFetchError` | The fetch failed: a non-2xx status, an empty or unparseable body, or an `Undefined Tab` / `InvalidView` sentinel. |

**Example**

```python
from sportsdataverse.pwhl import pwhl_player_game_log
df = pwhl_player_game_log(player_id=27)

# Next step

print(df.shape)
```

### pwhl_player_info {#pwhl_player_info}

`pwhl_player_info(player_id: 'int', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

PWHL player biographical info from the `statviewfeed` `player` view.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `player_id` | `int` |  | The HockeyTech player id. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row: `player_id` and `person_id` (Int64), `first_name`, `last_name`, `name`, `jersey_number`, `position`, `shoots`, `catches`, `height`, `weight`, `birthdate`, `birth_place`, `nationality`, `player_type` ("skater" or "goalie"), `team_name` / `team_nickname` (most recent team), `image_url` and `current_season_id` (Int64). A zero-row frame of these columns when the reply carries no player. A pandas DataFrame when `return_as_pandas` is True.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | HockeyTech player id (the player_id pwhl_player_info was called with). |
| `person_id` | Int64 | HockeyTech person id; one person keeps it across player and staff records. |
| `first_name` | String | Player's first name. |
| `last_name` | String | Player's last name. |
| `name` | String | First and last name joined by a space. |
| `jersey_number` | String | Jersey number as text, on the player's most recent team. |
| `position` | String | Position code (e.g. 'LD', 'C', 'G'). |
| `shoots` | String | Shooting hand, 'L' or 'R'. |
| `catches` | String | Catching hand, 'L' or 'R' (the feed fills it for skaters too). |
| `height` | String | Height as feet'inches text (e.g. "5'11"). |
| `weight` | String | Weight in pounds as text; '0' when the feed has none. |
| `birthdate` | String | Date of birth as YYYY-MM-DD. |
| `birth_place` | String | Birthplace as 'city, region, country' text. |
| `nationality` | String | Nationality label (e.g. 'American'). |
| `player_type` | String | Player kind, 'skater' or 'goalie'. |
| `team_name` | String | Full name of the player's most recent team (e.g. 'Boston Fleet'). |
| `team_nickname` | String | Nickname of the player's most recent team (e.g. 'Fleet'). |
| `image_url` | String | URL of the player's 240x240 profile image. |
| `current_season_id` | Int64 | HockeyTech season id the feed treats as current when answering (not a season the player played). |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | The feed answered 404. |
| `AssetFetchError` | The fetch failed: a non-2xx status, an empty or unparseable body, or an `Undefined Tab` / `InvalidView` sentinel. |

**Example**

```python
from sportsdataverse.pwhl import pwhl_player_info
df = pwhl_player_info(player_id=12)
print(df.select("player_id", "name", "position", "team_name"))

# As pandas

pdf = pwhl_player_info(player_id=12, return_as_pandas=True)
```

### pwhl_player_search {#pwhl_player_search}

`pwhl_player_search(name: 'str', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Search for PWHL players by name.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `name` | `str` |  | The search text, matched against player names. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per matching player (the `*_id` columns Int64, the rest String): `person_id`, `player_id`, `first_name` / `last_name`, `position`, `shoots` / `catches`, `height` / `weight`, `birthdate` and birthplace, `last_team_name` / `last_team_code`, `role_name`, `active`, `last_active_date` and the match `score`. A pandas DataFrame when `return_as_pandas` is True.

| col_name | type | description |
|---|---|---|
| `person_id` | Int64 | Unique person identifier. |
| `player_id` | Int64 | Unique player identifier. |
| `active` | String | Whether athlete is currently active. |
| `first_name` | String | Player first name. |
| `last_name` | String | Player last name. |
| `phonetic_name` | String | Phonetic spelling of the player name. |
| `shoots` | String | Shooting hand. |
| `catches` | String | Catching hand (goalies). |
| `height` | String | Player height in inches. |
| `weight` | String | Player weight in pounds. |
| `rawbirthdate` | String | Player's birth date as a raw string in the format returned by the PWHL HockeyTech API, typically YYYY-MM-DD. |
| `birthdate` | String | Date of birth. |
| `birthtown` | String | Player birth town. |
| `birthprov` | String | Player birth province/state. |
| `birthcntry` | String | Player birth country. |
| `team_id` | Int64 | Unique team identifier. |
| `jersey_number` | String | Jersey number. |
| `role_id` | Int64 | Id of the person's role in the HockeyTech person record ('1' = 'Player' in the captures): player or staff, not a playing position (see position). |
| `season_id` | Int64 | Season identifier. |
| `role_name` | String | Label of the person's role in the HockeyTech person record (e.g. 'Player'), not a playing position (see position). |
| `all_roles` | String | Pipe- or comma-delimited string listing every positional or roster role associated with the player in the PWHL HockeyTech system. |
| `last_team_name` | String | Full name of the PWHL team on which the player most recently appeared. |
| `last_team_code` | String | Short abbreviation code for the PWHL team on which the player most recently appeared. |
| `division` | String | Division identifier. |
| `position` | String | Player position. |
| `profile_image` | String | File name of the player's profile photo, not a URL (e.g. '7dea378a91cedc9d5d14b1222802322c.jpg'). |
| `score` | String | Search relevance score of the match as a decimal string (e.g. '5.911529541015625'), not a game score. |
| `last_active_date` | String | Date (YYYY-MM-DD) the feed reports the person as last active; for the active players captured it equals the capture date, so it is not the date of the player's last game. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | The feed answered 404. |
| `AssetFetchError` | The fetch failed: a non-2xx status, an empty or unparseable body, or an `Undefined Tab` / `InvalidView` sentinel. |

**Example**

```python
from sportsdataverse.pwhl import pwhl_player_search
df = pwhl_player_search(name="Poulin")

# Next step

df.select("player_id", "first_name", "last_name")
```

### pwhl_player_stats {#pwhl_player_stats}

`pwhl_player_stats(player_id: 'int', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

PWHL player season stats across all seasons.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `player_id` | `int` |  | The HockeyTech player id. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per season (and team) the player played: `season_id`, `season_name`, `playoff`, `team_id` / `team_name` / `team_code`, `games_played`, `goals`, `assists`, `points`, `plus_minus`, `penalty_minutes`, power-play / short-handed / shootout splits, `shots`, `faceoff_wins` / `faceoff_attempts`, `ice_time` and `stat_type`. `season_id` and `team_id` are Int64; the rest are String, as the feed ships them. A pandas DataFrame when `return_as_pandas` is True.

| col_name | type | description |
|---|---|---|
| `season_id` | Int64 | Season identifier. |
| `season_name` | String | Full season name (e.g., "2024-25 Regular Season"). |
| `shortname` | String | Player short name. |
| `playoff` | String | Whether the row is playoff statistics. |
| `career` | String | Whether this is a career-stats season. |
| `sopt_track_faceoffs` | String | Flag indicating whether faceoff tracking is enabled for this player's statistical record in the HockeyTech system. |
| `max_start_date` | String | Latest game start date for the season. |
| `veteran_status` | String | Player veteran status. |
| `veteran` | String | Whether the player is a veteran. |
| `jersey_number` | String | Jersey number. |
| `goals` | String | Goals scored. |
| `games_played` | String | Games played. |
| `assists` | String | Assists. |
| `points` | String | Total points (goals + assists). |
| `plus_minus` | String | Plus/minus rating. |
| `penalty_minutes` | String | Penalty minutes. |
| `power_play_goals` | String | Power-play goals. |
| `power_play_assists` | String | Power-play assists. |
| `shots` | String | Shots on goal. |
| `shootout_attempts` | String | Shootout attempts. |
| `shootout_goals` | String | Shootout goals. |
| `shootout_percentage` | String | Shootout scoring percentage. |
| `shooting_percentage` | String | Shooting percentage. |
| `shootout_winning_goals` | String | Shootout game-winning goals. |
| `points_per_game` | String | Points per game. |
| `short_handed_goals` | String | Short-handed goals. |
| `short_handed_assists` | String | Short-handed assists. |
| `game_winning_goals` | String | Game-winning goals. |
| `game_tieing_goals` | String | Game-tying goals. |
| `faceoff_wins` | String | Faceoff wins. |
| `faceoff_attempts` | String | Faceoff attempts. |
| `faceoff_pct` | String | Faceoff win percentage. |
| `hits` | String | Hits. |
| `team_name` | String | Team name. |
| `team_code` | String | Team abbreviation. |
| `team_city` | String | Team city. |
| `team_nickname` | String | Team nickname. |
| `team_id` | Int64 | Unique team identifier. |
| `active` | String | Whether athlete is currently active. |
| `first_goals` | String | First goals of a game. |
| `insurance_goals` | String | Insurance goals. |
| `overtime_goals` | String | Overtime goals. |
| `unassisted_goals` | String | Unassisted goals. |
| `empty_net_goals` | String | Empty-net goals. |
| `penalty_minutes_per_game` | String | Penalty minutes per game. |
| `division` | String | Division identifier. |
| `ice_time` | String | Total ice time. |
| `ice_time_minutes_seconds` | String | Ice time in minutes and seconds. |
| `shots_blocked_by_player` | String | Shots blocked by the player. |
| `stat_type` | String | Statistic type ("regular"/"playoff"). |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | The feed answered 404. |
| `AssetFetchError` | The fetch failed: a non-2xx status, an empty or unparseable body, or an `Undefined Tab` / `InvalidView` sentinel. |

**Example**

```python
from sportsdataverse.pwhl import pwhl_player_stats
df = pwhl_player_stats(player_id=27)

# Next step

df.select("season_name", "games_played", "points")
```

### pwhl_player_toi {#pwhl_player_toi}

`pwhl_player_toi(game_id: 'int', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Per-player time-on-ice totals for a single PWHL game.

Fetches shifts via `pwhl_game_shifts` then aggregates via
`~sportsdataverse.hockeytech._analytics.player_toi`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int` |  | HockeyTech game identifier (integer or string). |
| `return_as_pandas` | `bool` | `False` | If `True`, return a `pandas.DataFrame` instead of a `polars.DataFrame`. |

**Returns**

One row per player with `player_id`, `first_name`, `last_name`, `toi_seconds`, `num_shifts`, `avg_shift_s`, sorted by `toi_seconds` descending. When no shift for a player has both clock readings, their total and average are unknown.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `first_name` | String | Player first name. |
| `last_name` | String | Player last name. |
| `toi_seconds` | Float64 | Total time on ice for the PWHL player during the game or reporting period, recorded in seconds. |
| `num_shifts` | Int64 | Total number of shifts the player took during the game or reporting period. |
| `avg_shift_s` | Float64 | Average duration of a single shift for the player during the game or reporting period, measured in seconds. |

### pwhl_playoff_bracket {#pwhl_playoff_bracket}

`pwhl_playoff_bracket(season: 'int | None' = None, season_id: 'int | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

PWHL playoff bracket for a given season.

With neither `season` nor `season_id`, the newest season that has playoffs:
the newest season overall is usually still before its playoffs, with no bracket.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int \| None` | `None` | Season as an END year (2026 = the 2025-26 season). |
| `season_id` | `int \| None` | `None` | The HockeyTech playoff season id, when it is already known. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per playoff series: `round` / `round_name` / `round_type_name`, `series_letter` / `series_name`, `team1` / `team2` (team ids), `team1_wins` / `team2_wins` (Int64), `winner` (the winning team id, but the feed often leaves it empty even after a series ends, so read the result from the win counts), `feeder_series1` / `feeder_series2`, and `games` (a list of structs, one per game: ids, both teams, goal counts, status, date). A pandas DataFrame when `return_as_pandas` is True.

| col_name | type | description |
|---|---|---|
| `round` | String | Round in the playoff bracket |
| `round_name` | String | Round label |
| `season_id` | Int64 | HockeyTech season identifier |
| `round_type_id` | Int64 | Round type identifier |
| `round_type_name` | String | Round type label |
| `series_letter` | String | Letter identifying this series |
| `series_name` | String | Series label |
| `series_logo` | String | Series logo from the feed |
| `active` | String | Active flag supplied by the feed |
| `feeder_series1` | String | First series feeding this matchup |
| `feeder_series2` | String | Second series feeding this matchup |
| `team1` | String | First team identifier |
| `team2` | String | Second team identifier |
| `content_en` | String | English series text |
| `content_fr` | String | French series text |
| `winner` | String | Winning team identifier, sometimes blank after a completed series |
| `games` | List | Nested game records with teams, scores, dates and status |
| `team1_wins` | Int64 | Games won by the first team |
| `team2_wins` | Int64 | Games won by the second team |
| `ties` | Int64 | Tied games in this series |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | The seasons feed lists no playoff season, or the feed answered 404. |
| `AssetFetchError` | The fetch failed: a non-2xx status, an empty or unparseable body, or an `Undefined Tab` / `InvalidView` sentinel. |

**Example**

```python
from sportsdataverse.pwhl import pwhl_playoff_bracket
df = pwhl_playoff_bracket(season=2025)

# Next step

print(df.shape)
```
