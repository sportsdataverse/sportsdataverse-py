---
title: "PWHL — additional Python functions — HockeyTech / LeagueStat: game_corsi–shooting_talent"
sidebar_label: "HockeyTech / LeagueStat: game_corsi–shooting_talent"
sidebar_position: 2
description: "PWHL — additional Python functions — HockeyTech / LeagueStat: game_corsi–shooting_talent — function reference in sdv-py, the SportsDataverse Python package."
---
# PWHL — additional Python functions — HockeyTech / LeagueStat: game_corsi–shooting_talent

### pwhl_game_corsi {#pwhl_game_corsi}

`pwhl_game_corsi(game_id: 'int', return_as_pandas: 'bool' = False) -> "'Union[pl.DataFrame, pd.DataFrame]'"`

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

`pwhl_game_info(game_id: 'int', return_as_pandas: 'bool' = False) -> 'Any'`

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

`pwhl_game_shifts(game_id: 'int', return_as_pandas: 'bool' = False) -> "'Union[pl.DataFrame, pd.DataFrame]'"`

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

### pwhl_goalie_gsax {#pwhl_goalie_gsax}

`pwhl_goalie_gsax(pbp: 'pl.DataFrame', shifts: 'pl.DataFrame', *, model_dir: "'str | None'" = None, xg_model: 'Any' = None, **kwargs: 'Any') -> "'pl.DataFrame | pd.DataFrame'"`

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

`pwhl_leaders(season: 'Optional[int]' = None, season_id: 'Optional[int]' = None, return_as_pandas: 'bool' = False) -> 'Any'`

PWHL statistical leaders for a given season.

NOTE: the `leadersExtended` endpoint uses `season_id` (integer) to filter
by season, not `season` (name string). The resolved integer is passed as the
`season_id` param so historical-season requests return results.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `Optional[int]` | `None` | Season as an END year (2026 = the 2025-26 season). Defaults to the newest regular season when neither `season` nor `season_id` is given. |
| `season_id` | `Optional[int]` | `None` | The HockeyTech season id, when it is already known. |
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

`pwhl_line_games(pbp: 'pl.DataFrame', shifts: 'pl.DataFrame', positions: 'pl.DataFrame', *, xg_model: 'Any' = None, return_as_pandas: 'bool' = False) -> "'pl.DataFrame | pd.DataFrame'"`

PWHL forward trios and defence pairs at 5v5, per game -- shim over `nhl_line_games`.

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
| `game_id` | Int64 | Game id. |
| `team_abbr` | String | The line's team. |
| `opponent_abbr` | String | The other team. |
| `is_home` | Boolean | True for the home team. |
| `line_type` | String | line for three forwards, pair for two defenders. |
| `line_id` | String | The players' ids in ascending order, joined by a hyphen. |
| `ice_time` | Int64 | Seconds the line spent on the ice together at 5v5. |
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

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `pbp` is not a HockeyTech frame, or a column the calculation needs is missing. |

**Example**

```python
from sportsdataverse.pwhl import load_pwhl_pbp, load_pwhl_rosters, load_pwhl_shifts, pwhl_line_games
lines = pwhl_line_games(load_pwhl_pbp(2025), load_pwhl_shifts(2025), load_pwhl_rosters(2025))
lines.group_by("line_id").agg(pl.col("ice_time").sum()).sort("ice_time").tail()
```

### pwhl_pbp {#pwhl_pbp}

`pwhl_pbp(game_id: 'int', return_as_pandas: 'bool' = False) -> 'Any'`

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
| `game_season` | Int64 | Season (concluding year, YYYY). |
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

`pwhl_player_game_log(player_id: 'int', return_as_pandas: 'bool' = False) -> 'Any'`

PWHL player game-by-game log.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `player_id` | `int` |  | The HockeyTech player id. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per game played: `id` (the game id), `date_played`, `home_team_code` / `visiting_team_code` and names, `player_team`, `goals`, `assists`, `points`, `plus_minus`, `shots`, `hits`, `penalty_minutes`, `ice_time_minutes_seconds`, faceoff, power-play, short-handed and shootout counts. Counts arrive as strings except `points` and the percentages (Int64). A pandas DataFrame when `return_as_pandas` is True; a zero-row frame for a player with no games.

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

`pwhl_player_info(player_id: 'int', return_as_pandas: 'bool' = False) -> 'Any'`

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

`pwhl_player_search(name: 'str', return_as_pandas: 'bool' = False) -> 'Any'`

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

`pwhl_player_stats(player_id: 'int', return_as_pandas: 'bool' = False) -> 'Any'`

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

`pwhl_player_toi(game_id: 'int', return_as_pandas: 'bool' = False) -> "'Union[pl.DataFrame, pd.DataFrame]'"`

Per-player time-on-ice totals for a single PWHL game.

Fetches shifts via `pwhl_game_shifts` then aggregates via
`~sportsdataverse.hockeytech._analytics.player_toi`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int` |  | HockeyTech game identifier (integer or string). |
| `return_as_pandas` | `bool` | `False` | If `True`, return a `pandas.DataFrame` instead of a `polars.DataFrame`. |

**Returns**

One row per player with `player_id`, `first_name`, `last_name`, `toi_seconds`, `num_shifts`, `avg_shift_s`, sorted by `toi_seconds` descending.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `first_name` | String | Player first name. |
| `last_name` | String | Player last name. |
| `toi_seconds` | Float64 | Total time on ice for the PWHL player during the game or reporting period, recorded in seconds. |
| `num_shifts` | Int64 | Total number of shifts the player took during the game or reporting period. |
| `avg_shift_s` | Float64 | Average duration of a single shift for the player during the game or reporting period, measured in seconds. |

### pwhl_playoff_bracket {#pwhl_playoff_bracket}

`pwhl_playoff_bracket(season: 'Optional[int]' = None, season_id: 'Optional[int]' = None, return_as_pandas: 'bool' = False) -> 'Any'`

PWHL playoff bracket for a given season.

With neither `season` nor `season_id`, the newest season that has playoffs:
the newest season overall is usually still before its playoffs, with no bracket.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `Optional[int]` | `None` | Season as an END year (2026 = the 2025-26 season). |
| `season_id` | `Optional[int]` | `None` | The HockeyTech playoff season id, when it is already known. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per playoff series: `round` / `round_name` / `round_type_name`, `series_letter` / `series_name`, `team1` / `team2` (team ids), `team1_wins` / `team2_wins` (Int64), `winner` (the winning team id, but the feed often leaves it empty even after a series ends, so read the result from the win counts), `feeder_series1` / `feeder_series2`, and `games` (a list of structs, one per game: ids, both teams, goal counts, status, date). A pandas DataFrame when `return_as_pandas` is True.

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

### pwhl_schedule {#pwhl_schedule}

`pwhl_schedule(season: 'Optional[int]' = None, season_id: 'Optional[int]' = None, return_as_pandas: 'bool' = False) -> 'Any'`

PWHL schedule — one row per game of one season (matches fastRhockey `pwhl_schedule`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `Optional[int]` | `None` | Season as an END year (2026 = the 2025-26 season). Defaults to the newest regular season when neither `season` nor `season_id` is given. |
| `season_id` | `Optional[int]` | `None` | The HockeyTech season id, when it is already known. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per game: `game_id`, `game_date`, `game_status`, `home_team` / `home_team_id` / `home_score`, `away_team` / `away_team_id` / `away_score`, `venue`, `season_id` and `game_type`; the `*_id` columns are Int64, the rest String. Only the requested season's games: a regular season, its playoffs and its preseason are separate season ids, so pass `season_id` (from `pwhl_season_id()`) for the playoffs. A pandas DataFrame when `return_as_pandas` is True.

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
| `NoDataError` | The feed answered 404, or, with no season given, the seasons feed lists no regular season. |
| `AssetFetchError` | The fetch failed: a non-2xx status, an empty or unparseable body, or an `Undefined Tab` / `InvalidView` sentinel. |
| `ValueError` | No season matches `season`. |

**Example**

```python
from sportsdataverse.pwhl import pwhl_schedule
df = pwhl_schedule(season=2025)

# Next step

import polars as pl
df.filter(pl.col("game_status") == "Final").head()
```

### pwhl_scorebar {#pwhl_scorebar}

`pwhl_scorebar(return_as_pandas: 'bool' = False) -> 'Any'`

PWHL live scorebar (today ± 3 days).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per game in the window, as the feed ships it (`id` and the `*_id` columns Int64, the rest String): `id`, `season_id`, `game_date` / `game_date_iso8601`, `scheduled_time`, `home_id` / `home_code` / `home_long_name` / `home_goals`, the same `visitor_*` columns, `period`, `game_clock`, `game_status` / `game_status_string`, `venue_name`, both teams' records, and broadcast URLs. A pandas DataFrame when `return_as_pandas` is True.

| col_name | type | description |
|---|---|---|
| `id` | Int64 | HockeyTech game id, the game_id the single-game functions (pwhl_pbp, pwhl_game_summary) take. |
| `season_id` | Int64 | Season identifier. |
| `league_id` | Int64 | HockeyTech league id of the game within the feed (e.g. '1'; AHL '4', SJHL '3'); not always the league_id the standings call sends. |
| `game_number` | String | Game number within the schedule. |
| `game_letter` | String | Playoff-series letter (A, B, C, ... one per series), set on every playoff game and empty on regular-season games. |
| `game_type` | String | Game type the row belongs to. |
| `quick_score` | String | Unused by the feed: '0' in every captured row (final and scheduled games, 17 leagues), never a score. |
| `date` | String | Game date as YYYY-MM-DD (date only, no time). |
| `flo_core_event_id` | Int64 | FloSports core event identifier linking this PWHL game to its FloSports broadcast event record. |
| `flo_live_event_id` | Int64 | FloSports live-stream event identifier for this PWHL game. |
| `game_date` | String | Game date. |
| `game_date_iso8601` | String | Scheduled start as an ISO 8601 date-time with UTC offset (e.g. '2023-12-04T13:00:00-05:00'). |
| `scheduled_time` | String | Raw scheduled start time for the game as returned by the HockeyTech feed, typically in HH:MM:SS format. |
| `scheduled_formatted_time` | String | Human-readable local game start time string formatted for display (e.g., "7:00 PM ET"). |
| `timezone` | String | Time zone of the scheduled start as a tz database name (e.g. 'Canada/Eastern'). |
| `ticket_url` | String | URL to the official ticketing page where fans can purchase tickets for this game. |
| `home_id` | Int64 | HockeyTech team id of the home team (the team_id of pwhl_teams, e.g. '1' = Boston), not an ESPN id. |
| `home_code` | String | Short team code (abbreviation) for the home team (e.g., "BOS", "MIN"). |
| `home_city` | String | City name of the home team (e.g. 'Boston', 'Minnesota'). |
| `home_nickname` | String | Franchise nickname for the home team (e.g., "Fleet", "Frost"). |
| `home_long_name` | String | Full name including city and franchise for the home team (e.g., "Boston Fleet"). |
| `home_division` | String | Home team division. |
| `home_goals` | String | Goals scored by the home team in the game so far; the final score once game_status is '4'. |
| `home_audio_url` | String | URL of the home-team radio or audio broadcast stream for this game. |
| `home_video_url` | String | URL of the home-team video broadcast stream for this game. |
| `home_webcast_url` | String | URL of the home-team webcast for online viewing of this game. |
| `visitor_id` | Int64 | HockeyTech team identifier for the visiting team in this game. |
| `visitor_code` | String | Short team code (abbreviation) for the visiting team (e.g., "NYR", "OTT"). |
| `visitor_city` | String | City name of the visiting team (e.g., "New York", "Ottawa"). |
| `visitor_nickname` | String | Franchise nickname for the visiting team (e.g., "Charge", "Sceptres"). |
| `visitor_long_name` | String | Full name including city and franchise for the visiting team (e.g., "Ottawa Charge"). |
| `visiting_division` | String | Visiting team division. |
| `visitor_goals` | String | Number of goals scored by the visiting team at the current point in the game. |
| `visitor_audio_url` | String | URL of the visiting-team radio or audio broadcast stream for this game. |
| `visitor_video_url` | String | URL of the visiting-team video broadcast stream for this game. |
| `visitor_webcast_url` | String | URL of the visiting-team webcast for online viewing of this game. |
| `period` | String | Period number. |
| `period_name_short` | String | Abbreviated name of the current or final game period (e.g., "3rd", "OT"). |
| `period_name_long` | String | Verbose name of the current or final game period (e.g., "Third Period", "Overtime"). |
| `game_clock` | String | Game clock as reported by the HockeyTech scorebar feed, a text string showing the time in the current or final period. |
| `game_summary_url` | String | Game-summary link target, not a full URL: the bare game id in some leagues (e.g. PWHL '74') and a site-relative path in others (e.g. '/game-center/?game_id=4896'). |
| `home_wins` | String | Home team's wins in its record for this game's season (season_id) as the feed reports it when fetched: the same value on every row of that team-season, not the record as of the game date. |
| `home_regulation_losses` | String | Home team's regulation losses in its record for this game's season (season_id) as the feed reports it when fetched: the same value on every row of that team-season, not the record as of the game date. |
| `home_ot_losses` | String | Home team's overtime losses in its record for this game's season (season_id) as the feed reports it when fetched: the same value on every row of that team-season, not the record as of the game date. |
| `home_shootout_losses` | String | Home team's shootout losses in its record for this game's season (season_id) as the feed reports it when fetched: the same value on every row of that team-season, not the record as of the game date. |
| `visitor_wins` | String | Visiting team's wins in its record for this game's season (season_id) as the feed reports it when fetched: the same value on every row of that team-season, not the record as of the game date. |
| `visitor_regulation_losses` | String | Visiting team's regulation losses in its record for this game's season (season_id) as the feed reports it when fetched: the same value on every row of that team-season, not the record as of the game date. |
| `visitor_ot_losses` | String | Visiting team's overtime losses in its record for this game's season (season_id) as the feed reports it when fetched: the same value on every row of that team-season, not the record as of the game date. |
| `visitor_shootout_losses` | String | Visiting team's shootout losses in its record for this game's season (season_id) as the feed reports it when fetched: the same value on every row of that team-season, not the record as of the game date. |
| `game_status` | String | Numeric game-status code as text: '1' for a scheduled game, '4' for a final. The label is in game_status_string ('Final', or the start time of a scheduled game). |
| `intermission` | String | Flag or string indicating whether the game is currently in an intermission period. |
| `game_status_string` | String | Short status label for the game's current state (e.g., "Final", "In Progress", "Scheduled"). |
| `game_status_string_long` | String | Verbose status description for the game's current state, including period or overtime context. |
| `ord` | String | Ordinal sort key used by the HockeyTech scorebar feed to order games within a day. |
| `venue_name` | String | Name of the venue. |
| `venue_location` | String | City and/or arena name indicating the physical location where the game is played. |
| `league_name` | String | League name. |
| `league_code` | String | Short code identifying the league for this scorebar record (e.g., "PWHL"). |
| `time_tbd` | String | Scorebar flag string named for a to-be-determined start time; '0' in every sampled row, so the non-zero case was not observed. |
| `date_tbd` | String | Scorebar flag string named for a to-be-determined game date; '0' in every sampled row, so the non-zero case was not observed. |
| `timezone_short` | String | Abbreviated timezone label for the game's scheduled start time (e.g., "ET", "CT"). |
| `home_logo` | String | Home team logo URL. |
| `visitor_logo` | String | URL of the logo image for the visiting team. |
| `flo_hockey_url` | String | URL to the FloHockey streaming page for this PWHL game. |
| `combined_client_code` | String | Combined league-and-client identifier string used by the HockeyTech feed to distinguish multi-tenant deployments. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | The feed answered 404. |
| `AssetFetchError` | The fetch failed: a non-2xx status, an empty or unparseable body, or an `Undefined Tab` / `InvalidView` sentinel. |

**Example**

```python
from sportsdataverse.pwhl import pwhl_scorebar
df = pwhl_scorebar()

# Next step

print(df.shape)
```

### pwhl_shooting_talent {#pwhl_shooting_talent}

`pwhl_shooting_talent(shots: 'pl.DataFrame', positions: "'pl.DataFrame | None'" = None, *, priors: "'dict[str, tuple[float, float]] | None'" = None, return_as_pandas: 'bool' = False) -> "'pl.DataFrame | pd.DataFrame'"`

`nhl_shooting_talent` with priors fitted on the PWHL's own shooters.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `shots` | `DataFrame` |  | `pwhl_shot_value` output, ideally several seasons. |
| `positions` | `DataFrame \| None` | `None` | a frame with `player_id` and `position`; everyone counts as a forward when `None`. |
| `priors` | `dict[str, tuple[float, float]] \| None` | `None` | `{"F": (k, mean), "D": (k, mean)}` to use instead of the fitted ones. |
| `return_as_pandas` | `bool` | `False` | return a pandas DataFrame instead of polars. |

**Returns**

the schema of `nhl_shooting_talent`, one row per shooter, best first.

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

**Example**

```python
from sportsdataverse.pwhl import load_pwhl_pbp, pwhl_shooting_talent, pwhl_shot_value
pwhl_shooting_talent(pwhl_shot_value(load_pwhl_pbp([2024, 2025, 2026]))).head(10)
```
