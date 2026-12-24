---
title: "PWHL — additional Python functions — HockeyTech / LeagueStat: scorebar–team_games"
sidebar_label: "HockeyTech / LeagueStat: scorebar–team_games"
sidebar_position: 3
description: "PWHL — additional Python functions — HockeyTech / LeagueStat: scorebar–team_games — function reference in sdv-py, the SportsDataverse Python package."
---
# PWHL — additional Python functions — HockeyTech / LeagueStat: scorebar–team_games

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

### pwhl_shot_shift_context {#pwhl_shot_shift_context}

`pwhl_shot_shift_context(pbp: 'pl.DataFrame', shifts: 'pl.DataFrame', positions: 'pl.DataFrame', *, xg_model: 'Any' = None, return_as_pandas: 'bool' = False) -> "'pl.DataFrame | pd.DataFrame'"`

How long both PWHL sides had been on the ice at each shot -- shim over `nhl_shot_shift_context`.

A short-handed goal frees the penalised player here, the league's own rule. The league's chart has the shooter off
the ice at about one shot in nine (2024-25 and 2025-26), and `shooter_time_on_ice` is null there.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | a `load_pwhl_pbp` frame. |
| `shifts` | `DataFrame` |  | the `load_pwhl_shifts` frame of the same games. |
| `positions` | `DataFrame` |  | a frame with `player_id` and `position`, such as `load_pwhl_rosters`. |
| `xg_model` | `Any` | `None` | a fitted `PwhlCoordXGModel`; `None` fits one on `pbp`. |
| `return_as_pandas` | `bool` | `False` | return a pandas DataFrame instead of polars. |

**Returns**

the schema of `nhl_shot_shift_context`, one row per shot.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | The league's id for the game. |
| `event_id` | Int64 | Event id of the shot. |
| `shooter_time_on_ice` | Int64 | Seconds since the shooter came on; null when the shift chart lacks them. |
| `time_since_faceoff` | Int64 | Seconds since the last faceoff. |
| `for_forwards` | Int64 | Forwards the shooting side had on the ice. |
| `for_defence` | Int64 | Defenders the shooting side had on the ice. |
| `against_forwards` | Int64 | Forwards the defending side had on the ice. |
| `against_defence` | Int64 | Defenders the defending side had on the ice. |
| `for_average_time_on_ice` | Float64 | Average time on the ice, in seconds, of the shooting side's skaters. |
| `for_max_time_on_ice` | Int64 | Longest time on the ice, in seconds, of the shooting side's skaters. |
| `for_min_time_on_ice` | Int64 | Shortest time on the ice, in seconds, of the shooting side's skaters. |
| `for_forwards_average_time_on_ice` | Float64 | Average time on the ice, in seconds, of the shooting side's forwards. |
| `for_forwards_max_time_on_ice` | Int64 | Longest time on the ice, in seconds, of the shooting side's forwards. |
| `for_forwards_min_time_on_ice` | Int64 | Shortest time on the ice, in seconds, of the shooting side's forwards. |
| `for_defence_average_time_on_ice` | Float64 | Average time on the ice, in seconds, of the shooting side's defenders. |
| `for_defence_max_time_on_ice` | Int64 | Longest time on the ice, in seconds, of the shooting side's defenders. |
| `for_defence_min_time_on_ice` | Int64 | Shortest time on the ice, in seconds, of the shooting side's defenders. |
| `against_average_time_on_ice` | Float64 | Average time on the ice, in seconds, of the defending side's skaters. |
| `against_max_time_on_ice` | Int64 | Longest time on the ice, in seconds, of the defending side's skaters. |
| `against_min_time_on_ice` | Int64 | Shortest time on the ice, in seconds, of the defending side's skaters. |
| `against_forwards_average_time_on_ice` | Float64 | Average time on the ice, in seconds, of the defending side's forwards. |
| `against_forwards_max_time_on_ice` | Int64 | Longest time on the ice, in seconds, of the defending side's forwards. |
| `against_forwards_min_time_on_ice` | Int64 | Shortest time on the ice, in seconds, of the defending side's forwards. |
| `against_defence_average_time_on_ice` | Float64 | Average time on the ice, in seconds, of the defending side's defenders. |
| `against_defence_max_time_on_ice` | Int64 | Longest time on the ice, in seconds, of the defending side's defenders. |
| `against_defence_min_time_on_ice` | Int64 | Shortest time on the ice, in seconds, of the defending side's defenders. |
| `shooter_time_on_ice_since_faceoff` | Int64 | Seconds since the shooter came on, or since the last faceoff when that is later. |
| `for_average_time_on_ice_since_faceoff` | Float64 | Average time on the ice, in seconds, of the shooting side's skaters, counted from the last faceoff when that is later. |
| `for_max_time_on_ice_since_faceoff` | Int64 | Longest time on the ice, in seconds, of the shooting side's skaters, counted from the last faceoff when that is later. |
| `for_min_time_on_ice_since_faceoff` | Int64 | Shortest time on the ice, in seconds, of the shooting side's skaters, counted from the last faceoff when that is later. |
| `for_forwards_average_time_on_ice_since_faceoff` | Float64 | Average time on the ice, in seconds, of the shooting side's forwards, counted from the last faceoff when that is later. |
| `for_forwards_max_time_on_ice_since_faceoff` | Int64 | Longest time on the ice, in seconds, of the shooting side's forwards, counted from the last faceoff when that is later. |
| `for_forwards_min_time_on_ice_since_faceoff` | Int64 | Shortest time on the ice, in seconds, of the shooting side's forwards, counted from the last faceoff when that is later. |
| `for_defence_average_time_on_ice_since_faceoff` | Float64 | Average time on the ice, in seconds, of the shooting side's defenders, counted from the last faceoff when that is later. |
| `for_defence_max_time_on_ice_since_faceoff` | Int64 | Longest time on the ice, in seconds, of the shooting side's defenders, counted from the last faceoff when that is later. |
| `for_defence_min_time_on_ice_since_faceoff` | Int64 | Shortest time on the ice, in seconds, of the shooting side's defenders, counted from the last faceoff when that is later. |
| `against_average_time_on_ice_since_faceoff` | Float64 | Average time on the ice, in seconds, of the defending side's skaters, counted from the last faceoff when that is later. |
| `against_max_time_on_ice_since_faceoff` | Int64 | Longest time on the ice, in seconds, of the defending side's skaters, counted from the last faceoff when that is later. |
| `against_min_time_on_ice_since_faceoff` | Int64 | Shortest time on the ice, in seconds, of the defending side's skaters, counted from the last faceoff when that is later. |
| `against_forwards_average_time_on_ice_since_faceoff` | Float64 | Average time on the ice, in seconds, of the defending side's forwards, counted from the last faceoff when that is later. |
| `against_forwards_max_time_on_ice_since_faceoff` | Int64 | Longest time on the ice, in seconds, of the defending side's forwards, counted from the last faceoff when that is later. |
| `against_forwards_min_time_on_ice_since_faceoff` | Int64 | Shortest time on the ice, in seconds, of the defending side's forwards, counted from the last faceoff when that is later. |
| `against_defence_average_time_on_ice_since_faceoff` | Float64 | Average time on the ice, in seconds, of the defending side's defenders, counted from the last faceoff when that is later. |
| `against_defence_max_time_on_ice_since_faceoff` | Int64 | Longest time on the ice, in seconds, of the defending side's defenders, counted from the last faceoff when that is later. |
| `against_defence_min_time_on_ice_since_faceoff` | Int64 | Shortest time on the ice, in seconds, of the defending side's defenders, counted from the last faceoff when that is later. |
| `for_penalty_length` | Int64 | Seconds of the shooting side's penalty that ends first; 0 when it is serving none. |
| `for_penalty_time_left` | Int64 | Seconds left of the shooting side's penalty that ends first; 0 when it is serving none. |
| `against_penalty_length` | Int64 | Seconds of the defending side's penalty that ends first; 0 when it is serving none. |
| `against_penalty_time_left` | Int64 | Seconds left of the defending side's penalty that ends first; 0 when it is serving none. |
| `rest_difference` | Float64 | The shooting side's average time on the ice since the faceoff less the defending side's; below zero, the defence is the more tired. |
| `change_difference` | Int64 | The time on the ice since the faceoff of the shooting side's freshest skater less that of the defending side's. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `pbp` is not a HockeyTech frame, or a column the calculation needs is missing. |

**Example**

```python
from sportsdataverse.pwhl import load_pwhl_pbp, load_pwhl_rosters, load_pwhl_shifts, pwhl_shot_shift_context
pwhl_shot_shift_context(load_pwhl_pbp(2025), load_pwhl_shifts(2025), load_pwhl_rosters(2025))
```

### pwhl_shot_value {#pwhl_shot_value}

`pwhl_shot_value(pbp: 'pl.DataFrame', *, model_dir: "'str | None'" = None, xg_model: 'Any' = None, return_as_pandas: 'bool' = False) -> "'pl.DataFrame | pd.DataFrame'"`

PWHL shot rows with danger, rebound, outcome, flurry and score-adjusted xG -- shim over `nhl_shot_value`.

The rows feed `nhl_shot_value_summary` and `nhl_deserve_to_win` unchanged. Three things differ from the NHL.
The feed has no missed shots, so unblocked attempts are shots on goal. It has no whistle rows, so `outcome` is
never `frozen`; `stopped` is a faceoff or a penalty within 3 seconds. The 5v5 score and venue weights are
the NHL's: PWHL teams' share of attempts by score, 2023-24 to 2026-27, is within two standard errors of them.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | a `load_pwhl_pbp` frame (adapted, see the module docstring) or a frame already shaped like `load_nhl_pbp_full`. |
| `model_dir` | `str \| None` | `None` | booster directory for NHL-shaped input (the borrowed NHL xG boosters). |
| `xg_model` | `Any` | `None` | a fitted `PwhlCoordXGModel` scoring HockeyTech input; `None` fits one on `pbp`. |
| `return_as_pandas` | `bool` | `False` | return a pandas DataFrame instead of polars. |

**Returns**

the schema of `nhl_shot_value`, one row per attempt.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | The league's id for the game. |
| `event_id` | Int64 | Event id, unique within a game. |
| `season` | Int64 | Season as its two years, 20252026 for 2025-26. |
| `period` | Int64 | Period number; 4 is overtime and 5 the shootout of a regular-season game. |
| `period_type` | String | REGULAR, OVERTIME or SHOOTOUT. |
| `game_seconds` | Int64 | Seconds played since the opening faceoff. |
| `event_type` | String | SHOT, MISSED_SHOT, GOAL or BLOCKED_SHOT. |
| `team_abbr` | String | Team that took the attempt, for a blocked shot too. |
| `opponent_abbr` | String | Team the attempt was taken against. |
| `is_home` | Boolean | True when the home team took the attempt. |
| `shooter_id` | Int64 | Player id of the shooter. |
| `goalie_id` | Int64 | Player id of the opponent's goalie; null when the net was empty. |
| `strength_state` | String | Skaters on the ice, the shooting team's first (5v4). |
| `empty_net` | Boolean | True when the net shot at had no goalie. |
| `score_diff` | Int64 | Shooting team's lead before the attempt. |
| `is_unblocked` | Boolean | True for a shot on goal, a miss or a goal. |
| `is_on_goal` | Boolean | True for a shot on goal or a goal. |
| `is_goal` | Boolean | True for a goal. |
| `xg` | Float64 | Expected goals: the chance the shot scores. Null for a blocked shot. |
| `danger` | String | low (xg under 0.08), medium (0.08 up to 0.20) or high (0.20 and over). |
| `is_rebound` | Boolean | True when the same team's previous unblocked shot was at most three seconds earlier with nothing but live play between. |
| `outcome` | String | What came of the unblocked shot: goal, rebound, frozen, stopped, in_zone or out_of_zone. Null for a blocked shot. |
| `flurry_id` | Int64 | Number of the flurry within its game: the unblocked shots of one team in one stretch of pressure. |
| `flurry_adjusted_xg` | Float64 | xg times the chance that none of the earlier shots of the flurry scored. |
| `attempt_weight` | Float64 | 5v5 weight of a shot attempt for the score and venue; 1 at other strengths. |
| `unblocked_weight` | Float64 | 5v5 weight of an unblocked attempt for the score and venue; 1 at other strengths. |
| `score_venue_adjusted_xg` | Float64 | xg times the 5v5 weight of expected goals for the score and venue. |
| `flurry_score_venue_adjusted_xg` | Float64 | flurry_adjusted_xg times the 5v5 weight of expected goals for the score and venue. |
| `x_rebound` | Float64 | Chance the same team takes a rebound shot within three seconds. Null when the plays were scored by nhl_xg, which does not give it. |
| `x_frozen` | Float64 | Chance the goalie covers the puck within three seconds. Null when the plays were scored by nhl_xg, which does not give it. |
| `x_stopped` | Float64 | Chance of another whistle within three seconds. Null when the plays were scored by nhl_xg, which does not give it. |
| `x_in_zone` | Float64 | Chance play goes on in the attacking zone. Null when the plays were scored by nhl_xg, which does not give it. |
| `x_out_of_zone` | Float64 | Chance play goes on outside the attacking zone. Null when the plays were scored by nhl_xg, which does not give it. |
| `x_on_goal` | Float64 | Chance the shot is on goal; null for a penalty shot, and for every shot when the plays were scored by nhl_xg. |
| `created_xg` | Float64 | Expected goals the shooter made: xg unless the shot was a rebound, plus x_rebound times the expected goals of an average rebound shot. Null when the plays were scored by nhl_xg, which does not give it. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | A column the calculation needs is missing. |

**Example**

```python
from sportsdataverse.pwhl import load_pwhl_pbp, pwhl_shot_value
shots = pwhl_shot_value(load_pwhl_pbp(2025))

# Each game's chance of being won on the shots taken

from sportsdataverse.nhl import nhl_deserve_to_win
nhl_deserve_to_win(shots).head()
```

### pwhl_skater_games {#pwhl_skater_games}

`pwhl_skater_games(pbp: 'pl.DataFrame', shifts: 'pl.DataFrame', *, positions: "'pl.DataFrame | None'" = None, xg_model: 'Any' = None, return_as_pandas: 'bool' = False) -> "'pl.DataFrame | pd.DataFrame'"`

One row per PWHL skater, game and situation -- shim over `nhl_skater_games`.

Ice time, shifts, goals, assists, hits, blocks, faceoffs and penalty minutes match the league's own box
scores (2024-25 and 2025-26: ice time to the second in 96% of player games). The feed has no giveaways or
takeaways, so those columns are 0, and no missed shots. Its shift chart leaves goalies out; when a net is empty is
read from the play-by-play's goalie changes. The model's outcome columns (`x_rebound` and the rest) are null.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | a `load_pwhl_pbp` frame. |
| `shifts` | `DataFrame` |  | the `load_pwhl_shifts` frame of the same games. |
| `positions` | `DataFrame \| None` | `None` | a frame with `player_id` and `position`, such as `load_pwhl_rosters`; see `nhl_skater_games`. |
| `xg_model` | `Any` | `None` | a fitted `PwhlCoordXGModel`; `None` fits one on `pbp`. |
| `return_as_pandas` | `bool` | `False` | return a pandas DataFrame instead of polars. |

**Returns**

the schema of `nhl_skater_games`. Sum it with `nhl_skater_totals`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season as its two years, 20252026 for 2025-26. |
| `game_id` | Int64 | The league's id for the game. |
| `player_id` | Int64 | Player id of the skater. |
| `position` | String | Position, as `positions` gives it; null without one. |
| `team_abbr` | String | The skater's team. |
| `opponent_abbr` | String | The other team. |
| `is_home` | Boolean | True for the home team. |
| `situation` | String | all, 5v5, 5v4 (own power play), 4v5 (own penalty kill) or other (any other strength, or an empty net). |
| `ice_time` | Int64 | Seconds on the ice. |
| `bench_time` | Int64 | Seconds the team played in this situation without the skater. |
| `ice_time_rank` | Int64 | Rank of the ice time within the team and game, 1 for the most; forwards and defenders apart when positions are given. |
| `game_score` | Float64 | Game Score (Dom Luszczyszyn, 2016), on `all` rows; null on the others. |
| `shifts` | Int64 | Shifts the player began. |
| `shift_starts_offensive` | Int64 | Shifts begun on a faceoff in the attacking zone. |
| `shift_starts_defensive` | Int64 | Shifts begun on a faceoff in the defensive zone. |
| `shift_starts_neutral` | Int64 | Shifts begun on a faceoff in the neutral zone. |
| `shift_starts_fly` | Int64 | Shifts begun on a change on the fly. |
| `shift_ends_offensive` | Int64 | Shifts ended on a faceoff in the attacking zone. |
| `shift_ends_defensive` | Int64 | Shifts ended on a faceoff in the defensive zone. |
| `shift_ends_neutral` | Int64 | Shifts ended on a faceoff in the neutral zone. |
| `shift_ends_fly` | Int64 | Shifts ended on a change on the fly. |
| `hits` | Int64 | Hits the player gave. |
| `takeaways` | Int64 | Takeaways by the player. |
| `giveaways` | Int64 | Giveaways by the player. |
| `defensive_zone_giveaways` | Int64 | Giveaways in the own zone. |
| `faceoffs_won` | Int64 | Faceoffs the player won. |
| `faceoffs_lost` | Int64 | Faceoffs the player lost. |
| `primary_assists` | Int64 | Goals the player had the first assist on. |
| `secondary_assists` | Int64 | Second assists. |
| `blocks` | Int64 | Opponent shots blocked. |
| `penalties_taken` | Int64 | Penalties taken. |
| `penalties_drawn` | Int64 | Penalties drawn. |
| `penalty_minutes` | Int64 | Minutes of the penalties taken. |
| `penalty_minutes_drawn` | Int64 | Minutes of the penalties drawn. |
| `shot_attempts` | Int64 | The skater's own: shot attempts, blocked ones included. |
| `unblocked_attempts` | Int64 | The skater's own: unblocked attempts: shots on goal, misses and goals. |
| `shots_on_goal` | Int64 | The skater's own: shots on goal, goals included. |
| `goals` | Int64 | The skater's own: goals. |
| `xg` | Float64 | The skater's own: expected goals. |
| `flurry_adjusted_xg` | Float64 | The skater's own: expected goals with each shot of a flurry counted only as far as the earlier ones had not scored. |
| `score_venue_adjusted_xg` | Float64 | The skater's own: expected goals weighted for the score and venue at 5v5. |
| `flurry_score_venue_adjusted_xg` | Float64 | The skater's own: flurry-adjusted expected goals weighted for the score and venue at 5v5. |
| `score_venue_adjusted_attempts` | Float64 | The skater's own: shot attempts weighted for the score and venue at 5v5. |
| `score_venue_adjusted_unblocked` | Float64 | The skater's own: unblocked attempts weighted for the score and venue at 5v5. |
| `rebound_shots` | Int64 | The skater's own: unblocked shots that were rebounds. |
| `rebound_goals` | Int64 | The skater's own: goals scored on rebounds. |
| `rebound_xg` | Float64 | The skater's own: expected goals of the rebound shots. |
| `low_danger_shots` | Int64 | The skater's own: unblocked shots with an xg under 0.08. |
| `low_danger_xg` | Float64 | The skater's own: expected goals of the low-danger shots. |
| `low_danger_goals` | Int64 | The skater's own: goals on low-danger shots. |
| `medium_danger_shots` | Int64 | The skater's own: unblocked shots with an xg from 0.08 up to 0.20. |
| `medium_danger_xg` | Float64 | The skater's own: expected goals of the medium-danger shots. |
| `medium_danger_goals` | Int64 | The skater's own: goals on medium-danger shots. |
| `high_danger_shots` | Int64 | The skater's own: unblocked shots with an xg of 0.20 and over. |
| `high_danger_xg` | Float64 | The skater's own: expected goals of the high-danger shots. |
| `high_danger_goals` | Int64 | The skater's own: goals on high-danger shots. |
| `rebounds_generated` | Int64 | The skater's own: shots the same team followed with a rebound shot. |
| `shots_frozen` | Int64 | The skater's own: shots the goalie covered within three seconds. |
| `shots_play_stopped` | Int64 | The skater's own: shots followed by another whistle within three seconds. |
| `shots_continued_in_zone` | Int64 | The skater's own: shots after which play went on in the attacking zone. |
| `shots_continued_out_of_zone` | Int64 | The skater's own: shots after which play went on outside the attacking zone. |
| `x_rebound` | Float64 | The skater's own: expected rebounds generated. Null when the plays were scored by nhl_xg. |
| `x_frozen` | Float64 | The skater's own: expected shots covered by the goalie. Null when the plays were scored by nhl_xg. |
| `x_stopped` | Float64 | The skater's own: expected other whistles. Null when the plays were scored by nhl_xg. |
| `x_in_zone` | Float64 | The skater's own: expected shots after which play goes on in the attacking zone. Null when the plays were scored by nhl_xg. |
| `x_out_of_zone` | Float64 | The skater's own: expected shots after which play goes on outside it. Null when the plays were scored by nhl_xg. |
| `x_on_goal` | Float64 | The skater's own: expected shots on goal. Null when the plays were scored by nhl_xg. |
| `created_xg` | Float64 | The skater's own: expected goals made: shots that were not rebounds, plus the expected goals of the rebounds expected from every shot. Null when the plays were scored by nhl_xg. |
| `on_for_shot_attempts` | Int64 | Skater on the ice, their team: shot attempts, blocked ones included. |
| `on_for_unblocked_attempts` | Int64 | Skater on the ice, their team: unblocked attempts: shots on goal, misses and goals. |
| `on_for_shots_on_goal` | Int64 | Skater on the ice, their team: shots on goal, goals included. |
| `on_for_goals` | Int64 | Skater on the ice, their team: goals. |
| `on_for_xg` | Float64 | Skater on the ice, their team: expected goals. |
| `on_for_flurry_adjusted_xg` | Float64 | Skater on the ice, their team: expected goals with each shot of a flurry counted only as far as the earlier ones had not scored. |
| `on_for_score_venue_adjusted_xg` | Float64 | Skater on the ice, their team: expected goals weighted for the score and venue at 5v5. |
| `on_for_flurry_score_venue_adjusted_xg` | Float64 | Skater on the ice, their team: flurry-adjusted expected goals weighted for the score and venue at 5v5. |
| `on_for_score_venue_adjusted_attempts` | Float64 | Skater on the ice, their team: shot attempts weighted for the score and venue at 5v5. |
| `on_for_score_venue_adjusted_unblocked` | Float64 | Skater on the ice, their team: unblocked attempts weighted for the score and venue at 5v5. |
| `on_for_rebound_shots` | Int64 | Skater on the ice, their team: unblocked shots that were rebounds. |
| `on_for_rebound_goals` | Int64 | Skater on the ice, their team: goals scored on rebounds. |
| `on_for_rebound_xg` | Float64 | Skater on the ice, their team: expected goals of the rebound shots. |
| `on_for_low_danger_shots` | Int64 | Skater on the ice, their team: unblocked shots with an xg under 0.08. |
| `on_for_low_danger_xg` | Float64 | Skater on the ice, their team: expected goals of the low-danger shots. |
| `on_for_low_danger_goals` | Int64 | Skater on the ice, their team: goals on low-danger shots. |
| `on_for_medium_danger_shots` | Int64 | Skater on the ice, their team: unblocked shots with an xg from 0.08 up to 0.20. |
| `on_for_medium_danger_xg` | Float64 | Skater on the ice, their team: expected goals of the medium-danger shots. |
| `on_for_medium_danger_goals` | Int64 | Skater on the ice, their team: goals on medium-danger shots. |
| `on_for_high_danger_shots` | Int64 | Skater on the ice, their team: unblocked shots with an xg of 0.20 and over. |
| `on_for_high_danger_xg` | Float64 | Skater on the ice, their team: expected goals of the high-danger shots. |
| `on_for_high_danger_goals` | Int64 | Skater on the ice, their team: goals on high-danger shots. |
| `on_for_rebounds_generated` | Int64 | Skater on the ice, their team: shots the same team followed with a rebound shot. |
| `on_for_shots_frozen` | Int64 | Skater on the ice, their team: shots the goalie covered within three seconds. |
| `on_for_shots_play_stopped` | Int64 | Skater on the ice, their team: shots followed by another whistle within three seconds. |
| `on_for_shots_continued_in_zone` | Int64 | Skater on the ice, their team: shots after which play went on in the attacking zone. |
| `on_for_shots_continued_out_of_zone` | Int64 | Skater on the ice, their team: shots after which play went on outside the attacking zone. |
| `on_for_x_rebound` | Float64 | Skater on the ice, their team: expected rebounds generated. Null when the plays were scored by nhl_xg. |
| `on_for_x_frozen` | Float64 | Skater on the ice, their team: expected shots covered by the goalie. Null when the plays were scored by nhl_xg. |
| `on_for_x_stopped` | Float64 | Skater on the ice, their team: expected other whistles. Null when the plays were scored by nhl_xg. |
| `on_for_x_in_zone` | Float64 | Skater on the ice, their team: expected shots after which play goes on in the attacking zone. Null when the plays were scored by nhl_xg. |
| `on_for_x_out_of_zone` | Float64 | Skater on the ice, their team: expected shots after which play goes on outside it. Null when the plays were scored by nhl_xg. |
| `on_for_x_on_goal` | Float64 | Skater on the ice, their team: expected shots on goal. Null when the plays were scored by nhl_xg. |
| `on_for_created_xg` | Float64 | Skater on the ice, their team: expected goals made: shots that were not rebounds, plus the expected goals of the rebounds expected from every shot. Null when the plays were scored by nhl_xg. |
| `on_against_shot_attempts` | Int64 | Skater on the ice, the other team: shot attempts, blocked ones included. |
| `on_against_unblocked_attempts` | Int64 | Skater on the ice, the other team: unblocked attempts: shots on goal, misses and goals. |
| `on_against_shots_on_goal` | Int64 | Skater on the ice, the other team: shots on goal, goals included. |
| `on_against_goals` | Int64 | Skater on the ice, the other team: goals. |
| `on_against_xg` | Float64 | Skater on the ice, the other team: expected goals. |
| `on_against_flurry_adjusted_xg` | Float64 | Skater on the ice, the other team: expected goals with each shot of a flurry counted only as far as the earlier ones had not scored. |
| `on_against_score_venue_adjusted_xg` | Float64 | Skater on the ice, the other team: expected goals weighted for the score and venue at 5v5. |
| `on_against_flurry_score_venue_adjusted_xg` | Float64 | Skater on the ice, the other team: flurry-adjusted expected goals weighted for the score and venue at 5v5. |
| `on_against_score_venue_adjusted_attempts` | Float64 | Skater on the ice, the other team: shot attempts weighted for the score and venue at 5v5. |
| `on_against_score_venue_adjusted_unblocked` | Float64 | Skater on the ice, the other team: unblocked attempts weighted for the score and venue at 5v5. |
| `on_against_rebound_shots` | Int64 | Skater on the ice, the other team: unblocked shots that were rebounds. |
| `on_against_rebound_goals` | Int64 | Skater on the ice, the other team: goals scored on rebounds. |
| `on_against_rebound_xg` | Float64 | Skater on the ice, the other team: expected goals of the rebound shots. |
| `on_against_low_danger_shots` | Int64 | Skater on the ice, the other team: unblocked shots with an xg under 0.08. |
| `on_against_low_danger_xg` | Float64 | Skater on the ice, the other team: expected goals of the low-danger shots. |
| `on_against_low_danger_goals` | Int64 | Skater on the ice, the other team: goals on low-danger shots. |
| `on_against_medium_danger_shots` | Int64 | Skater on the ice, the other team: unblocked shots with an xg from 0.08 up to 0.20. |
| `on_against_medium_danger_xg` | Float64 | Skater on the ice, the other team: expected goals of the medium-danger shots. |
| `on_against_medium_danger_goals` | Int64 | Skater on the ice, the other team: goals on medium-danger shots. |
| `on_against_high_danger_shots` | Int64 | Skater on the ice, the other team: unblocked shots with an xg of 0.20 and over. |
| `on_against_high_danger_xg` | Float64 | Skater on the ice, the other team: expected goals of the high-danger shots. |
| `on_against_high_danger_goals` | Int64 | Skater on the ice, the other team: goals on high-danger shots. |
| `on_against_rebounds_generated` | Int64 | Skater on the ice, the other team: shots the same team followed with a rebound shot. |
| `on_against_shots_frozen` | Int64 | Skater on the ice, the other team: shots the goalie covered within three seconds. |
| `on_against_shots_play_stopped` | Int64 | Skater on the ice, the other team: shots followed by another whistle within three seconds. |
| `on_against_shots_continued_in_zone` | Int64 | Skater on the ice, the other team: shots after which play went on in the attacking zone. |
| `on_against_shots_continued_out_of_zone` | Int64 | Skater on the ice, the other team: shots after which play went on outside the attacking zone. |
| `on_against_x_rebound` | Float64 | Skater on the ice, the other team: expected rebounds generated. Null when the plays were scored by nhl_xg. |
| `on_against_x_frozen` | Float64 | Skater on the ice, the other team: expected shots covered by the goalie. Null when the plays were scored by nhl_xg. |
| `on_against_x_stopped` | Float64 | Skater on the ice, the other team: expected other whistles. Null when the plays were scored by nhl_xg. |
| `on_against_x_in_zone` | Float64 | Skater on the ice, the other team: expected shots after which play goes on in the attacking zone. Null when the plays were scored by nhl_xg. |
| `on_against_x_out_of_zone` | Float64 | Skater on the ice, the other team: expected shots after which play goes on outside it. Null when the plays were scored by nhl_xg. |
| `on_against_x_on_goal` | Float64 | Skater on the ice, the other team: expected shots on goal. Null when the plays were scored by nhl_xg. |
| `on_against_created_xg` | Float64 | Skater on the ice, the other team: expected goals made: shots that were not rebounds, plus the expected goals of the rebounds expected from every shot. Null when the plays were scored by nhl_xg. |
| `after_shift_for_shot_attempts` | Int64 | In the five seconds after the skater changed on the fly, their team: shot attempts, blocked ones included. |
| `after_shift_for_unblocked_attempts` | Int64 | In the five seconds after the skater changed on the fly, their team: unblocked attempts: shots on goal, misses and goals. |
| `after_shift_for_xg` | Float64 | In the five seconds after the skater changed on the fly, their team: expected goals. |
| `after_shift_against_shot_attempts` | Int64 | In the five seconds after the skater changed on the fly, the other team: shot attempts, blocked ones included. |
| `after_shift_against_unblocked_attempts` | Int64 | In the five seconds after the skater changed on the fly, the other team: unblocked attempts: shots on goal, misses and goals. |
| `after_shift_against_xg` | Float64 | In the five seconds after the skater changed on the fly, the other team: expected goals. |
| `bench_for_shot_attempts` | Int64 | Skater off the ice, their team: shot attempts, blocked ones included. |
| `bench_for_unblocked_attempts` | Int64 | Skater off the ice, their team: unblocked attempts: shots on goal, misses and goals. |
| `bench_for_goals` | Int64 | Skater off the ice, their team: goals. |
| `bench_for_xg` | Float64 | Skater off the ice, their team: expected goals. |
| `bench_against_shot_attempts` | Int64 | Skater off the ice, the other team: shot attempts, blocked ones included. |
| `bench_against_unblocked_attempts` | Int64 | Skater off the ice, the other team: unblocked attempts: shots on goal, misses and goals. |
| `bench_against_goals` | Int64 | Skater off the ice, the other team: goals. |
| `bench_against_xg` | Float64 | Skater off the ice, the other team: expected goals. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `pbp` is not a HockeyTech frame, or a column the calculation needs is missing. |

**Example**

```python
from sportsdataverse.pwhl import load_pwhl_pbp, load_pwhl_shifts, pwhl_skater_games
games = pwhl_skater_games(load_pwhl_pbp(2025), load_pwhl_shifts(2025))

# The season's totals

from sportsdataverse.nhl import nhl_skater_totals
nhl_skater_totals(games).head()
```

### pwhl_skater_rapm {#pwhl_skater_rapm}

`pwhl_skater_rapm(pbp: 'pl.DataFrame', shifts: 'pl.DataFrame', *, model_dir: "'str | None'" = None, xg_model: 'Any' = None, **kwargs: 'Any') -> "'pl.DataFrame | pd.DataFrame'"`

② PWHL skater xG RAPM -- shim over `nhl_skater_rapm` with `league='pwhl'`.

Guards on PWHL shift-chart coverage (see the module docstring); returns a documented
empty frame + `cli_warn` rather than fitting a degenerate ridge when `shifts` is
too thin.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | a `load_pwhl_pbp` frame (adapted, see the module docstring) or a frame already shaped like `load_nhl_pbp_full`. |
| `shifts` | `DataFrame` |  | the matching `load_pwhl_shifts` frame, or one shaped like `load_nhl_shifts`. |
| `model_dir` | `str \| None` | `None` | booster directory for NHL-shaped input (the borrowed NHL xG boosters). |
| `xg_model` | `Any` | `None` | a fitted `PwhlCoordXGModel` scoring HockeyTech input; `None` fits one on `pbp` (see `sportsdataverse.pwhl.pwhl_xg_proxy.pwhl_shot_xg`). That default is an in-sample fit: the goals in `pbp` shape the xG the ratings are fit to. For a backtest, pass a model fit on prior seasons only. |

**Returns**

Same schema as `nhl_skater_rapm`: `player_id:Int64, xg_rapm_off:Float64, xg_rapm_def:Float64, xg_rapm:Float64, toi_minutes:Float64`. A zero-row frame with this schema (+ a `cli_warn`) when PWHL shift coverage is insufficient.

No returns table is published for this function: no capture: since #846 it runs on the published PWHL pbp and shift releases (tested on five real 2025 games) and returns the same schema as its NHL engine, which has no capture of its own.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | A HockeyTech pbp/shift column the NHL contract needs is missing. |

**Example**

```python
from sportsdataverse.pwhl import load_pwhl_pbp, load_pwhl_shifts
from sportsdataverse.pwhl.pwhl_player_impact import pwhl_skater_rapm
rapm = pwhl_skater_rapm(load_pwhl_pbp(2025), load_pwhl_shifts(2025))
```

### pwhl_skater_war {#pwhl_skater_war}

`pwhl_skater_war(pbp: 'pl.DataFrame', shifts: 'pl.DataFrame', *, model_dir: "'str | None'" = None, xg_model: 'Any' = None, **kwargs: 'Any') -> "'pl.DataFrame | pd.DataFrame'"`

③ PWHL GAR/WAR composite -- shim over `nhl_skater_war` with `league='pwhl'`.

Guards on PWHL shift-chart coverage (see the module docstring).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | a `load_pwhl_pbp` frame (adapted, see the module docstring) or a frame already shaped like `load_nhl_pbp_full`. |
| `shifts` | `DataFrame` |  | the matching `load_pwhl_shifts` frame, or one shaped like `load_nhl_shifts`. |
| `model_dir` | `str \| None` | `None` | booster directory for NHL-shaped input (the borrowed NHL xG boosters). |
| `xg_model` | `Any` | `None` | a fitted `PwhlCoordXGModel` scoring HockeyTech input; `None` fits one on `pbp` (see `sportsdataverse.pwhl.pwhl_xg_proxy.pwhl_shot_xg`). That default is an in-sample fit: the goals in `pbp` shape the xG the ratings are fit to. For a backtest, pass a model fit on prior seasons only. |

**Returns**

Same schema as `nhl_skater_war`: `player_id:Int64, ev_off:Float64, ev_def:Float64, pp:Float64, pk:Float64, pens:Float64, faceoffs:Float64, gar:Float64, war:Float64`. A zero-row frame with this schema (+ a `cli_warn`) when PWHL shift coverage is insufficient.

No returns table is published for this function: no capture: since #846 it runs on the published PWHL pbp and shift releases (tested on five real 2025 games) and returns the same schema as its NHL engine, which has no capture of its own.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | A HockeyTech pbp/shift column the NHL contract needs is missing. |

**Example**

```python
from sportsdataverse.pwhl import load_pwhl_pbp, load_pwhl_shifts
from sportsdataverse.pwhl.pwhl_player_impact import pwhl_skater_war
war = pwhl_skater_war(load_pwhl_pbp(2025), load_pwhl_shifts(2025))
```

### pwhl_special_teams_value {#pwhl_special_teams_value}

`pwhl_special_teams_value(pbp: 'pl.DataFrame', shifts: 'pl.DataFrame', *, model_dir: "'str | None'" = None, xg_model: 'Any' = None, **kwargs: 'Any') -> "'pl.DataFrame | pd.DataFrame'"`

⑥ PWHL special-teams value -- shim over `nhl_special_teams_value` with `league='pwhl'`.

Guards on PWHL shift-chart coverage (see the module docstring).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | a `load_pwhl_pbp` frame (adapted, see the module docstring) or a frame already shaped like `load_nhl_pbp_full`. |
| `shifts` | `DataFrame` |  | the matching `load_pwhl_shifts` frame, or one shaped like `load_nhl_shifts`. |
| `model_dir` | `str \| None` | `None` | booster directory for NHL-shaped input (the borrowed NHL xG boosters). |
| `xg_model` | `Any` | `None` | a fitted `PwhlCoordXGModel` scoring HockeyTech input; `None` fits one on `pbp` (see `sportsdataverse.pwhl.pwhl_xg_proxy.pwhl_shot_xg`). That default is an in-sample fit: the goals in `pbp` shape the xG the ratings are fit to. For a backtest, pass a model fit on prior seasons only. |

**Returns**

Same schema as `nhl_special_teams_value`: `player_id:Int64, pp_toi_minutes:Float64, pk_toi_minutes:Float64, pp_value:Float64, pk_value:Float64`. A zero-row frame with this schema (+ a `cli_warn`) when PWHL shift coverage is insufficient.

No returns table is published for this function: no capture: since #846 it runs on the published PWHL pbp and shift releases (tested on five real 2025 games) and returns the same schema as its NHL engine, which has no capture of its own.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | A HockeyTech pbp/shift column the NHL contract needs is missing. |

**Example**

```python
from sportsdataverse.pwhl import load_pwhl_pbp, load_pwhl_shifts
from sportsdataverse.pwhl.pwhl_player_impact import pwhl_special_teams_value
st = pwhl_special_teams_value(load_pwhl_pbp(2025), load_pwhl_shifts(2025))
```

### pwhl_standings {#pwhl_standings}

`pwhl_standings(season: 'Optional[int]' = None, season_id: 'Optional[int]' = None, return_as_pandas: 'bool' = False) -> 'Any'`

PWHL standings — one row per team.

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
| `losses` | String | Losses. |
| `regulation_wins` | String | Wins in regulation. |
| `points` | Int64 | Total points (goals + assists). |
| `streak_wl` | String | Present but unpopulated in the sampled PWHL standings (empty string in every row); the name suggests a win/loss streak, but no value was observed to confirm a format. |
| `goals_for` | String | Goals for. |
| `goals_against` | String | Goals against. |
| `non_reg_wins` | String | Non-regulation wins. |
| `non_reg_losses` | String | Non-regulation losses. |
| `games_remaining` | String | Games remaining in the season. |
| `percentage` | String | Points percentage earned by the PWHL team (points divided by maximum possible points), expressed as a decimal between 0 and 1. |
| `overall_rank` | String | Team's overall position in the league standings, kept as the text string the HockeyTech standings feed ships rather than converted to a number. |
| `games_played` | String | Games played. |
| `team_rank` | Int64 | Team rank in the standings. |
| `team` | String | Team name. |
| `wins` | Int64 | Wins. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | The feed answered 404. |
| `AssetFetchError` | The fetch failed: a non-2xx status, an empty or unparseable body, or an `Undefined Tab` / `InvalidView` sentinel. |

**Example**

```python
from sportsdataverse.pwhl import pwhl_standings
df = pwhl_standings(season=2025)

# Next step

df.sort("team_rank").head()
```

### pwhl_stats {#pwhl_stats}

`pwhl_stats(season: 'Optional[int]' = None, season_id: 'Optional[int]' = None, position: 'str' = 'skaters', return_as_pandas: 'bool' = False) -> 'Any'`

PWHL aggregate stats by season and position.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `Optional[int]` | `None` | Season as an END year (2026 = the 2025-26 season). Defaults to the newest regular season when neither `season` nor `season_id` is given. |
| `season_id` | `Optional[int]` | `None` | The HockeyTech season id, when it is already known. |
| `position` | `str` | `'skaters'` | `"skaters"` (default) or `"goalies"`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per player for that season and position, as the feed ships it (~90 columns; the `*_id` columns Int64, the others typed as the returns table lists): `player_id`, `name`, `team_id` / `team_name` / `team_code`, `position`, `games_played`, and the counting, per-game and ice-time stats of that position (skaters: `goals`, `assists`, `points`, `plus_minus`, `shots`, `hits`, `penalty_minutes` ...). A pandas DataFrame when `return_as_pandas` is True.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `shortname` | String | Player short name. |
| `first_name` | String | Player first name. |
| `last_name` | String | Player last name. |
| `name` | String | Player full name (e.g. 'Jessie Eldridge'). |
| `phonetic_name` | String | Phonetic spelling of the player name. |
| `active` | String | Whether athlete is currently active. |
| `height` | String | Player height as feet-and-inches text (e.g. 5'11), not a number of inches. |
| `weight` | String | Player weight in pounds. |
| `last_years_club` | String | Player's club in the previous season. |
| `age` | String | Player age. |
| `shoots` | String | Shooting hand. |
| `position` | String | Player position. |
| `suspension_games_remaining` | String | Suspension games remaining. |
| `suspension_indefinite` | String | Whether the suspension is indefinite. |
| `rookie` | String | Whether the player is a rookie. |
| `veteran` | String | HockeyTech veteran-status code as text ('1' or '2' in the captured rows; the feed does not document the codes), not a boolean. |
| `draft_eligible` | String | Whether the player is draft eligible. |
| `jersey_number` | String | Jersey number. |
| `team_name` | String | Team name. |
| `team_code` | String | Team abbreviation. |
| `team_id` | Int64 | Unique team identifier. |
| `division` | String | Division name as text (e.g. 'PWHL'), not an identifier. |
| `birthdate` | String | Date of birth. |
| `birthdate_year` | String | Player birth year. |
| `hometown` | String | Player hometown as city and province, state or country abbreviation (e.g. 'Barrie, ON'). |
| `homeprov` | String | Player home province/state. |
| `homecntry` | String | Player home country. |
| `birthtown` | String | Player birth town. |
| `birthprov` | String | Player birth province/state. |
| `birthcntry` | String | Player birth country. |
| `hometownprov` | String | Player hometown and province/state. |
| `homeplace` | String | Player home place description. |
| `games_played` | String | Games played. |
| `game_winning_goals` | String | Game-winning goals. |
| `game_tieing_goals` | String | Game-tying goals. |
| `first_goals` | String | First goals of a game. |
| `insurance_goals` | String | Insurance goals. |
| `unassisted_goals` | String | Unassisted goals. |
| `empty_net_goals` | String | Empty-net goals. |
| `overtime_goals` | String | Overtime goals. |
| `ice_time` | String | Total ice time. |
| `ice_time_avg` | String | Average ice time. |
| `goals` | String | Goals scored. |
| `shots` | String | Shots on goal. |
| `loose_ball_recoveries` | String | Loose ball recoveries. |
| `caused_turnovers` | String | Turnovers caused. |
| `turnovers` | String | Turnovers committed. |
| `hits` | String | Hits. |
| `shots_blocked_by_player` | String | Shots blocked by the player. |
| `ice_time_minutes_seconds` | String | Ice time in minutes and seconds. |
| `shooting_percentage` | String | Shooting percentage. |
| `assists` | String | Assists. |
| `points` | String | Total points (goals + assists). |
| `points_per_game` | String | Points per game. |
| `plus_minus` | String | Plus/minus rating. |
| `penalty_minutes` | String | Penalty minutes. |
| `penalty_minutes_per_game` | String | Penalty minutes per game. |
| `ice_time_per_game_avg` | String | Average ice time per game. |
| `hits_per_game_avg` | String | Average hits per game. |
| `minor_penalties` | String | Minor penalties. |
| `major_penalties` | String | Major penalties. |
| `power_play_goals` | String | Power-play goals. |
| `power_play_assists` | String | Power-play assists. |
| `power_play_points` | String | Power play points. |
| `short_handed_goals` | String | Short-handed goals. |
| `short_handed_assists` | String | Short-handed assists. |
| `short_handed_points` | String | Short-handed points. |
| `shootout_goals` | String | Shootout goals. |
| `shootout_attempts` | String | Shootout attempts. |
| `shootout_winning_goals` | String | Shootout game-winning goals. |
| `shootout_games_played` | String | Games played that went to a shootout. |
| `faceoff_attempts` | String | Faceoff attempts. |
| `faceoff_wins` | String | Faceoff wins. |
| `faceoff_pct` | String | Faceoff win percentage. |
| `faceoff_wa` | String | Faceoff wins-to-attempts metric. |
| `shots_on` | String | Shots on goal count. |
| `shootout_percentage` | String | Shootout scoring percentage. |
| `latest_team_id` | Int64 | Most recent team identifier. |
| `num_teams` | String | Number of teams the player has played for. |
| `logo` | String | URL to the team logo. |
| `rank` | Int64 | 1-based position of the player in the feed's sorted stat table. |
| `player_page_link` | String | URL to the player page. |
| `player_image` | String | URL to the player's headshot image as served by the HockeyTech/PWHL data feed. |
| `namelink` | String | Player name as plain text (the text of the feed's player link; equals name in the captures), not HTML. |
| `teamlink` | String | HTML link for the team. |
| `team_breakdown` | List | Per-team statistical breakdown. |
| `is_total` | Float64 | Whether the row is a season total. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | The feed answered 404. |
| `AssetFetchError` | The fetch failed: a non-2xx status, an empty or unparseable body, or an `Undefined Tab` / `InvalidView` sentinel. |

**Example**

```python
from sportsdataverse.pwhl import pwhl_stats
df = pwhl_stats(season=2025)

# Next step

print(df.shape)
```

### pwhl_streaks {#pwhl_streaks}

`pwhl_streaks(return_as_pandas: 'bool' = False) -> 'Any'`

Current PWHL player/team streaks — **non-functional: no such upstream view**.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `return_as_pandas` | `bool` | `False` | If `True` return a `pandas.DataFrame` instead of a `polars.DataFrame`. |

**Returns**

An empty frame (the upstream view does not exist).

**Example**

```python
from sportsdataverse.pwhl import pwhl_streaks
df = pwhl_streaks()

# Next step

print(df.shape)
```

### pwhl_team_games {#pwhl_team_games}

`pwhl_team_games(pbp: 'pl.DataFrame', shifts: 'pl.DataFrame', *, xg_model: 'Any' = None, return_as_pandas: 'bool' = False) -> "'pl.DataFrame | pd.DataFrame'"`

One row per PWHL team, game and situation -- shim over `nhl_team_games`.

The feed has no giveaways, takeaways or missed shots: the first two columns are 0, and attempts are shots on
goal and blocked shots.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | a `load_pwhl_pbp` frame. |
| `shifts` | `DataFrame` |  | the `load_pwhl_shifts` frame of the same games. |
| `xg_model` | `Any` | `None` | a fitted `PwhlCoordXGModel`; `None` fits one on `pbp`. |
| `return_as_pandas` | `bool` | `False` | return a pandas DataFrame instead of polars. |

**Returns**

the schema of `nhl_team_games`, five rows per team and game.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season as its two years, 20252026 for 2025-26. |
| `game_id` | Int64 | The league's id for the game. |
| `team_abbr` | String | The team the row is about. |
| `opponent_abbr` | String | The other team. |
| `is_home` | Boolean | True for the home team. |
| `situation` | String | all, 5v5, 5v4 (own power play), 4v5 (own penalty kill) or other (any other strength, or an empty net). |
| `ice_time` | Int64 | Seconds the team played in this situation. |
| `attempt_share` | Float64 | The team's part of both sides' shot attempts; null when there were none. |
| `unblocked_share` | Float64 | The team's part of both sides' unblocked attempts; null when there were none. |
| `goal_share` | Float64 | The team's part of both sides' goals; null when there were none. |
| `xg_share` | Float64 | The team's part of both sides' expected goals; null when there were none. |
| `for_shot_attempts` | Int64 | The team: shot attempts, blocked ones included. |
| `for_unblocked_attempts` | Int64 | The team: unblocked attempts: shots on goal, misses and goals. |
| `for_shots_on_goal` | Int64 | The team: shots on goal, goals included. |
| `for_goals` | Int64 | The team: goals. |
| `for_xg` | Float64 | The team: expected goals. |
| `for_flurry_adjusted_xg` | Float64 | The team: expected goals with each shot of a flurry counted only as far as the earlier ones had not scored. |
| `for_score_venue_adjusted_xg` | Float64 | The team: expected goals weighted for the score and venue at 5v5. |
| `for_flurry_score_venue_adjusted_xg` | Float64 | The team: flurry-adjusted expected goals weighted for the score and venue at 5v5. |
| `for_score_venue_adjusted_attempts` | Float64 | The team: shot attempts weighted for the score and venue at 5v5. |
| `for_score_venue_adjusted_unblocked` | Float64 | The team: unblocked attempts weighted for the score and venue at 5v5. |
| `for_rebound_shots` | Int64 | The team: unblocked shots that were rebounds. |
| `for_rebound_goals` | Int64 | The team: goals scored on rebounds. |
| `for_rebound_xg` | Float64 | The team: expected goals of the rebound shots. |
| `for_low_danger_shots` | Int64 | The team: unblocked shots with an xg under 0.08. |
| `for_low_danger_xg` | Float64 | The team: expected goals of the low-danger shots. |
| `for_low_danger_goals` | Int64 | The team: goals on low-danger shots. |
| `for_medium_danger_shots` | Int64 | The team: unblocked shots with an xg from 0.08 up to 0.20. |
| `for_medium_danger_xg` | Float64 | The team: expected goals of the medium-danger shots. |
| `for_medium_danger_goals` | Int64 | The team: goals on medium-danger shots. |
| `for_high_danger_shots` | Int64 | The team: unblocked shots with an xg of 0.20 and over. |
| `for_high_danger_xg` | Float64 | The team: expected goals of the high-danger shots. |
| `for_high_danger_goals` | Int64 | The team: goals on high-danger shots. |
| `for_rebounds_generated` | Int64 | The team: shots the same team followed with a rebound shot. |
| `for_shots_frozen` | Int64 | The team: shots the goalie covered within three seconds. |
| `for_shots_play_stopped` | Int64 | The team: shots followed by another whistle within three seconds. |
| `for_shots_continued_in_zone` | Int64 | The team: shots after which play went on in the attacking zone. |
| `for_shots_continued_out_of_zone` | Int64 | The team: shots after which play went on outside the attacking zone. |
| `for_x_rebound` | Float64 | The team: expected rebounds generated. Null when the plays were scored by nhl_xg. |
| `for_x_frozen` | Float64 | The team: expected shots covered by the goalie. Null when the plays were scored by nhl_xg. |
| `for_x_stopped` | Float64 | The team: expected other whistles. Null when the plays were scored by nhl_xg. |
| `for_x_in_zone` | Float64 | The team: expected shots after which play goes on in the attacking zone. Null when the plays were scored by nhl_xg. |
| `for_x_out_of_zone` | Float64 | The team: expected shots after which play goes on outside it. Null when the plays were scored by nhl_xg. |
| `for_x_on_goal` | Float64 | The team: expected shots on goal. Null when the plays were scored by nhl_xg. |
| `for_created_xg` | Float64 | The team: expected goals made: shots that were not rebounds, plus the expected goals of the rebounds expected from every shot. Null when the plays were scored by nhl_xg. |
| `for_hits` | Int64 | The team: hits given. |
| `for_takeaways` | Int64 | The team: takeaways. |
| `for_giveaways` | Int64 | The team: giveaways. |
| `for_defensive_zone_giveaways` | Int64 | The team: giveaways in the own zone. |
| `for_faceoffs_won` | Int64 | The team: faceoffs won. |
| `for_blocks` | Int64 | The team: opponent shots blocked. |
| `for_penalties_taken` | Int64 | The team: penalties taken, bench penalties included. |
| `for_penalty_minutes` | Int64 | The team: penalty minutes, bench penalties included. |
| `against_shot_attempts` | Int64 | The other team: shot attempts, blocked ones included. |
| `against_unblocked_attempts` | Int64 | The other team: unblocked attempts: shots on goal, misses and goals. |
| `against_shots_on_goal` | Int64 | The other team: shots on goal, goals included. |
| `against_goals` | Int64 | The other team: goals. |
| `against_xg` | Float64 | The other team: expected goals. |
| `against_flurry_adjusted_xg` | Float64 | The other team: expected goals with each shot of a flurry counted only as far as the earlier ones had not scored. |
| `against_score_venue_adjusted_xg` | Float64 | The other team: expected goals weighted for the score and venue at 5v5. |
| `against_flurry_score_venue_adjusted_xg` | Float64 | The other team: flurry-adjusted expected goals weighted for the score and venue at 5v5. |
| `against_score_venue_adjusted_attempts` | Float64 | The other team: shot attempts weighted for the score and venue at 5v5. |
| `against_score_venue_adjusted_unblocked` | Float64 | The other team: unblocked attempts weighted for the score and venue at 5v5. |
| `against_rebound_shots` | Int64 | The other team: unblocked shots that were rebounds. |
| `against_rebound_goals` | Int64 | The other team: goals scored on rebounds. |
| `against_rebound_xg` | Float64 | The other team: expected goals of the rebound shots. |
| `against_low_danger_shots` | Int64 | The other team: unblocked shots with an xg under 0.08. |
| `against_low_danger_xg` | Float64 | The other team: expected goals of the low-danger shots. |
| `against_low_danger_goals` | Int64 | The other team: goals on low-danger shots. |
| `against_medium_danger_shots` | Int64 | The other team: unblocked shots with an xg from 0.08 up to 0.20. |
| `against_medium_danger_xg` | Float64 | The other team: expected goals of the medium-danger shots. |
| `against_medium_danger_goals` | Int64 | The other team: goals on medium-danger shots. |
| `against_high_danger_shots` | Int64 | The other team: unblocked shots with an xg of 0.20 and over. |
| `against_high_danger_xg` | Float64 | The other team: expected goals of the high-danger shots. |
| `against_high_danger_goals` | Int64 | The other team: goals on high-danger shots. |
| `against_rebounds_generated` | Int64 | The other team: shots the same team followed with a rebound shot. |
| `against_shots_frozen` | Int64 | The other team: shots the goalie covered within three seconds. |
| `against_shots_play_stopped` | Int64 | The other team: shots followed by another whistle within three seconds. |
| `against_shots_continued_in_zone` | Int64 | The other team: shots after which play went on in the attacking zone. |
| `against_shots_continued_out_of_zone` | Int64 | The other team: shots after which play went on outside the attacking zone. |
| `against_x_rebound` | Float64 | The other team: expected rebounds generated. Null when the plays were scored by nhl_xg. |
| `against_x_frozen` | Float64 | The other team: expected shots covered by the goalie. Null when the plays were scored by nhl_xg. |
| `against_x_stopped` | Float64 | The other team: expected other whistles. Null when the plays were scored by nhl_xg. |
| `against_x_in_zone` | Float64 | The other team: expected shots after which play goes on in the attacking zone. Null when the plays were scored by nhl_xg. |
| `against_x_out_of_zone` | Float64 | The other team: expected shots after which play goes on outside it. Null when the plays were scored by nhl_xg. |
| `against_x_on_goal` | Float64 | The other team: expected shots on goal. Null when the plays were scored by nhl_xg. |
| `against_created_xg` | Float64 | The other team: expected goals made: shots that were not rebounds, plus the expected goals of the rebounds expected from every shot. Null when the plays were scored by nhl_xg. |
| `against_hits` | Int64 | The other team: hits given. |
| `against_takeaways` | Int64 | The other team: takeaways. |
| `against_giveaways` | Int64 | The other team: giveaways. |
| `against_defensive_zone_giveaways` | Int64 | The other team: giveaways in the own zone. |
| `against_faceoffs_won` | Int64 | The other team: faceoffs won. |
| `against_blocks` | Int64 | The other team: the team's shots they blocked. |
| `against_penalties_taken` | Int64 | The other team: penalties taken, bench penalties included. |
| `against_penalty_minutes` | Int64 | The other team: penalty minutes, bench penalties included. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `pbp` is not a HockeyTech frame, or a column the calculation needs is missing. |

**Example**

```python
from sportsdataverse.pwhl import load_pwhl_pbp, load_pwhl_shifts, pwhl_team_games
teams = pwhl_team_games(load_pwhl_pbp(2025), load_pwhl_shifts(2025))
teams.filter(pl.col("situation") == "5v5").group_by("team_abbr").agg(pl.col("for_xg", "against_xg").sum())
```
