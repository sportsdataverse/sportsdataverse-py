---
title: "NHL — additional Python functions — Models and calculators: nhl_shot–nhl_skater"
sidebar_label: "Models and calculators: nhl_shot–nhl_skater"
sidebar_position: 8
description: "NHL — additional Python functions — Models and calculators: nhl_shot–nhl_skater — function reference in sdv-py, the SportsDataverse Python package."
---
# NHL — additional Python functions — Models and calculators: nhl_shot–nhl_skater

### nhl_shot_features {#nhl_shot_features}

`nhl_shot_features(pbp: 'pl.DataFrame', players: 'pl.DataFrame | None' = None, *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Build the shot model's inputs: one row per unblocked shot, everything known before the puck left the stick.

Shootout attempts and penalty shots are left out. Line changes, delayed-penalty rows and other rows that are
not plays are skipped when looking for the previous play, and a previous play never crosses a period.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | a `load_nhl_pbp_full`-shaped frame, or HockeyTech plays through `adapt_pwhl_pbp`. |
| `players` | `DataFrame \| None` | `None` | one row or more per player with `player_id`, `position_code` and `shoots_catches`, such as `load_nhl_rosters`. Without it, or for a player it does not list, the three shooter inputs are null and the models use the branch they learned for an unknown shooter. |
| `return_as_pandas` | `bool` | `False` | return a pandas DataFrame instead of polars. |

**Returns**

`game_id`, `event_id`, `season_end` and the `SHOT_FEATURES` columns. An input the feed does not give is null; the yes/no inputs are 0 when unknown. |col_name |types |description | |:--------------------|:-------|:------------------------------------------------------------------------------------| |game_id |integer |Game id. | |event_id |integer |Event id, unique within a game. | |season_end |integer |Season as its end year. | |distance |double |Feet from the shot to the middle of the net. | |angle |double |Degrees off the line straight out from the net. | |x_attack |double |Shot x with the attacked net at x = 89. | |y_abs |double |Feet from the middle of the ice. | |last_x_attack |double |Previous play's x in the same frame. | |last_y_side |double |Previous play's y, positive on the side the shot came from. | |seconds_since_last |double |Seconds since the previous play. | |puck_speed |double |Feet a second between the previous play and the shot. | |angle_change |double |Degrees between the previous play and the shot, seen from the net. | |y_off_wing |double |Shot y, positive when it came from the shooter's off wing (right side for a left shot).|

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | The league's id for the game. |
| `event_id` | Int64 | Event id, unique within a game. |
| `season_end` | Int64 | Season as its end year. |
| `distance` | Float64 | Feet from the shot to the middle of the net. |
| `angle` | Float64 | Degrees off the line straight out from the net. |
| `x_attack` | Float64 | Shot x with the attacked net at x = 89. |
| `y_abs` | Float64 | Feet from the middle of the ice. |
| `is_empty_net` | Float64 | 1 when the net shot at has no goalie. |
| `skaters_for` | Float64 | Skaters of the shooting team on the ice. |
| `skaters_against` | Float64 | Skaters of the other team on the ice. |
| `type_wrist` | Float64 | 1 for a wrist shot. |
| `type_snap` | Float64 | 1 for a snap shot. |
| `type_slap` | Float64 | 1 for a slap shot. |
| `type_backhand` | Float64 | 1 for a backhand. |
| `type_wrap` | Float64 | 1 for a wrap-around. |
| `type_tip` | Float64 | 1 for a tip-in. |
| `type_deflect` | Float64 | 1 for a deflection. |
| `type_poke` | Float64 | 1 when the shot was a poke at the puck. |
| `type_bat` | Float64 | 1 for a batted puck. |
| `type_between` | Float64 | 1 for a shot between the legs. |
| `type_cradle` | Float64 | 1 for a cradled (lacrosse-style) shot. |
| `seconds_since_last` | Float64 | Seconds since the previous play of the period. |
| `distance_from_last` | Float64 | Feet from the previous play to the shot. |
| `last_x_attack` | Float64 | Previous play's x with the attacked net at x = 89. |
| `last_y_side` | Float64 | Previous play's y, positive on the side the shot came from. |
| `last_same_team` | Float64 | 1 when the shooting team made the previous play. |
| `puck_speed` | Float64 | Feet a second between the previous play and the shot. |
| `angle_change` | Float64 | Degrees between the previous play and the shot, seen from the net. |
| `own_rebound` | Float64 | 1 when the previous play was a shot by the same team at most three seconds earlier. |
| `off_rush` | Float64 | 1 when the previous play was outside the attacking zone at most four seconds earlier. |
| `last_faceoff` | Float64 | 1 when the previous play was a faceoff. |
| `last_giveaway` | Float64 | 1 when the previous play was a giveaway. |
| `last_takeaway` | Float64 | 1 when the previous play was a takeaway. |
| `last_blocked_shot` | Float64 | 1 when the previous play was a blocked shot. |
| `last_hit` | Float64 | 1 when the previous play was a hit. |
| `last_shot` | Float64 | 1 when the previous play was a shot on goal. |
| `last_missed_shot` | Float64 | 1 when the previous play was a missed shot. |
| `last_goal` | Float64 | 1 when the previous play was a goal. |
| `last_stop` | Float64 | 1 when the previous play was a stoppage. |
| `last_penalty` | Float64 | 1 when the previous play was a penalty. |
| `shooter_is_defence` | Float64 | 1 for a defender; null when the shooter is not in `players`. |
| `shooter_shoots_right` | Float64 | 1 for a right shot; null when the shooter is not in `players`. |
| `y_off_wing` | Float64 | Shot y, positive when it came from the shooter's off wing, the right side for a left shot; null when the shooter is not in `players`. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `pbp` or `players` lacks a column named above. |

**Example**

```python
import polars as pl
from sportsdataverse.nhl import nhl_shot_features
pbp = pl.read_parquet("tests/fixtures/nhl_player_impact/pbp_sample.parquet")
print(nhl_shot_features(pbp).shape)

# With the shooters' positions and shooting sides

from sportsdataverse.nhl import load_nhl_pbp_full, load_nhl_rosters
features = nhl_shot_features(load_nhl_pbp_full([2026]), load_nhl_rosters([2026]))
```

### nhl_shot_quality {#nhl_shot_quality}

`nhl_shot_quality(pbp: 'pl.DataFrame', players: 'pl.DataFrame | None' = None, *, model_dir: 'str | Path | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Score every unblocked shot: the chance it scores, and the chance of each thing that happens if it does not.

`xg` plus the five outcome chances add to 1 on every shot. Hand the result to
`nhl_shot_value(..., xg_scored=True)` for flurry, score and venue, and created expected goals.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | a `load_nhl_pbp_full`-shaped frame. |
| `players` | `DataFrame \| None` | `None` | shooters' positions and shooting sides (see `nhl_shot_features`), such as `load_nhl_rosters`. |
| `model_dir` | `str \| Path \| None` | `None` | local models; `None` reads the release (see `load_shot_quality_models`). |
| `return_as_pandas` | `bool` | `False` | return a pandas DataFrame instead of polars. |

**Returns**

`pbp` in its own row order with these columns added, replacing any `xg` it carried. They are null on rows that are not unblocked shots. A penalty shot gets the constant chance that one scores, no `x_on_goal`, and the rest in `x_stopped`, because play stops after it. Shootout attempts stay null. |col_name |types |description | |:-------------|:------|:----------------------------------------------------------------------------------| |xg |double |Chance the shot scores. | |x_rebound |double |Chance of a rebound shot by the same team within three seconds. | |x_frozen |double |Chance the goalie covers it. | |x_stopped |double |Chance of another whistle within three seconds. | |x_in_zone |double |Chance play goes on in the attacking zone. | |x_out_of_zone |double |Chance play goes on outside it. | |x_on_goal |double |Chance the shot is on goal. |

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
| `xg` | Float64 | Chance the shot scores. Null on rows that are not unblocked shots. |
| `x_rebound` | Float64 | Chance the same team takes a rebound shot within three seconds. Null on rows that are not unblocked shots. |
| `x_frozen` | Float64 | Chance the goalie covers the puck within three seconds. Null on rows that are not unblocked shots. |
| `x_stopped` | Float64 | Chance of another whistle within three seconds. Null on rows that are not unblocked shots. |
| `x_in_zone` | Float64 | Chance play goes on in the attacking zone. Null on rows that are not unblocked shots. |
| `x_out_of_zone` | Float64 | Chance play goes on outside the attacking zone. Null on rows that are not unblocked shots. |
| `x_on_goal` | Float64 | Chance the shot is on goal; null for a penalty shot. Null on rows that are not unblocked shots. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | A column the features need is missing. |
| `NoDataError` | The release does not carry these models. |

**Example**

```python
from sportsdataverse.nhl import load_nhl_pbp_full, load_nhl_rosters, nhl_shot_quality
shots = nhl_shot_quality(load_nhl_pbp_full([2026]), load_nhl_rosters([2026]))

# Pipeline next step (one line)

shots.group_by("event_team_abbr").agg(pl.col("xg", "x_rebound").sum())
```

### nhl_shot_shift_context {#nhl_shot_shift_context}

`nhl_shot_shift_context(pbp: 'pl.DataFrame', shots: 'pl.DataFrame', positions: 'pl.DataFrame', *, shifts: 'pl.DataFrame | None' = None, league: 'str' = 'nhl', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

How long both sides had been on the ice, and how long their penalties had left, when each shot was taken.

Times are seconds since the player came on. The `*_since_faceoff` twin of each counts from the last faceoff when
that is later: a player who took a breather through a whistle is fresher than their shift says.

* `shooter_time_on_ice` is the shooter's own.
* `for_*` / `against_*` are the average, longest and shortest of the shooting and the defending skaters, all
  together and for `forwards` and `defence` apart.
* `rest_difference` is the shooting side's average since the faceoff less the defending side's: below zero, the
  defence is the more tired. `change_difference` compares the two sides' freshest skaters the same way.
* `for_penalty_length` and `for_penalty_time_left` (and `against_*`) are the seconds of the penalty that side
  is serving that ends first, 0 when it is serving none. A power-play goal ends a minor. Equal penalties called
  together cancel, except a lone minor each with nobody else in the box, which is played four a side and which no
  goal ends. Two minutes against a double minor leave two. A player's
  second penalty waits for the first, a team's third for a place in the box, and misconducts don't count.

**Describe with these, don't predict with them.** The league edits its shift charts after goals, so who is listed
at a goal, and since when, already depends on the goal. For that reason no expected-goals model here reads them.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | the `load_nhl_pbp_full`-shaped frame `shots` came from, line changes included. |
| `shots` | `DataFrame` |  | `nhl_shot_value` output for the same games. |
| `positions` | `DataFrame` |  | a frame with `player_id` and `position` or `position_code`, as in `nhl_line_games`. |
| `shifts` | `DataFrame \| None` | `None` | line changes for plays that carry none, as in `nhl_skater_games`. |
| `league` | `str` | `'nhl'` | `"pwhl"` ends a minor at a short-handed goal too, that league's own rule. |
| `return_as_pandas` | `bool` | `False` | return a pandas DataFrame instead of polars. |

**Returns**

one row per shot of `shots` in a game with line changes, keyed by `game_id` and `event_id`. Times are null where the chart names nobody.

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
| `ValueError` | A frame lacks a column the calculation needs. |

**Example**

```python
from sportsdataverse.nhl import load_nhl_pbp_full, load_nhl_rosters, nhl_shot_shift_context, nhl_shot_value
pbp = load_nhl_pbp_full([2026])
shots = nhl_shot_value(pbp, xg_scored=True)
context = nhl_shot_shift_context(pbp, shots, load_nhl_rosters([2026]))

# Join it back to the shots

shots.join(context, on=["game_id", "event_id"], how="left")
```

### nhl_shot_value {#nhl_shot_value}

`nhl_shot_value(pbp: 'pl.DataFrame', *, xg_scored: 'bool' = False, model_dir: 'str | None' = None, league: 'str' = 'nhl', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

One row per shot attempt with danger, rebound, outcome, flurry-adjusted and score-adjusted xG.

* `flurry_adjusted_xg` is the chance that this shot scores *and* nothing earlier in the same
  flurry did. Three rebounds in a row can score once, so their plain xG overstates the sequence.
* `attempt_weight` / `unblocked_weight` / `score_venue_adjusted_xg` correct 5v5 shots for
  score and venue: trailing teams and home teams shoot more whoever they are. Other strengths and
  empty nets keep a weight of 1.
* `danger` is `low` below 8% xG, `high` from 20%, `medium` between.
* `outcome` is what happened to the puck: `goal`, `rebound` (same team shoots within 3
  seconds), `frozen` (the goalie holds it), `stopped` (any other whistle within 3 seconds, or
  the period ends), `in_zone` (next play in the same end with no line change) or `out_of_zone`.
* `x_rebound` to `x_on_goal` are the chances of those outcomes before the shot, carried over from
  `nhl_shot_quality`. `created_xg` uses them to credit the player who earns a rebound instead of the
  one who taps it in: a rebound shot counts 0, and every shot adds its chance of a rebound times what the
  average rebound is worth. All of them, and the two adjusted versions of `created_xg`, are null when
  `pbp` was scored any other way.
* `rebound_xg_generated` is the xG of the rebound the shot really left, 0 when it left none.
* `seconds_until_next_event` runs to the next play; line changes and delayed-penalty signals don't count.

Shootouts are left out. A penalty shot is its own flurry and never a rebound. A blocked shot has no xG and only the
attempt columns.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | a `load_nhl_pbp_full`-shaped frame in file order, whole games. Pass every row, line changes included: `outcome` reads them. |
| `xg_scored` | `bool` | `False` | `pbp` already carries the `xg` to use, so skip `nhl_xg`. |
| `model_dir` | `str \| None` | `None` | passed to `nhl_xg` (booster directory). |
| `league` | `str` | `'nhl'` | `"nhl"` or `"pwhl"`, passed to `nhl_xg`. |
| `return_as_pandas` | `bool` | `False` | return a pandas DataFrame instead of polars. |

**Returns**

one row per attempt, in file order. Empty input gives a zero-row frame.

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
| `seconds_until_next_event` | Int64 | Seconds to the next play; line changes and delayed-penalty signals don't count. Null for a blocked shot and for the last play of a period. |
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
| `score_venue_adjusted_created_xg` | Float64 | created_xg times the 5v5 weight of expected goals for the score and venue. Null when the plays were scored by nhl_xg. |
| `flurry_score_venue_adjusted_created_xg` | Float64 | score_venue_adjusted_created_xg times the chance that none of the earlier shots of the flurry scored. Null when the plays were scored by nhl_xg. |
| `rebound_xg_generated` | Float64 | Expected goals of the rebound the shot really left, 0 when it left none. Null for a blocked shot. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `pbp` lacks a column the calculation needs. |

**Example**

```python
from sportsdataverse.nhl import load_nhl_pbp_full, nhl_shot_value
shots = nhl_shot_value(load_nhl_pbp_full([2026]), xg_scored=True)
print(shots.shape)

# The highest flurry-adjusted totals

shots.group_by("team_abbr").agg(pl.col("flurry_adjusted_xg").sum()).sort("flurry_adjusted_xg")
```

### nhl_shot_value_summary {#nhl_shot_value_summary}

`nhl_shot_value_summary(shots: 'pl.DataFrame', by: 'str | Sequence[str]' = 'shooter_id', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Sum `nhl_shot_value` rows per shooter, team, goalie, game or any other of its columns.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `shots` | `DataFrame` |  | `nhl_shot_value` output. Filter it first for one strength state or season type. |
| `by` | `str \| Sequence[str]` | `'shooter_id'` | grouping column or columns, for example `"shooter_id"`, `["season", "team_abbr"]` or `"goalie_id"` (the totals are then what the goalie faced). Rows with a null in the first column are dropped, so `"goalie_id"` leaves out empty nets. |
| `return_as_pandas` | `bool` | `False` | return a pandas DataFrame instead of polars. |

**Returns**

one row per group, most xG first.

| col_name | type | description |
|---|---|---|
| `shooter_id` | Int64 | Player id of the shooter (the default grouping; the column is whatever `by` names). |
| `shot_attempts` | Int64 | Shot attempts, blocked ones included. |
| `unblocked_attempts` | Int64 | Unblocked attempts: shots on goal, misses and goals. |
| `shots_on_goal` | Int64 | Shots on goal, goals included. |
| `goals` | Int64 | Goals scored, shootouts left out. |
| `xg` | Float64 | Expected goals. |
| `flurry_adjusted_xg` | Float64 | Expected goals with each shot of a flurry counted only as far as the earlier ones had not scored. |
| `score_venue_adjusted_xg` | Float64 | Expected goals weighted for the score and venue at 5v5. |
| `flurry_score_venue_adjusted_xg` | Float64 | Flurry-adjusted expected goals weighted for the score and venue at 5v5. |
| `score_venue_adjusted_attempts` | Float64 | Shot attempts weighted for the score and venue at 5v5. |
| `score_venue_adjusted_unblocked` | Float64 | Unblocked attempts weighted for the score and venue at 5v5. |
| `rebound_shots` | Int64 | Unblocked shots that were rebounds. |
| `rebound_goals` | Int64 | Goals scored on rebounds. |
| `rebound_xg` | Float64 | Expected goals of the rebound shots. |
| `rebound_xg_generated` | Float64 | Expected goals of the rebounds the shots really left. |
| `low_danger_shots` | Int64 | Unblocked shots with an xg under 0.08. |
| `low_danger_xg` | Float64 | Expected goals of the low-danger shots. |
| `low_danger_goals` | Int64 | Goals on low-danger shots. |
| `medium_danger_shots` | Int64 | Unblocked shots with an xg from 0.08 up to 0.20. |
| `medium_danger_xg` | Float64 | Expected goals of the medium-danger shots. |
| `medium_danger_goals` | Int64 | Goals on medium-danger shots. |
| `high_danger_shots` | Int64 | Unblocked shots with an xg of 0.20 and over. |
| `high_danger_xg` | Float64 | Expected goals of the high-danger shots. |
| `high_danger_goals` | Int64 | Goals on high-danger shots. |
| `rebounds_generated` | Int64 | Shots the same team followed with a rebound shot. |
| `shots_frozen` | Int64 | Shots the goalie covered within three seconds. |
| `shots_play_stopped` | Int64 | Shots followed by another whistle within three seconds. |
| `shots_continued_in_zone` | Int64 | Shots after which play went on in the attacking zone. |
| `shots_continued_out_of_zone` | Int64 | Shots after which play went on outside the attacking zone. |
| `x_rebound` | Float64 | Expected rebounds generated. Null when the plays were scored by nhl_xg. |
| `x_frozen` | Float64 | Expected shots covered by the goalie. Null when the plays were scored by nhl_xg. |
| `x_stopped` | Float64 | Expected other whistles. Null when the plays were scored by nhl_xg. |
| `x_in_zone` | Float64 | Expected shots after which play goes on in the attacking zone. Null when the plays were scored by nhl_xg. |
| `x_out_of_zone` | Float64 | Expected shots after which play goes on outside it. Null when the plays were scored by nhl_xg. |
| `x_on_goal` | Float64 | Expected shots on goal. Null when the plays were scored by nhl_xg. |
| `created_xg` | Float64 | Expected goals made: shots that were not rebounds, plus the expected goals of the rebounds expected from every shot. Null when the plays were scored by nhl_xg. |
| `score_venue_adjusted_created_xg` | Float64 | Created_xg weighted for the score and venue at 5v5. Null when the plays were scored by nhl_xg. |
| `flurry_score_venue_adjusted_created_xg` | Float64 | Created_xg adjusted for flurries and weighted for the score and venue at 5v5. Null when the plays were scored by nhl_xg. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | A `by` column is not in `shots`, or is one of the values summed. |

**Example**

```python
from sportsdataverse.nhl import load_nhl_pbp_full, nhl_shot_value, nhl_shot_value_summary
shots = nhl_shot_value(load_nhl_pbp_full([2026]), xg_scored=True)
nhl_shot_value_summary(shots, ["season", "shooter_id"]).head()
```

### nhl_skater_games {#nhl_skater_games}

`nhl_skater_games(pbp: 'pl.DataFrame', shots: 'pl.DataFrame', *, shifts: 'pl.DataFrame | None' = None, positions: 'pl.DataFrame | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

One row per skater, game and situation: ice time, shifts, box counts, own and on-ice shot values.

`situation` is `all`, `5v5`, `5v4` (the skater's team is on the power play), `4v5` or `other`
(anything else, and any time a net is empty). The four add up to `all`. A penalty called while the other
team has its goalie off for the delay counts as if that goalie were in.

* `shift_starts_*` / `shift_ends_*` split shifts by the faceoff they began or ended on, from the
  skater's side; `fly` is a change with no faceoff in that second. A shift belongs to the situation of
  the second it starts (or ends) in.
* `on_for_*` / `on_against_*` are every column of `nhl_shot_value_summary`, summed over the
  shots taken by and against the skater's team while they were on the ice.
* `bench_for_*` / `bench_against_*` are the same game's shots while they were not.
* `after_shift_for_*` / `after_shift_against_*` are the shots in the five seconds after the skater
  left on the fly: a change with the puck going the right way, or one that left teammates exposed.
* `game_score` (on `all` rows) is Dom Luszczyszyn's public one-number game summary.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | the `load_nhl_pbp_full`-shaped frame `shots` came from, line changes included. |
| `shots` | `DataFrame` |  | `nhl_shot_value` output for the same games. |
| `shifts` | `DataFrame \| None` | `None` | line changes as `game_id`, `game_seconds`, `team_abbr`, `ids_on`, `ids_off`, for plays that carry none of their own. `pwhl_skater_games` passes it. |
| `positions` | `DataFrame \| None` | `None` | a frame with `player_id` and `position` (or `position_code`, as `load_nhl_rosters` names it). `ice_time_rank` then ranks forwards and defencemen apart, and goalies the feed never names in net are left out. |
| `return_as_pandas` | `bool` | `False` | return a pandas DataFrame instead of polars. |

**Returns**

one row per skater, game and situation played. Games without line changes are absent. A stretch the feed has no line changes for (the overtime of about 130 games in 2025-26) adds nothing to ice time, bench time or on-ice totals; what a skater did in it still counts in their own columns.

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
| `rebound_xg_generated` | Float64 | The skater's own: expected goals of the rebounds the shots really left. |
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
| `score_venue_adjusted_created_xg` | Float64 | The skater's own: created_xg weighted for the score and venue at 5v5. Null when the plays were scored by nhl_xg. |
| `flurry_score_venue_adjusted_created_xg` | Float64 | The skater's own: created_xg adjusted for flurries and weighted for the score and venue at 5v5. Null when the plays were scored by nhl_xg. |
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
| `on_for_rebound_xg_generated` | Float64 | Skater on the ice, their team: expected goals of the rebounds the shots really left. |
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
| `on_for_score_venue_adjusted_created_xg` | Float64 | Skater on the ice, their team: created_xg weighted for the score and venue at 5v5. Null when the plays were scored by nhl_xg. |
| `on_for_flurry_score_venue_adjusted_created_xg` | Float64 | Skater on the ice, their team: created_xg adjusted for flurries and weighted for the score and venue at 5v5. Null when the plays were scored by nhl_xg. |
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
| `on_against_rebound_xg_generated` | Float64 | Skater on the ice, the other team: expected goals of the rebounds the shots really left. |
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
| `on_against_score_venue_adjusted_created_xg` | Float64 | Skater on the ice, the other team: created_xg weighted for the score and venue at 5v5. Null when the plays were scored by nhl_xg. |
| `on_against_flurry_score_venue_adjusted_created_xg` | Float64 | Skater on the ice, the other team: created_xg adjusted for flurries and weighted for the score and venue at 5v5. Null when the plays were scored by nhl_xg. |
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
| `ValueError` | `pbp` or `shifts` lacks a column the calculation needs. |

**Example**

```python
from sportsdataverse.nhl import load_nhl_pbp_full, nhl_shot_value, nhl_skater_games
pbp = load_nhl_pbp_full([2026])
games = nhl_skater_games(pbp, nhl_shot_value(pbp, xg_scored=True))
print(games.shape)

# The season so far, best 5v5 share of expected goals first

from sportsdataverse.nhl import nhl_skater_totals
nhl_skater_totals(games).filter(pl.col("situation") == "5v5").sort("on_ice_xg_share").tail()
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
| `lam` | `float \| None` | `None` | an explicit ridge penalty; `None` selects via game-grouped k-fold CV over `LEAGUE_CONSTANTS[league].rapm_lambda_grid` (whole games held out; with a single game the stint is the unit, so its stints fall on both sides of a split). |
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
