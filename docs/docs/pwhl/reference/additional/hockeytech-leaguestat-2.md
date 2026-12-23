---
title: "PWHL — additional Python functions — HockeyTech / LeagueStat: stats–unit_ratings"
sidebar_label: "HockeyTech / LeagueStat: stats–unit_ratings"
sidebar_position: 3
description: "PWHL — additional Python functions — HockeyTech / LeagueStat: stats–unit_ratings — function reference in sdv-py, the SportsDataverse Python package."
---
# PWHL — additional Python functions — HockeyTech / LeagueStat: stats–unit_ratings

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

### pwhl_team_roster {#pwhl_team_roster}

`pwhl_team_roster(team_id: 'int', season: 'Optional[int]' = None, season_id: 'Optional[int]' = None, return_as_pandas: 'bool' = False) -> 'Any'`

PWHL team roster for a given team + season.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `team_id` | `int` |  | The HockeyTech team id. |
| `season` | `Optional[int]` | `None` | Season as an END year (2026 = the 2025-26 season). Defaults to the newest regular season when neither `season` nor `season_id` is given. |
| `season_id` | `Optional[int]` | `None` | The HockeyTech season id, when it is already known. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per rostered player: `player_id`, `person_id`, names (`first_name`, `last_name`, `display_name`), `position`, `tp_jersey_number`, `shoots` / `catches`, `height` / `weight`, `birthdate`, home and birth places, `rookie`, `veteran_status`, `draft_status` and `player_image`. The `id` / `*_id` columns are Int64; the rest are String, as the feed ships them. A pandas DataFrame when `return_as_pandas` is True.

| col_name | type | description |
|---|---|---|
| `id` | Int64 | Unique player identifier. |
| `person_id` | Int64 | Unique person identifier. |
| `active` | String | Whether athlete is currently active. |
| `first_name` | String | Player first name. |
| `last_name` | String | Player last name. |
| `phonetic_name` | String | Phonetic spelling of the player name. |
| `display_name` | String | Player display name. |
| `shoots` | String | Shooting hand. |
| `hometown` | String | Prospect hometown. |
| `homeprov` | String | Player home province/state. |
| `homecntry` | String | Player home country. |
| `homeplace` | String | Player home place description. |
| `birthtown` | String | Player birth town. |
| `birthprov` | String | Player birth province/state. |
| `birthcntry` | String | Player birth country. |
| `birthplace` | String | City, province/state, or country where the player was born, as recorded in the PWHL HockeyTech roster. |
| `height` | String | Player height in inches. |
| `weight` | String | Player weight in pounds. |
| `height_hyphenated` | String | Player's height formatted as feet-inches with a hyphen separator (e.g., '5-9'), as supplied by the PWHL HockeyTech API. |
| `hidden` | String | Flag indicating whether the player's roster entry is suppressed from public-facing displays in the PWHL HockeyTech system. |
| `current_team` | String | Name or identifier of the PWHL team to which the player is currently rostered. |
| `player_id` | Int64 | Unique player identifier. |
| `status` | String | Status string (e.g. captain markers). |
| `birthdate` | String | Date of birth. |
| `birthdate_year` | String | Player birth year. |
| `rawbirthdate` | String | Player's birth date as a raw string in the format returned by the PWHL HockeyTech API, typically YYYY-MM-DD. |
| `latest_team_id` | Int64 | Most recent team identifier. |
| `veteran_status` | String | Player veteran status. |
| `veteran_description` | String | Text label or descriptor indicating the player's veteran status or experience classification in the PWHL. |
| `team_id` | Int64 | Unique team identifier. |
| `team_name` | String | Team name. |
| `division` | String | Division identifier. |
| `tp_jersey_number` | String | Jersey number assigned to the player on the current PWHL team roster, as provided by the HockeyTech feed. |
| `rookie` | String | Whether the player is a rookie. |
| `position_id` | Int64 | Official position identifier. |
| `position` | String | Player position. |
| `nhlteam` | String | Name or identifier of the NHL organization that holds the player's NHL rights, if applicable. |
| `player_id_1` | String | Alternate or secondary HockeyTech player identifier, distinct from the primary person_id and player_id fields. |
| `is_rookie` | String | Whether the player is a rookie. |
| `h` | String |  |
| `w` | String |  |
| `draft_status` | String | Text description of the player's draft history or eligibility status (e.g., undrafted, drafted year and round). |
| `name` | String | Player full name, first then last (e.g. 'Megan Keller'). |
| `player_image` | String | URL of the player's official roster photograph from the PWHL HockeyTech feed. |
| `catches` | String | Catching hand (goalies). |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | The feed answered 404. |
| `AssetFetchError` | The fetch failed: a non-2xx status, an empty or unparseable body, or an `Undefined Tab` / `InvalidView` sentinel. |

**Example**

```python
from sportsdataverse.pwhl import pwhl_team_roster
df = pwhl_team_roster(team_id=1, season=2025)

# Next step

import polars as pl
df.filter(pl.col("position") == "G")
```

### pwhl_teams {#pwhl_teams}

`pwhl_teams(season: 'Optional[int]' = None, season_id: 'Optional[int]' = None, return_as_pandas: 'bool' = False) -> 'Any'`

PWHL teams for a given season.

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

**Example**

```python
from sportsdataverse.pwhl import pwhl_teams
df = pwhl_teams(season=2025)

# Next step

df.select("team_id", "team_name", "team_code")
```

### pwhl_transactions {#pwhl_transactions}

`pwhl_transactions(return_as_pandas: 'bool' = False) -> 'Any'`

PWHL roster transactions.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per transaction on the feed's current page (the newest 20): `transaction_date` / `transaction_time`, `transaction_type` / `ttype_text`, `title`, `detail`, `player_id` / `player_name` / `position`, and `team_id` / `team_name` / `team_code` / `team_city` (`player_id` / `team_id` Int64, the rest String). A pandas DataFrame when `return_as_pandas` is True.

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | The feed answered 404. |
| `AssetFetchError` | The fetch failed: a non-2xx status, an empty or unparseable body, or an `Undefined Tab` / `InvalidView` sentinel. |

**Example**

```python
from sportsdataverse.pwhl import pwhl_transactions
df = pwhl_transactions()

# Next step

df.head()
```

### pwhl_unit_ratings {#pwhl_unit_ratings}

`pwhl_unit_ratings(pbp: 'pl.DataFrame', shifts: 'pl.DataFrame', *, model_dir: "'str | None'" = None, xg_model: 'Any' = None, **kwargs: 'Any') -> "'pl.DataFrame | pd.DataFrame'"`

⑤ PWHL line/pair ratings -- shim over `nhl_unit_ratings` with `league='pwhl'`.

Guards on PWHL shift-chart coverage (see the module docstring).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | a `load_pwhl_pbp` frame (adapted, see the module docstring) or a frame already shaped like `load_nhl_pbp_full`. |
| `shifts` | `DataFrame` |  | the matching `load_pwhl_shifts` frame, or one shaped like `load_nhl_shifts`. |
| `model_dir` | `str \| None` | `None` | booster directory for NHL-shaped input (the borrowed NHL xG boosters). |
| `xg_model` | `Any` | `None` | a fitted `PwhlCoordXGModel` scoring HockeyTech input; `None` fits one on `pbp` (see `sportsdataverse.pwhl.pwhl_xg_proxy.pwhl_shot_xg`). That default is an in-sample fit: the goals in `pbp` shape the xG the ratings are fit to. For a backtest, pass a model fit on prior seasons only. |

**Returns**

Same schema as `nhl_unit_ratings`: `team:Utf8, unit_ids:Utf8, unit_players:Utf8, toi_minutes:Float64, on_ice_xgf:Float64, on_ice_xga:Float64, on_ice_xgf_pct:Float64, summed_rapm:Float64, unit_value:Float64`. A zero-row frame with this schema (+ a `cli_warn`) when PWHL shift coverage is insufficient.

No returns table is published for this function: no capture: since #846 it runs on the published PWHL pbp and shift releases (tested on five real 2025 games) and returns the same schema as its NHL engine, which has no capture of its own.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | A HockeyTech pbp/shift column the NHL contract needs is missing. |

**Example**

```python
from sportsdataverse.pwhl import load_pwhl_pbp, load_pwhl_shifts
from sportsdataverse.pwhl.pwhl_player_impact import pwhl_unit_ratings
units = pwhl_unit_ratings(load_pwhl_pbp(2025), load_pwhl_shifts(2025))
```
