---
title: "PWHL — additional Python functions — HockeyTech / LeagueStat: team_games–unit_ratings"
sidebar_label: "HockeyTech / LeagueStat: team_games–unit_ratings"
sidebar_position: 4
description: "PWHL — additional Python functions — HockeyTech / LeagueStat: team_games–unit_ratings — function reference in sdv-py, the SportsDataverse Python package."
---
# PWHL — additional Python functions — HockeyTech / LeagueStat: team_games–unit_ratings

### pwhl_team_games {#pwhl_team_games}

`pwhl_team_games(pbp: 'pl.DataFrame', shifts: 'pl.DataFrame', *, xg_model: 'Any' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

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
| `for_rebound_xg_generated` | Float64 | The team: expected goals of the rebounds the shots really left. |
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
| `for_score_venue_adjusted_created_xg` | Float64 | The team: created_xg weighted for the score and venue at 5v5. Null when the plays were scored by nhl_xg. |
| `for_flurry_score_venue_adjusted_created_xg` | Float64 | The team: created_xg adjusted for flurries and weighted for the score and venue at 5v5. Null when the plays were scored by nhl_xg. |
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
| `against_rebound_xg_generated` | Float64 | The other team: expected goals of the rebounds the shots really left. |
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
| `against_score_venue_adjusted_created_xg` | Float64 | The other team: created_xg weighted for the score and venue at 5v5. Null when the plays were scored by nhl_xg. |
| `against_flurry_score_venue_adjusted_created_xg` | Float64 | The other team: created_xg adjusted for flurries and weighted for the score and venue at 5v5. Null when the plays were scored by nhl_xg. |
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
import polars as pl
from sportsdataverse.pwhl import load_pwhl_pbp, load_pwhl_shifts, pwhl_team_games
teams = pwhl_team_games(load_pwhl_pbp(2025), load_pwhl_shifts(2025))
teams.filter(pl.col("situation") == "5v5").group_by("team_abbr").agg(pl.col("for_xg", "against_xg").sum())
```

### pwhl_team_roster {#pwhl_team_roster}

`pwhl_team_roster(team_id: 'int', season: 'int | None' = None, season_id: 'int | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

PWHL team roster for a given team + season.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `team_id` | `int` |  | The HockeyTech team id. |
| `season` | `int \| None` | `None` | Season as an END year (2026 = the 2025-26 season). Defaults to the newest regular season when neither `season` nor `season_id` is given. |
| `season_id` | `int \| None` | `None` | The HockeyTech season id, when it is already known. |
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
| `h` | String | Listed height in feet and inches, as text (e.g., "5'10"). |
| `w` | String | Listed weight as text; "0" where the league lists none, which is every row of the captured roster. |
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

`pwhl_teams(season: 'int | None' = None, season_id: 'int | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

PWHL teams for a given season.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int \| None` | `None` | Season as an END year (2026 = the 2025-26 season). Defaults to the newest regular season when neither `season` nor `season_id` is given. |
| `season_id` | `int \| None` | `None` | The HockeyTech season id, when it is already known. |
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

`pwhl_transactions(return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

PWHL roster transactions.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per transaction on the feed's current page (the newest 20): `transaction_date` / `transaction_time`, `transaction_type` / `ttype_text`, `title`, `detail`, `player_id` / `player_name` / `position`, and `team_id` / `team_name` / `team_code` / `team_city` (`player_id` / `team_id` Int64, the rest String). A pandas DataFrame when `return_as_pandas` is True.

| col_name | type | description |
|---|---|---|
| `transaction_type` | String | HockeyTech transaction category code, for example '2' for a signing. |
| `title` | String | Display title of the transaction, for example 'Signed'. |
| `ttype` | String | HockeyTech roster action code, for example '1' for an addition. |
| `ttype_text` | String | Label of the roster action, for example 'ADD'. |
| `transaction_date` | String | Calendar date of the roster action in YYYY-MM-DD format. |
| `transaction_time` | String | Local time of the roster action in HH:MM:SS format. |
| `formatted_transaction_date` | String | Display date supplied by HockeyTech, for example '07/10/2026'. |
| `timezone` | String | Time zone of the local transaction time, for example 'Canada/Eastern'. |
| `player_id` | Int64 | HockeyTech ID of the player involved in the transaction. |
| `response1` | String | First response field supplied by HockeyTech, blank for the captured signings. |
| `response2` | String | Second response field supplied by HockeyTech, blank for the captured signings. |
| `first_name` | String | Given name of the player involved in the transaction. |
| `last_name` | String | Family name of the player involved in the transaction. |
| `player_name` | String | Display name of the player, including the position in parentheses when supplied. |
| `position` | String | Playing position abbreviation at the time of the roster action. |
| `team_id` | Int64 | HockeyTech ID of the team named in the roster action. |
| `team_city` | String | Home city of the team named in the transaction. |
| `team_name` | String | Full team name supplied with the transaction. |
| `team_code` | String | Team abbreviation, for example 'OTT' for Ottawa. |
| `division` | String | HockeyTech division label, for example 'PWHL'. |
| `team_logo` | String | URL of the team logo supplied with the transaction. |
| `detail` | String | Description of the transaction supplied by HockeyTech. |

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

`pwhl_unit_ratings(pbp: 'pl.DataFrame', shifts: 'pl.DataFrame', *, model_dir: 'str | None' = None, xg_model: 'Any' = None, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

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
from sportsdataverse.pwhl import load_pwhl_pbp, load_pwhl_rosters, load_pwhl_shifts
from sportsdataverse.pwhl.pwhl_player_impact import pwhl_unit_ratings
units = pwhl_unit_ratings(load_pwhl_pbp(2025), load_pwhl_shifts(2025), players=load_pwhl_rosters(2025))
```
