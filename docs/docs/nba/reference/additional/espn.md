---
title: "NBA — additional Python functions — ESPN"
sidebar_label: "ESPN"
sidebar_position: 2
description: "NBA — additional Python functions — ESPN — function reference in sdv-py, the SportsDataverse Python package."
---
# NBA — additional Python functions — ESPN

### espn_nba_calendar {#espn_nba_calendar}

`espn_nba_calendar(season=None, ondays=None, return_as_pandas=False, **kwargs) -> 'pl.DataFrame'`

espn_nba_calendar - look up the NBA calendar for a given season from ESPN

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int` | `None` | Used to define different seasons. 2002 is the earliest available season. |
| `ondays` | `boolean` | `None` | Used to return dates for calendar ondays |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe. If False, returns a polars dataframe. |

**Returns**

Polars dataframe containing calendar dates for the requested season.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year. |
| `datetime` | String | The calendar day as ESPN sends it, an ISO 8601 UTC timestamp string. |
| `date` | String | Date in YYYY-MM-DD format. |
| `year` | String | 4-digit year. |
| `month` | String | Month of the calendar day as a two-digit string. |
| `day` | String | Day number within the month. |
| `dateURL` | String | The calendar day as YYYYMMDD, the dates= value of that day's scoreboard request. |
| `url` | String | RotoWire player page URL. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `season` is less than 2002. |

**Example**

```python
from sportsdataverse.nba import espn_nba_calendar
cal = espn_nba_calendar(season=2023)
print(cal.shape)

# Use ondays to get every scheduled date for the season

ondays = espn_nba_calendar(season=2023, ondays=True)

# Pipeline next step (loop the URLs to scrape day-by-day)

cal = espn_nba_calendar(season=2023, ondays=True)
urls = cal["url"].to_list()  # feed each into espn_nba_schedule
```

### espn_nba_game_all {#espn_nba_game_all}

`espn_nba_game_all(game_id: 'int', return_as_pandas: 'bool' = False, **kwargs)`

espn_nba_game_all() - Pull one game's plays, team box and player box from one ESPN request.

The hoopR name for this request (`hoopR::espn_nba_game_all`): a single `nba/summary`
fetch, returned as the three frames `espn_nba_pbp`, `espn_nba_team_box` and
`espn_nba_player_box` would return one request each.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int` |  | Unique game_id, can be obtained from `espn_nba_schedule()`. |
| `return_as_pandas` | `bool` | `False` | If True, the three frames are pandas instead of polars. |

**Returns**

hoopR's list names as keys -- `"Plays"` (the `load_nba_pbp` release frame), `"Team"` (the team box) and `"Player"` (the player box).

**Example**

```python
from sportsdataverse.nba import espn_nba_game_all
game = espn_nba_game_all(game_id=401585183)
print(game["Plays"].shape, game["Team"].shape, game["Player"].shape)

# Pipeline next step (one line)

game["Player"].sort("points", descending=True, nulls_last=True).select("athlete_display_name", "points").head()
```

### espn_nba_game_rosters {#espn_nba_game_rosters}

`espn_nba_game_rosters(game_id: 'int', raw=False, return_as_pandas=False, **kwargs) -> 'pl.DataFrame | pd.DataFrame | dict'`

espn_nba_game_rosters() - Pull the game by id.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int` |  | Unique game_id, can be obtained from espn_nba_schedule(). |
| `raw` | `bool` | `False` | If True, returns the Core v2 competitors payload (dict) as ESPN sent it; its roster, team and athlete `$ref` links are not followed. |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe. If False, returns a polars dataframe. |

**Returns**

Polars dataframe of game roster data with columns: 'athlete_id', 'athlete_uid', 'athlete_guid', 'athlete_type', 'first_name', 'last_name', 'full_name', 'athlete_display_name', 'short_name', 'weight', 'display_weight', 'height', 'display_height', 'age', 'date_of_birth', 'slug', 'jersey', 'linked', 'active', 'alternate_ids_sdr', 'birth_place_city', 'birth_place_state', 'birth_place_country', 'headshot_href', 'headshot_alt', 'experience_years', 'experience_display_value', 'experience_abbreviation', 'status_id', 'status_name', 'status_type', 'status_abbreviation', 'hand_type', 'hand_abbreviation', 'hand_display_value', 'draft_display_text', 'draft_round', 'draft_year', 'draft_selection', 'player_id', 'starter', 'valid', 'did_not_play', 'display_name', 'ejected', 'athlete_href', 'position_href', 'statistics_href', 'team_id', 'team_guid', 'team_uid', 'team_slug', 'team_location', 'team_name', 'team_abbreviation', 'team_display_name', 'team_short_display_name', 'team_color', 'team_alternate_color', 'is_active', 'is_all_star', 'logo_href', 'logo_dark_href', 'game_id' plus the athlete's `position_id`, `position_name`, `position_display_name`, `position_abbreviation` and `position_leaf`. With `raw=True`, the competitors payload (dict).

| col_name | type | description |
|---|---|---|
| `athlete_id` | Int64 | Unique athlete identifier (ESPN). |
| `athlete_uid` | String | ESPN athlete UID (universal identifier). |
| `athlete_guid` | String | ESPN athlete GUID. |
| `athlete_type` | String | Athlete type / class. |
| `first_name` | String | Player's first name. |
| `last_name` | String | Player's last name. |
| `full_name` | String | Player's full name. |
| `athlete_display_name` | String | Athlete display name (full). |
| `short_name` | String | Short display name. |
| `weight` | Float64 | Player weight in pounds. |
| `display_weight` | String | Player weight in display format (e.g. '180 lbs'). |
| `height` | Float64 | Player height (string e.g. '6-2' or inches). |
| `display_height` | String | Player height in display format (e.g. '6-2'). |
| `age` | Int64 | Player age (in years). |
| `date_of_birth` | String | Date of birth (YYYY-MM-DD). |
| `debut_year` | Int64 | Year of professional debut. |
| `citizenship` | String | Citizenship. |
| `slug` | String | URL-safe identifier. |
| `jersey` | String | Jersey number worn by the player. |
| `linked` | Boolean | TRUE if the record is linked to a related entity. |
| `active` | Boolean | TRUE if the row represents an active record (player / team / season). |
| `alternate_ids_sdr` | String |  |
| `birth_place_city` | String | Birth place city. |
| `birth_place_country` | String | Birth place country. |
| `headshot_href` | String | Headshot image URL. |
| `headshot_alt` | String | Alternative-text label for the headshot. |
| `contracts_href` | String |  |
| `experience_years` | Int64 | Experience years. |
| `contract_href` | String |  |
| `contract_bird_status` | Int64 | Contract bird status. |
| `contract_base_year_compensation_active` | Boolean | Contract base year compensation active. |
| `contract_poison_pill_provision_active` | Boolean |  |
| `contract_incoming_trade_value` | Int64 | Contract incoming trade value. |
| `contract_outgoing_trade_value` | Int64 | Contract outgoing trade value. |
| `contract_minimum_salary_exception` | Boolean | Contract minimum salary exception. |
| `contract_option_type` | Int64 | Contract option type. |
| `contract_salary` | Int64 | Contract salary. |
| `contract_salary_remaining` | Int64 | Contract salary remaining. |
| `contract_years_remaining` | Int64 | Contract years remaining. |
| `contract_season_href` | String |  |
| `contract_team_href` | String |  |
| `contract_trade_kicker_active` | Boolean | Contract trade kicker active. |
| `contract_trade_kicker_percentage` | Float64 | Contract trade kicker percentage (0-1 decimal). |
| `contract_trade_kicker_value` | Int64 | Contract trade kicker value. |
| `contract_trade_kicker_trade_value` | Int64 | Contract trade kicker trade value. |
| `contract_trade_restriction` | Boolean | Contract trade restriction. |
| `contract_unsigned_foreign_pick` | Boolean | Contract unsigned foreign pick. |
| `contract_active` | Boolean | Contract active. |
| `draft_display_text` | String | Draft display text. |
| `draft_round` | Int64 | Round of the draft selection. |
| `draft_year` | Int64 | Draft year (4-digit). |
| `draft_selection` | Int64 | Draft selection. |
| `draft_team_href` | String |  |
| `draft_pick_href` | String |  |
| `status_id` | Int64 | Status identifier. |
| `status_name` | String | Status label. |
| `status_type` | String | Status type. |
| `status_abbreviation` | String | Status abbreviation. |
| `position_id` | Int64 | ESPN's numeric identifier of the athlete's listed position (the Core v2 position resource id). |
| `position_name` | String | Name of the athlete's listed position from ESPN's position resource, e.g. Guard or Forward. |
| `position_display_name` | String | Display form of the athlete's listed position as ESPN renders it; usually equal to position_name. |
| `position_abbreviation` | String | Short code of the athlete's listed position (e.g. G, F, RW, OL), from ESPN's position resource. |
| `position_leaf` | Boolean | Whether the position is a leaf of ESPN's position tree; False marks a grouping, not a specific role. |
| `birth_place_state` | String | Birth place state. |
| `college_athlete_href` | String |  |
| `hand_type` | String | Hand type. |
| `hand_abbreviation` | String | Hand abbreviation. |
| `hand_display_value` | String | Hand display value. |
| `starter` | Boolean | TRUE if the player was in the starting lineup; FALSE otherwise. |
| `jersey_right` | String |  |
| `valid` | Boolean | Valid. |
| `did_not_play` | Boolean | TRUE if the player did not appear in the game. |
| `display_name` | String | Display name. |
| `reason` | String | Reason. |
| `ejected` | Boolean | TRUE if the player was ejected from the game. |
| `athlete_href` | String |  |
| `position_href` | String |  |
| `statistics_href` | String |  |
| `team_id` | Int64 | Unique team identifier. |
| `order` | Int64 | Display order within the result set. |
| `home_away` | String | Game venue label ('home' or 'away'). |
| `winner` | Boolean | Winner. |
| `team_guid` | String | ESPN team GUID. |
| `team_uid` | String | ESPN universal team identifier (UID format 's:40~l:...~t:...'). |
| `team_slug` | String | URL-safe team identifier (e.g. 'lasvegas-aces' / 'aces'). |
| `team_location` | String | Team city or location string. |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `team_display_name` | String | Full team display name. |
| `team_short_display_name` | String | Short team display name (e.g. 'Aces'). |
| `team_color` | String | Team primary color (hex without leading '#'). |
| `team_alternate_color` | String | Team alternate color (hex without leading '#'). |
| `is_active` | Boolean | Is active. |
| `is_all_star` | Boolean | Is all star. |
| `logo_href` | String | Team or league logo URL. |
| `logo_dark_href` | String | Logo URL for dark backgrounds. |
| `game_id` | Int64 | Unique game identifier. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN has no competitors, roster or athlete resource for the game (404), or every rostered athlete's `$ref` answered 404. A single 404 athlete is left out with a `UserWarning` and the rest of the roster is returned. |
| `AssetFetchError` | A fetch failed (403, 429, 5xx, a dropped connection); never treated as a missing athlete. |

**Example**

```python
from sportsdataverse.nba import espn_nba_game_rosters
rosters = espn_nba_game_rosters(game_id=401585183)
print(rosters.shape)

# Pandas round-trip

rosters_pd = espn_nba_game_rosters(game_id=401585183, return_as_pandas=True)
rosters_pd.head()

# Pipeline next step (filter to game starters)

import polars as pl
starters = espn_nba_game_rosters(game_id=401585183).filter(
    pl.col("starter") == True
)
```

### espn_nba_pbp {#espn_nba_pbp}

`espn_nba_pbp(game_id: 'int', raw: 'bool' = False, return_parsed: 'bool' = True, return_as_pandas: 'bool' = False, order_repairs: 'bool' = False, v3_placement: 'bool' = False, **kwargs)`

espn_nba_pbp() - Pull one game's play-by-play from ESPN's `nba/summary` endpoint.

By default the plays come back as the frame the `espn_nba_pbp` release publishes (what
`~sportsdataverse.nba.load_nba_pbp` reads): snake_case columns, Int32 team / athlete /
game ids, the Int64 play `id` and its `play_id` copy, `game_date` / `game_date_time`, the hoopR shot
coordinates, `athlete_name_{1,2,3}`, and `home_score` / `away_score` rebuilt from the
scoring plays when that reproduces the final (`score_source` says which).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int` |  | Unique game_id, can be obtained from nba_schedule(). |
| `raw` | `bool` | `False` | If True, returns the raw json from the API endpoint (wins over `return_parsed`). |
| `return_parsed` | `bool` | `True` | If True (default), returns the release play-by-play frame. If False, returns the game dictionary (the shape before 0.2.0, which `helper_nba_play_by_play` / `helper_nba_team_box` / `helper_nba_player_box` and `game_page_frames` read). |
| `return_as_pandas` | `bool` | `False` | If True, returns the frame as pandas instead of polars. Ignored with `raw=True` or `return_parsed=False`, which return a dict. |
| `order_repairs` | `bool` | `False` | If True, apply the in-tick order repairs R1 / R2 (`~sportsdataverse.basketball.espn_order_repairs.repair_espn_pbp_order`; see `helper_nba_play_by_play`). Default False returns ESPN's array order, as the release does. |
| `v3_placement` | `bool` | `False` | If True, place the rows inside each clock tick by the stats.nba.com v3 event order (`~sportsdataverse.basketball.espn_v3_placement.place_espn_by_v3`; see `helper_nba_play_by_play`), falling back to R1 / R2. Reads the season's v3 release and schedule crosswalk. A game that keeps ESPN's posted scores (`score_source` `"espn"`) stays in array order even where placement or a repair would move a row (`order_source` `"espn_array+scores_kept"`). Default False. |

**Returns**

One row per play, columns (in order) and dtypes as the release (`load_nba_pbp`) for that season, then the labeled actor roles (`{role}_player_id` / `{role}_player_name` for the shooter, assist, block, steal, turnover, foul, rebound, sub in / out and jump-ball winner / loser / recoverer) and `shot_distance` (feet), which the published releases predate; a pandas frame with `return_as_pandas=True`. Zero rows, with the release's columns and the role columns, when ESPN has no play-by-play for the game (`playByPlaySource == "none"`) or 10 or fewer plays (hoopR returns NULL). With `order_repairs=True`, the rows in the repaired order, with `order_index` (Int64), `order_repair` and `order_source` (String) after `score_source` (also on the zero-row frame). With `v3_placement=True`, the rows in the placed order, with those three and `v3_game_id` (String) and `v3_action_number` (Int64) after `score_source`. With `return_parsed=False`, a dictionary of game data with keys - "gameId", "plays", "winprobability", "boxscore", "header", "broadcasts", "videos", "playByPlaySource", "standings", "leaders", "seasonseries", "timeouts", "pickcenter", "againstTheSpread", "odds", "predictor", "espnWP", "gameInfo", "season".

| col_name | type | description |
|---|---|---|
| `game_play_number` | Int32 | Sequential play number within the game. |
| `id` | Int64 | Id. |
| `play_id` | Int64 | ESPN play id, the same value as id as an Int64, under the name the game-story and win-probability frames use; sdv-py adds it at load when the release does not ship it. |
| `sequence_number` | Int32 | Sequence number representing a shot-possession (V3 PBP). |
| `type_id` | Int32 | Type identifier (numeric). |
| `type_text` | String | Display text for the type field. |
| `text` | String | Text description of the play / record. |
| `away_score` | Int32 | Away team's score after the play. Rebuilt from the scoring plays in feed order when that reaches the official final (score_source 'rebuilt'), otherwise ESPN's per-play value (score_source 'espn'). Seasons published before the repair carry ESPN's per-play value. |
| `home_score` | Int32 | Home team's score after the play. Rebuilt from the scoring plays in feed order when that reaches the official final (score_source 'rebuilt'), otherwise ESPN's per-play value (score_source 'espn'). Seasons published before the repair carry ESPN's per-play value. |
| `period_number` | Int32 | Numeric period (1-4 for quarters; 5+ for OT). |
| `period_display_value` | String | Period display label (e.g. '1st Quarter', 'OT'). |
| `clock_display_value` | String | Game clock display string (e.g. '8:32'). |
| `scoring_play` | Boolean | TRUE if the play resulted in points scored. |
| `score_value` | Int32 | Point value of the play (2 / 3 / 1). |
| `team_id` | Int32 | Unique team identifier. |
| `athlete_id_1` | Int32 | Primary athlete identifier (e.g. shooter). |
| `athlete_id_2` | Int32 | Secondary athlete identifier (e.g. assister / fouler). |
| `athlete_id_3` | Int32 | Athlete id 3. |
| `wallclock` | String | Wallclock. |
| `shooting_play` | Boolean | TRUE if the play was a shooting attempt. |
| `coordinate_x_raw` | Float64 | X coordinate as returned by the API before any adjustment. |
| `coordinate_y_raw` | Float64 | Y coordinate as returned by the API before any adjustment. |
| `points_attempted` | Int32 | Point value attempted on the shot (2 or 3; 1 for a free throw). |
| `short_description` | String | Short text description of the play from ESPN. |
| `game_id` | Int32 | Unique game identifier. |
| `season` | Int32 | Season year. |
| `season_type` | Int32 | Season type (1=pre-season, 2=regular season, 3=postseason, 4=off-season for ESPN; or string label for WNBA Stats). |
| `home_team_id` | Int32 | Unique identifier for the home team. |
| `home_team_name` | String | Home team name. |
| `home_team_mascot` | String | Home team mascot. |
| `home_team_abbrev` | String | Home team three-letter abbreviation. |
| `home_team_name_alt` | String | Alternate home team name. |
| `away_team_id` | Int32 | Unique identifier for the away team. |
| `away_team_name` | String | Away team name. |
| `away_team_mascot` | String | Away team mascot. |
| `away_team_abbrev` | String | Away team three-letter abbreviation. |
| `away_team_name_alt` | String | Alternate away team name. |
| `game_spread` | Float64 | Game spread (signed; positive = home favored). |
| `home_favorite` | Boolean | TRUE if the home team is the betting favorite. |
| `game_spread_available` | Boolean | TRUE if a point spread was available. |
| `home_team_spread` | Float64 | Home team's point spread. |
| `qtr` | Int32 | Quarter (1-4) or OT period (5+). |
| `time` | String | Time / clock value. |
| `clock_minutes` | Int32 | Clock minutes split out for convenience. |
| `clock_seconds` | Float64 | Clock seconds split out for convenience. |
| `home_timeout_called` | Boolean | Whether the play is a timeout called by the home team. |
| `away_timeout_called` | Boolean | Whether the play is a timeout called by the away team. |
| `half` | Int32 | Half of the game (1 or 2). |
| `game_half` | Int32 | Half of the game (1 or 2). |
| `lag_qtr` | Int32 | Quarter lag (the previous-play's quarter). |
| `lead_qtr` | Int32 | Quarter lead (the next-play's quarter). |
| `lag_half` | Int32 | A lag column on the half |
| `lead_half` | Int32 | A lead column on the half |
| `start_quarter_seconds_remaining` | Float64 | Seconds remaining in the period at the start of the play. |
| `start_half_seconds_remaining` | Float64 | Seconds remaining in the half at the start of the play. |
| `start_game_seconds_remaining` | Float64 | Seconds remaining in the game at the start of the play. |
| `end_quarter_seconds_remaining` | Float64 | Seconds remaining in the period at the end of the play. |
| `end_half_seconds_remaining` | Float64 | Seconds remaining in the half at the end of the play. |
| `end_game_seconds_remaining` | Float64 | Seconds remaining in the game at the end of the play. |
| `period` | Int32 | Period of the game (1-4 quarters; 5+ for OT). |
| `coordinate_x` | Float64 | X coordinate on the court (half-court layout). |
| `coordinate_y` | Float64 | Y coordinate on the court (half-court layout). |
| `game_date` | Date | Game date (YYYY-MM-DD). |
| `game_date_time` | Datetime(time_unit='us', time_zone='America/New_York') | Game start date/time (ISO 8601). |
| `athlete_name_1` | String | Name of the primary athlete involved in the play (pairs with athlete_id_1). |
| `athlete_name_2` | String | Name of the secondary athlete involved in the play (e.g. the assister or fouled player). |
| `athlete_name_3` | String | Name of the tertiary athlete involved in the play. |
| `type_abbreviation` | String | Type abbreviation. |
| `score_source` | String | Where this game's home_score/away_score come from: 'rebuilt' (summed from the scoring plays and equal to the official final on the last play) or 'espn' (ESPN's per-play values, kept when the rebuild misses the final or the game has no final). Absent from seasons published before the repair. Select it by name: it is the play-by-play builder's last column, but a release can carry columns after it. |
| `shooter_player_id` | Int32 | ESPN athlete id of the player who took the shot, field goal or free throw: `athlete_id_1` on a shooting play; null on a make the text credits to no shooter (`team makes ... (X assists)`). The play text fills it only where the slot is empty, and only with a player in the game's box score. |
| `shooter_player_name` | String | Box-score display name of `shooter_player_id`. |
| `assist_player_id` | Int32 | ESPN athlete id of the passer credited with the assist on a made field goal: `athlete_id_2` (the text's `(X assists)` / `Assisted by X.`). The play text fills it only where the slot is empty, and only with a player in the game's box score. |
| `assist_player_name` | String | Box-score display name of `assist_player_id`. |
| `block_player_id` | Int32 | ESPN athlete id of the player who blocked the shot: `athlete_id_2` on a missed NBA / WNBA field goal (`X blocks Y's ...`), `athlete_id_1` on a college `Block Shot` row (`X Block.`). The play text fills it only where the slot is empty, and only with a player in the game's box score. |
| `block_player_name` | String | Box-score display name of `block_player_id`. |
| `steal_player_id` | Int32 | ESPN athlete id of the player credited with the steal: `athlete_id_2` on an NBA / WNBA turnover (`(X steals)`), `athlete_id_1` on a college `Steal` row (`X Steal.`) and on an older turnover that lists the stealer first. The play text fills it only where the slot is empty, and only with a player in the game's box score. |
| `steal_player_name` | String | Box-score display name of `steal_player_id`. |
| `turnover_player_id` | Int32 | ESPN athlete id of the player charged with the turnover: `athlete_id_1` on a turnover play (`athlete_id_2` when an older play lists the stealer first). The play text fills it only where the slot is empty, and only with a player in the game's box score. |
| `turnover_player_name` | String | Box-score display name of `turnover_player_id`. |
| `foul_player_id` | Int32 | ESPN athlete id of the player charged with the foul (personal, shooting, offensive, loose ball, blocking, take, technical, flagrant): `athlete_id_1` on a foul play (`X personal foul` / `Foul on X.`); ESPN does not name the player fouled. The play text fills it only where the slot is empty, and only with a player in the game's box score. |
| `foul_player_name` | String | Box-score display name of `foul_player_id`. |
| `rebound_player_id` | Int32 | ESPN athlete id of the rebounder: `athlete_id_1` on an offensive or defensive rebound; null on a team rebound. The play text fills it only where the slot is empty, and only with a player in the game's box score. |
| `rebound_player_name` | String | Box-score display name of `rebound_player_id`. |
| `sub_in_player_id` | Int32 | ESPN athlete id of the player entering the game: `athlete_id_1` on an NBA / WNBA substitution (`X enters the game for Y`); the player of a college `X subbing in for TEAM` row. The play text fills it only where the slot is empty, and only with a player in the game's box score. |
| `sub_in_player_name` | String | Box-score display name of `sub_in_player_id`. |
| `sub_out_player_id` | Int32 | ESPN athlete id of the player leaving the game: `athlete_id_2` on an NBA / WNBA substitution; the player of a college `X subbing out for TEAM` row. The play text fills it only where the slot is empty, and only with a player in the game's box score. |
| `sub_out_player_name` | String | Box-score display name of `sub_out_player_id`. |
| `jump_ball_winner_player_id` | Int32 | ESPN athlete id of the jumper who won the jump ball: on an NBA / WNBA jump ball (`A vs. B (C gains possession)`), the jumper (`athlete_id_1` or `athlete_id_2`) on the box-score team of the recoverer C, null when no player gains possession; the player of a college `Jump Ball won by TEAM` row. The play text fills it only where the slot is empty, and only with a player in the game's box score. |
| `jump_ball_winner_player_name` | String | Box-score display name of `jump_ball_winner_player_id`. |
| `jump_ball_loser_player_id` | Int32 | ESPN athlete id of the jumper who lost the jump ball: on an NBA / WNBA jump ball, the other jumper (not on the recoverer's team), null when no player gains possession; the player of a college `Jump Ball lost by TEAM` row. The play text fills it only where the slot is empty, and only with a player in the game's box score. |
| `jump_ball_loser_player_name` | String | Box-score display name of `jump_ball_loser_player_id`. |
| `jump_ball_recoverer_player_id` | Int32 | ESPN athlete id of the player who gained possession off the jump ball (the winner's teammate): `athlete_id_3` (`(C gains possession)`); NBA / WNBA only. The play text fills it only where the slot is empty, and only with a player in the game's box score. |
| `jump_ball_recoverer_player_name` | String | Box-score display name of `jump_ball_recoverer_player_id`. |
| `shot_distance` | Float64 | Field-goal distance in feet: the play text's `N-foot`, else the distance from the hoop by ESPN's shot coordinates, truncated to whole feet (within a foot of the text where both exist); null on free throws, non-shots and unlocated shots. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | When ESPN has no summary for `game_id` (a 404). |
| `AssetFetchError` | When a fetch fails (a 403, a rate limit, an exhausted retry budget): the ESPN summary, or with `v3_placement` the v3 release or the schedule crosswalk. |
| `ValueError` | With `v3_placement`, when the release's game id columns are not the documented dtypes (a float ESPN id, or a v3 id that is not the zero-padded String). |

**Example**

```python
from sportsdataverse.nba import espn_nba_pbp
plays = espn_nba_pbp(game_id=401585183)
print(plays.shape)

# Pipeline next step (made threes)

import polars as pl
plays.filter(pl.col("scoring_play") == True, pl.col("score_value") == 3).height

# The game dictionary (box score, header, pickcenter, ...)

pbp = espn_nba_pbp(game_id=401585183, return_parsed=False)
print(list(pbp.keys()))

# Pull only the raw ESPN summary payload (skip cleaning)

raw_pbp = espn_nba_pbp(game_id=401585183, raw=True)
```

### espn_nba_player_box {#espn_nba_player_box}

`espn_nba_player_box(game_id: 'int', return_as_pandas: 'bool' = False, **kwargs)`

espn_nba_player_box() - Pull one game's player box score from ESPN's `nba/summary` endpoint.

The hoopR name for this request (`hoopR::espn_nba_player_box`): one `summary` fetch run
through `~sportsdataverse.nba.helper_nba_player_box`, so the frame is the one the
`espn_nba_player_boxscores` release publishes (what
`~sportsdataverse.nba.load_nba_player_boxscore` reads) for that game.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int` |  | Unique game_id, can be obtained from `espn_nba_schedule()`. |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas frame instead of polars. |

**Returns**

One row per athlete (did-not-play athletes included, with null stats), away team first, with the release's player-box columns. A frame with no columns when ESPN has no box score for the game.

**Example**

```python
from sportsdataverse.nba import espn_nba_player_box
player_box = espn_nba_player_box(game_id=401585183)
print(player_box.shape)

# Pipeline next step (one line)

player_box.filter(pl.col("did_not_play") == False).select("athlete_display_name", "points")
```

### espn_nba_team_box {#espn_nba_team_box}

`espn_nba_team_box(game_id: 'int', return_as_pandas: 'bool' = False, **kwargs)`

espn_nba_team_box() - Pull one game's team box score from ESPN's `nba/summary` endpoint.

The hoopR name for this request (`hoopR::espn_nba_team_box`): one `summary` fetch run
through `~sportsdataverse.nba.helper_nba_team_box`, so the frame is the one the
`espn_nba_team_boxscores` release publishes (what
`~sportsdataverse.nba.load_nba_team_boxscore` reads) for that game.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int` |  | Unique game_id, can be obtained from `espn_nba_schedule()`. |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas frame instead of polars. |

**Returns**

Two rows, one per team, with the release's team-box columns. A frame with no columns when ESPN has no box score for the game.

**Example**

```python
from sportsdataverse.nba import espn_nba_team_box
team_box = espn_nba_team_box(game_id=401585183)
print(team_box.shape)

# Pipeline next step (one line)

team_box.select("team_display_name", "team_score", "team_winner")
```

### scoreboard_event_parsing {#scoreboard_event_parsing}

`scoreboard_event_parsing(event)`

Internal helper that flattens an ESPN NBA scoreboard event dict into a

shape suitable for `pd.json_normalize`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `event` | `dict` |  | A single scoreboard `events[*]` entry from the ESPN NBA scoreboard API. |

**Returns**

The same event dict, mutated in place with `home`/`away` copies of the competitors and trimmed of unused link/odds keys.

**Example**

```python
from sportsdataverse.nba import espn_nba_schedule
sched = espn_nba_schedule(dates=20230102)
```
