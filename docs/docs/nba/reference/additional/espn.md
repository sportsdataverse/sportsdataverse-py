---
title: "NBA — additional Python functions — ESPN"
sidebar_label: "ESPN"
sidebar_position: 2
description: "NBA — additional Python functions — ESPN — function reference in sdv-py, the SportsDataverse Python package."
---
# NBA — additional Python functions — ESPN

### espn_nba_calendar {#espn_nba_calendar}

`espn_nba_calendar(season: 'int | None' = None, ondays: 'bool | None' = None, return_as_pandas: 'bool' = False, **kwargs: 'object') -> 'pl.DataFrame | _pd.DataFrame'`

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

`espn_nba_game_all(game_id: 'int', return_as_pandas: 'bool' = False, **kwargs: 'object') -> 'dict[str, pl.DataFrame | pd.DataFrame]'`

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

`espn_nba_game_rosters(game_id: 'int', raw: 'bool' = False, return_as_pandas: 'bool' = False, **kwargs: 'object') -> 'pl.DataFrame | pd.DataFrame | dict'`

espn_nba_game_rosters() - Pull the game by id.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int` |  | Unique game_id, can be obtained from espn_nba_schedule(). |
| `raw` | `bool` | `False` | If True, returns the Core v2 competitors payload (dict) as ESPN sent it; its roster, team and athlete `$ref` links are not followed. |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe. If False, returns a polars dataframe. |

**Returns**

pl.DataFrame | pd.DataFrame | dict: Raw payload if requested, otherwise game roster data with columns: 'athlete_id', 'athlete_uid', 'athlete_guid', 'athlete_type', 'first_name', 'last_name', 'full_name', 'athlete_display_name', 'short_name', 'weight', 'display_weight', 'height', 'display_height', 'age', 'date_of_birth', 'slug', 'jersey', 'linked', 'active', 'alternate_ids_sdr', 'birth_place_city', 'birth_place_state', 'birth_place_country', 'headshot_href', 'headshot_alt', 'experience_years', 'experience_display_value', 'experience_abbreviation', 'status_id', 'status_name', 'status_type', 'status_abbreviation', 'hand_type', 'hand_abbreviation', 'hand_display_value', 'draft_display_text', 'draft_round', 'draft_year', 'draft_selection', 'player_id', 'starter', 'valid', 'did_not_play', 'display_name', 'ejected', 'athlete_href', 'position_href', 'statistics_href', 'team_id', 'team_guid', 'team_uid', 'team_slug', 'team_location', 'team_name', 'team_abbreviation', 'team_display_name', 'team_short_display_name', 'team_color', 'team_alternate_color', 'is_active', 'is_all_star', 'logo_href', 'logo_dark_href', 'game_id' plus the athlete's `position_id`, `position_name`, `position_display_name`, `position_abbreviation` and `position_leaf`. Leaf positions can also include `position_parent_href`. With `raw=True`, the competitors payload (dict).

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
| `alternate_ids_sdr` | String | Alternate athlete identifier that ESPN carries under the athlete resource's alternateIds as the "sdr" key, stored as a string. |
| `birth_place_city` | String | Birth place city. |
| `birth_place_country` | String | Birth place country. |
| `headshot_href` | String | Headshot image URL. |
| `headshot_alt` | String | Alternative-text label for the headshot. |
| `contracts_href` | String | ESPN API hyperlink reference URL for the full list of the player's historical contract records. |
| `experience_years` | Int64 | Experience years. |
| `contract_href` | String | ESPN API hyperlink reference URL for the player's full contract resource. |
| `contract_bird_status` | Int64 | Contract bird status. |
| `contract_base_year_compensation_active` | Boolean | Contract base year compensation active. |
| `contract_poison_pill_provision_active` | Boolean | Whether the poison-pill provision of the player's contract is active, per ESPN. |
| `contract_incoming_trade_value` | Int64 | Contract incoming trade value. |
| `contract_outgoing_trade_value` | Int64 | Contract outgoing trade value. |
| `contract_minimum_salary_exception` | Boolean | Contract minimum salary exception. |
| `contract_option_type` | Int64 | Contract option type. |
| `contract_salary` | Int64 | Contract salary. |
| `contract_salary_remaining` | Int64 | Contract salary remaining. |
| `contract_years_remaining` | Int64 | Contract years remaining. |
| `contract_season_href` | String | ESPN API hyperlink reference URL for the specific season-level contract detail resource. |
| `contract_team_href` | String | ESPN API hyperlink reference URL for the team associated with the player's contract. |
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
| `draft_team_href` | String | ESPN API hyperlink reference URL for the team that originally drafted this player. |
| `draft_pick_href` | String | ESPN API hyperlink reference URL for the draft-pick record associated with this player. |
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
| `college_athlete_href` | String | ESPN API hyperlink reference URL for the athlete's college profile resource. |
| `hand_type` | String | Hand type. |
| `hand_abbreviation` | String | Hand abbreviation. |
| `hand_display_value` | String | Hand display value. |
| `starter` | Boolean | TRUE if the player was in the starting lineup; FALSE otherwise. |
| `jersey_right` | String | Jersey number listed for the player on the game roster entry, alongside `jersey` from the athlete record. |
| `valid` | Boolean | Valid. |
| `did_not_play` | Boolean | TRUE if the player did not appear in the game. |
| `display_name` | String | Display name. |
| `reason` | String | Reason. |
| `ejected` | Boolean | TRUE if the player was ejected from the game. |
| `athlete_href` | String | URL of the ESPN Core v2 athlete resource that the roster entry links to. |
| `position_href` | String | ESPN core API URL for the player's position resource. |
| `statistics_href` | String | ESPN core API URL for the player's statistics from the game. |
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

`espn_nba_pbp(game_id: 'int', raw: 'bool' = False, return_parsed: 'bool' = True, return_as_pandas: 'bool' = False, order_repairs: 'bool' = False, v3_placement: 'bool' = False, **kwargs: 'object') -> 'pl.DataFrame | pd.DataFrame | dict[str, _Any]'`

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
| `v3_placement` | `bool` | `False` | If True, place the rows inside each clock tick by the stats.nba.com v3 event order (`~sportsdataverse.basketball.espn_v3_placement.place_espn_by_v3`; see `helper_nba_play_by_play`), falling back to R1 / R2. Reads the season's v3 release and schedule crosswalk. A game whose ESPN scores are kept or patched (`score_source` `"espn"` / `"patched"`) stays in array order even where placement or a repair would move a row (`order_source` `"espn_array+scores_kept"`). Default False. |

**Returns**

One row per play, columns (in order) and dtypes as the release (`load_nba_pbp`), the labeled actor roles (`{role}_player_id` / `{role}_player_name` for the shooter, assist, block, steal, turnover, foul, rebound, sub in / out and jump-ball winner / loser / recoverer) and `shot_distance` (feet) among them, then any column the release lacks; a pandas frame with `return_as_pandas=True`. Zero rows, with every column of the release, when ESPN has 10 or fewer plays for the game (hoopR returns NULL), or marks it `playByPlaySource == "none"` and its plays do not reach the final score. With `order_repairs=True`, the rows in the repaired order, with `order_index` (Int64), `order_repair` and `order_source` (String) where the release has them (a zero-row frame always has them). With `v3_placement=True`, the rows in the placed order, with those three and `v3_game_id` (String) and `v3_action_number` (Int64) after `score_source`. With `return_parsed=False`, a dictionary of game data with keys - "gameId", "plays", "winprobability", "boxscore", "header", "broadcasts", "videos", "playByPlaySource", "standings", "leaders", "seasonseries", "timeouts", "pickcenter", "againstTheSpread", "odds", "predictor", "espnWP", "gameInfo", "season".

| col_name | type | description |
|---|---|---|
| `game_play_number` | Int32 | ESPN's play number within the game, starting at 1. Some plays are numbered out of step with the score. Season files carry the corrected order in order_index and in their row order: sort by order_index when the column is there, else by game_play_number. |
| `id` | Int64 | Id. |
| `play_id` | Int64 | ESPN play id, the same value as id as an Int64, under the name the game-story and win-probability frames use; sdv-py adds it at load when the release does not ship it. |
| `sequence_number` | Int32 | ESPN's sequence number for the play. Don't sort by it: in most games some plays would move out of time order. Season files carry the corrected order in order_index; without that column, use game_play_number. |
| `type_id` | Int32 | Type identifier (numeric). |
| `type_text` | String | Display text for the type field. |
| `text` | String | Text description of the play / record. |
| `away_score` | Int32 | Away team's score after the play. Rebuilt from the scoring plays in feed order when that reaches the official final (score_source 'rebuilt', or 'patched' where points the feed is missing were filled in from ESPN's scores), otherwise ESPN's per-play value (score_source 'espn'). Seasons published before the repair carry ESPN's per-play value. |
| `home_score` | Int32 | Home team's score after the play. Rebuilt from the scoring plays in feed order when that reaches the official final (score_source 'rebuilt', or 'patched' where points the feed is missing were filled in from ESPN's scores), otherwise ESPN's per-play value (score_source 'espn'). Seasons published before the repair carry ESPN's per-play value. |
| `period_number` | Int32 | Numeric period (1-4 for quarters; 5+ for OT). |
| `period_display_value` | String | Period display label (e.g. '1st Quarter', 'OT'). |
| `clock_display_value` | String | Game clock display string (e.g. '8:32'). |
| `scoring_play` | Boolean | TRUE if the play resulted in points scored. |
| `score_value` | Int32 | Point value of the play (2 / 3 / 1). |
| `team_id` | Int32 | Unique team identifier. |
| `athlete_id_1` | Int32 | Primary athlete identifier (e.g. shooter). |
| `athlete_id_2` | Int32 | Secondary athlete identifier (e.g. assister / fouler). |
| `athlete_id_3` | Int32 | ESPN athlete id of the third player named on the play; usually null. |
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
| `home_team_mascot` | String | Nickname of the home team, for example "Blue Devils". |
| `home_team_abbrev` | String | Home team three-letter abbreviation. |
| `home_team_name_alt` | String | Alternate home team name. |
| `away_team_id` | Int32 | Unique identifier for the away team. |
| `away_team_name` | String | Away team name. |
| `away_team_mascot` | String | Nickname of the away team, for example "Tar Heels". |
| `away_team_abbrev` | String | Away team three-letter abbreviation. |
| `away_team_name_alt` | String | Alternate away team name. |
| `game_spread` | Float64 | The home team's line as ESPN gives it (negative = home favored, e.g. -5.5), the negation of home_team_spread. Null when the game has no line. |
| `home_favorite` | Boolean | TRUE when the home team is favored by the line (game_spread < 0, so home_team_spread > 0; a pick'em keeps the stored flag). Null when the game has no line. |
| `game_spread_available` | Boolean | TRUE if a point spread was available. |
| `home_team_spread` | Float64 | The line as the expected home margin (positive = home favored, negative = away favored). Null when the game has no line. |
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
| `lag_half` | Int32 | Half of the previous play. |
| `lead_half` | Int32 | Half of the next play. |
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
| `score_source` | String | Where this game's home_score/away_score come from: 'rebuilt' (summed from the scoring plays and equal to the official final on the last play), 'patched' (the feed is missing scoring plays and ESPN's scores fall somewhere: the same sum plus the missing points, placed where ESPN's scores show them, so it never falls) or 'espn' (ESPN's per-play values, kept for every other game). Absent from seasons published before the repair. Select it by name: it is the play-by-play builder's last column, but a release can carry columns after it. |
| `shooter_player_id` | Int32 | ESPN athlete id of the player who took the shot, field goal or free throw: `athlete_id_1` on a shooting play; null on a make the text credits to no shooter (`team makes ... (X assists)`). The play text decides it where the slot is empty or the row is typed as another event, and only with a player in the game's box score. |
| `shooter_player_name` | String | Box-score display name of `shooter_player_id`; for a player the box score leaves out, the name the play text gives. |
| `assist_player_id` | Int32 | ESPN athlete id of the passer credited with the assist on a made field goal: `athlete_id_2` (the text's `(X assists)` / `Assisted by X.`). The play text decides it where the slot is empty or the row is typed as another event, and only with a player in the game's box score. |
| `assist_player_name` | String | Box-score display name of `assist_player_id`; for a player the box score leaves out, the name the play text gives. |
| `block_player_id` | Int32 | ESPN athlete id of the player who blocked the shot: `athlete_id_2` on a missed NBA / WNBA field goal (`X blocks Y's ...`), `athlete_id_1` on a college `Block Shot` row (`X Block.`). The play text decides it where the slot is empty or the row is typed as another event, and only with a player in the game's box score. |
| `block_player_name` | String | Box-score display name of `block_player_id`; for a player the box score leaves out, the name the play text gives. |
| `steal_player_id` | Int32 | ESPN athlete id of the player credited with the steal: `athlete_id_2` on an NBA / WNBA turnover (`(X steals)`), `athlete_id_1` on a college `Steal` row (`X Steal.`) and on an older turnover that lists the stealer first. The play text decides it where the slot is empty or the row is typed as another event, and only with a player in the game's box score. |
| `steal_player_name` | String | Box-score display name of `steal_player_id`; for a player the box score leaves out, the name the play text gives. |
| `turnover_player_id` | Int32 | ESPN athlete id of the player charged with the turnover: `athlete_id_1` on a turnover play (`athlete_id_2` when an older play lists the stealer first). The play text decides it where the slot is empty or the row is typed as another event, and only with a player in the game's box score. |
| `turnover_player_name` | String | Box-score display name of `turnover_player_id`; for a player the box score leaves out, the name the play text gives. |
| `foul_player_id` | Int32 | ESPN athlete id of the player charged with the foul (personal, shooting, offensive, loose ball, blocking, take, technical, flagrant): `athlete_id_1` on a foul play (`X personal foul` / `Foul on X.`); ESPN does not name the player fouled. The play text decides it where the slot is empty or the row is typed as another event, and only with a player in the game's box score. |
| `foul_player_name` | String | Box-score display name of `foul_player_id`; for a player the box score leaves out, the name the play text gives. |
| `rebound_player_id` | Int32 | ESPN athlete id of the rebounder: `athlete_id_1` on an offensive or defensive rebound; null on a team rebound. The play text decides it where the slot is empty or the row is typed as another event, and only with a player in the game's box score. |
| `rebound_player_name` | String | Box-score display name of `rebound_player_id`; for a player the box score leaves out, the name the play text gives. |
| `sub_in_player_id` | Int32 | ESPN athlete id of the player entering the game: `athlete_id_1` on an NBA / WNBA substitution (`X enters the game for Y`); the player of a college `X subbing in for TEAM` row. The play text decides it where the slot is empty or the row is typed as another event, and only with a player in the game's box score. |
| `sub_in_player_name` | String | Box-score display name of `sub_in_player_id`; for a player the box score leaves out, the name the play text gives. |
| `sub_out_player_id` | Int32 | ESPN athlete id of the player leaving the game: `athlete_id_2` on an NBA / WNBA substitution; the player of a college `X subbing out for TEAM` row. The play text decides it where the slot is empty or the row is typed as another event, and only with a player in the game's box score. |
| `sub_out_player_name` | String | Box-score display name of `sub_out_player_id`; for a player the box score leaves out, the name the play text gives. |
| `jump_ball_winner_player_id` | Int32 | ESPN athlete id of the jumper who won the jump ball: on an NBA / WNBA jump ball (`A vs. B (C gains possession)`), the jumper (`athlete_id_1` or `athlete_id_2`) on the box-score team of the recoverer C, null when no player gains possession; the player of a college `Jump Ball won by TEAM` row. The play text decides it where the slot is empty or the row is typed as another event, and only with a player in the game's box score. |
| `jump_ball_winner_player_name` | String | Box-score display name of `jump_ball_winner_player_id`. |
| `jump_ball_loser_player_id` | Int32 | ESPN athlete id of the jumper who lost the jump ball: on an NBA / WNBA jump ball, the other jumper (not on the recoverer's team), null when no player gains possession; the player of a college `Jump Ball lost by TEAM` row. The play text decides it where the slot is empty or the row is typed as another event, and only with a player in the game's box score. |
| `jump_ball_loser_player_name` | String | Box-score display name of `jump_ball_loser_player_id`. |
| `jump_ball_recoverer_player_id` | Int32 | ESPN athlete id of the player who gained possession off the jump ball (the winner's teammate): `athlete_id_3` (`(C gains possession)`); NBA / WNBA only. The play text decides it where the slot is empty or the row is typed as another event, and only with a player in the game's box score. |
| `jump_ball_recoverer_player_name` | String | Box-score display name of `jump_ball_recoverer_player_id`; for a player the box score leaves out, the name the play text gives. |
| `shot_distance` | Float64 | Field-goal distance in feet: the play text's `N-foot`, else the distance from the hoop by ESPN's shot coordinates, truncated to whole feet (within a foot of the text where both exist); null on free throws, non-shots and unlocated shots. |
| `is_field_goal` | Boolean | True on a field-goal attempt: a play ESPN marks `shooting_play` that is not a free throw. False otherwise. The play text decides first; this rule applies when the text names no event. |
| `is_made_shot` | Boolean | True on a made field goal (a field-goal attempt ESPN marks `scoring_play`); False otherwise, free throws included. When the play text names the shot, its makes or made decides instead. |
| `is_missed_shot` | Boolean | True on a missed field goal (a field-goal attempt that is not a `scoring_play`); False otherwise, free throws included. When the play text names the shot, its makes or made decides instead. |
| `is_free_throw` | Boolean | True on a free-throw attempt (`type_text` names a free throw); False otherwise. The play text decides first; this rule applies when the text names no event. |
| `is_rebound` | Boolean | True on a rebound row (`type_text` contains rebound: offensive, defensive, team or dead-ball); False otherwise. The play text decides first; this rule applies when the text names no event. |
| `is_turnover` | Boolean | True on a turnover row (`type_text` names a turnover, or `Traveling`), but not an older WBB steal row typed `Lost Ball Turnover` (text `X Steal.`) and not the foul half of a pre-2014 `Foul Turnover` row; False otherwise. The play text decides first; this rule applies when the text names no event. |
| `is_foul` | Boolean | True on a committed foul: `type_text` names a foul, charge, technical, flagrant, take or blocking foul, and the row is no free throw, turnover or blocked-shot row (a pre-2014 `Foul Turnover` row is the foul when its text reads as one, `Foul on X`); False otherwise. The play text decides first; this rule applies when the text names no event. |
| `is_substitution` | Boolean | True on a substitution row; False otherwise. |
| `is_jump_ball` | Boolean | True on a jump-ball row (`type_text` `Jump Ball`), not a jump-ball violation; False otherwise. |
| `is_timeout` | Boolean | True on a timeout row (`type_text` names a timeout, official and TV timeouts included) that is no turnover; False otherwise. |
| `is_steal` | Boolean | True on a steal: a college row whose text reads `X Steal.`, whatever its type (older WBB types it `Lost Ball Turnover`), a `Steal` row whose text names no other play, or an NBA / WNBA turnover whose text names the stealer (`X steals`, `Stolen by X`, `Y lost ball turnover X`). False otherwise. |
| `is_block` | Boolean | True on a block: a college row whose text reads `X Block.`, whatever its type (WBB 2010-13 types it `PersonalBlock`), a `Block Shot` row whose text names no other play, or an NBA / WNBA field-goal attempt whose text names the blocker (`X blocks`, `Blocked by X`). False otherwise. |
| `shot_family` | String | Family of the field-goal attempt, read from `type_text` and `text` (the shooter's name and the assist clause cut), first match wins: heave, dunk, tip, hook, layup (a finger roll too), else jump_shot; a tip dunk is a dunk with is_tip. Null off field goals. |
| `is_driving` | Boolean | True when the field-goal attempt's `type_text` or text says driving (`Driving Layup Shot`); False otherwise, and off field goals. |
| `is_pullup` | Boolean | True when the field-goal attempt's `type_text` or text says pull-up (`Pullup Jump Shot`); False otherwise, and off field goals. |
| `is_step_back` | Boolean | True when the field-goal attempt's `type_text` or text says step-back (`Step Back Jump Shot`); False otherwise, and off field goals. |
| `is_floater` | Boolean | True when the field-goal attempt's `type_text` or text says floater (`Floating Jump Shot`); False otherwise, and off field goals. |
| `is_turnaround` | Boolean | True when the field-goal attempt's `type_text` or text says turnaround (`Turnaround Jump Shot`); False otherwise, and off field goals. |
| `is_fadeaway` | Boolean | True when the field-goal attempt's `type_text` or text says fadeaway (`Fade Away Jump Shot`); False otherwise, and off field goals. |
| `is_running` | Boolean | True when the field-goal attempt's `type_text` or text says running (`Running Layup Shot`); False otherwise, and off field goals. |
| `is_cutting` | Boolean | True when the field-goal attempt's `type_text` or text says cutting (`Cutting Dunk Shot`); False otherwise, and off field goals. |
| `is_alley_oop` | Boolean | True when the field-goal attempt's `type_text` or text says alley-oop (`Alley Oop Dunk Shot`); False otherwise, and off field goals. |
| `is_putback_type` | Boolean | True when the field-goal attempt's `type_text` or text says putback (`Putback Layup Shot`; the shot's type, not is_putback's timing); False otherwise, and off field goals. |
| `is_tip` | Boolean | True when the field-goal attempt's `type_text` or text says tip (tip, tip-in, tipped) (`Tip Dunk Shot`, college `TipShot`); False otherwise, and off field goals. |
| `is_bank` | Boolean | True when the field-goal attempt's `type_text` or text says bank (`Driving Floating Bank Jump Shot`); False otherwise, and off field goals. |
| `is_reverse` | Boolean | True when the field-goal attempt's `type_text` or text says reverse (`Reverse Layup Shot`); False otherwise, and off field goals. |
| `is_finger_roll` | Boolean | True when the field-goal attempt's `type_text` or text says finger roll (`Finger Roll Layup Shot`); False otherwise, and off field goals. |
| `is_assisted` | Boolean | True on a made field goal whose text credits an assist (`X assists`, `Assisted by X`); False otherwise. |
| `is_blocked` | Boolean | True on a missed field goal that was blocked: its text names the blocker (NBA / WNBA), or a college block row follows it in the game's play order (the next row, or the row after a rebound when the block is at the shot's clock, as ESPN sometimes orders shot, rebound, block). False otherwise. |
| `ft_number` | Int32 | Attempt number of a free throw, the N of its `N of M`, Int32; null off free throws and on a free throw that names none (a technical). |
| `ft_attempts` | Int32 | Free throws in the trip, the M of `N of M`, Int32; null where ft_number is. |
| `ft_kind` | String | Kind of free throw: technical or flagrant when its type or text says so, else regular; null off free throws. |
| `foul_class` | String | Canonical class of a committed foul from `type_text` and `text`, first match wins: double_technical, defensive_three_seconds, flagrant_2, flagrant_1, transition_take, take, shooting_block, blocking, technical (flopping, hanging and bench technicals included), shooting, charge, offensive, loose_ball, away_from_play, clear_path, double_personal, inbound or personal; null off fouls. A college foul (`PersonalFoul`, `Foul on X.`) names no class, so the possession context infers one: offensive when the fouler turns the ball over at its clock, shooting when the other team's regular free throws follow within 5 seconds and its field-goal attempt at that clock came first or the fouling team is short of the bonus, else personal. |
| `is_shooting_foul` | Boolean | True on a shooting foul (foul_class shooting or shooting_block, an inferred college class included); False on other fouls and off fouls. |
| `is_offensive_foul` | Boolean | True on an offensive foul or charge (an inferred college class included); False on other fouls and off fouls. |
| `is_flagrant` | Boolean | True on a flagrant 1 or 2 foul; False on other fouls and off fouls; null on a college foul whose text names no class. |
| `is_technical` | Boolean | True on a technical foul (technical, double technical or defensive three seconds); False on other fouls and off fouls; null on a college foul whose text names no class. |
| `is_take_foul` | Boolean | True on a take or transition-take foul; False on other fouls and off fouls; null on a college foul whose text names no class. |
| `is_looseball_foul` | Boolean | True on a loose-ball foul; False on other fouls and off fouls; null on a college foul whose text names no class. |
| `turnover_type_std` | String | Canonical turnover type, read from the text first, then from `type_text` (not the college catch-all `Lost Ball Turnover`): offensive_goaltending, out_of_bounds_bad_pass, out_of_bounds_lost_ball, out_of_bounds_step, bad_pass, lost_ball, offensive_foul, shot_clock, traveling, backcourt, three_seconds, five_seconds, eight_seconds, ten_seconds, palming, double_dribble, discontinued_dribble, kicked_ball, inbound, lane_violation, jump_ball_violation, illegal_assist, illegal_screen, basket_from_below, too_many_players, excess_timeout, out_of_bounds or isolation; unspecified when neither names one; null off turnovers. |
| `is_live_ball_turnover` | Boolean | True on a turnover the other team stole: its text names the stealer. False otherwise. |
| `is_team_turnover` | Boolean | True on a turnover charged to the team: no athlete_id_1, nor a player in rebound_player_name or turnover_player_name, in a game whose plays name athletes, o, or a player id ESPN uses for the team, or text that starts `Team`; False otherwise. |
| `violation_type` | String | Violation kind, from the text first, then from `type_text`: kicked_ball, delay_of_game, defensive_goaltending, illegal_defense, jump_ball, lane, double_lane or no_violation; null on any other row, a violation scored as a turnover included. |
| `timeout_type` | String | Timeout kind: official (an official or TV timeout), short, or full (full or regular); null off timeouts and on a timeout that names no kind. |
| `challenge_outcome` | String | Ruling on a challenge or review row: overturned, stands (upheld) or supported, read from the text first (ESPN's college challenge types are swapped), then the type; null off those rows and on a review that names no ruling. |
| `is_ref_review` | Boolean | True on a referee-initiated review (`ref-initiated` in the type or text); False otherwise. |
| `challenge_timeout_retained` | Boolean | On a challenge or review row, True when the text says the team retains its timeout and False when it names the timeout otherwise; null when the text names no timeout. False off those rows. |
| `is_offensive_rebound` | Boolean | True on a rebound whose type or text says offensive; False otherwise. ESPN's `Deadball Team Rebound` never says offensive, so it is False there. |
| `is_deadball_rebound` | Boolean | True on a rebound whose type or text says dead ball; False otherwise. |
| `is_team_play` | Boolean | True on a rebound or turnover credited to the team (no athlete_id_1, nor a player in rebound_player_name or turnover_player_name, in a game whose plays name athletes, or a player id ESPN uses for the team), or a rebound, turnover, field goal or free throw whose text says team (`team rebound`, a text starting `Team`); False otherwise. |
| `shot_value` | Int32 | 2 or 3 on a field-goal attempt, made or missed: from the text ("three point"), else `type_text`, `points_attempted`, a make's `score_value`, or 2 for a layup, dunk, hook or tip. Null when none of them gives a value: a miss reading only "24-foot jumper" (older NBA and WNBA) and a few makes. |
| `possession_number` | Int64 | The play's possession, 1-based within the game, Int64: a field-goal attempt, a free throw that is not a technical, a turnover or a rebound names the offense, and a possession runs until such a play is the other team's or the period ends. Null on a play before its period's first play that names an offense. |
| `offense_team_id` | Int32 | ESPN team id of the possession's offense, Int32; null where possession_number is. |
| `possession_start_type` | String | How the row's possession began: period_start for a period's first possession; otherwise the last hand-over since the previous possession began: after_made_fg, after_made_ft (not a technical or flagrant free throw, after which the ball stays), after_live_ball_turnover, after_dead_ball_turnover, after_jump_ball, or after_def_rebound for a missed shot or free throw that a player's rebound won (ESPN keys that rebound on the new possession); after_other_dead_ball when a team rebound won the miss (out of bounds, an inbound) or no hand-over came, unless a held ball opens the possession at the team rebound's clock (a tie-up on the rebound) or after no hand-over (after_jump_ball). Null on a row in no possession. |
| `is_ato` | Boolean | True on every row of a possession that begins after a team timeout (not an official one) called between the hand-over (or the possession's first-row rebound, or a held ball that opens it as after_jump_ball) and its first field-goal attempt, free throw or turnover; False otherwise; null on a row in no possession. |
| `seconds_into_possession` | Float64 | Period-clock seconds since the possession began, Float64: since the hand-over, the period's start for period_start (12:00 for an NBA quarter, 10:00 for a WNBA or women's college quarter, 20:00 for a half, 5:00 for an overtime), the rebound when the possession's first row is a rebound that won a miss, or the held ball that opens an after_jump_ball possession; never negative. Null on a row in no possession. |
| `is_putback` | Boolean | True on an unassisted field-goal attempt whose previous attempt, rebound, free throw, timeout, held ball or foul (other than one at the shot's own clock) is a player's live (not dead-ball) offensive rebound in the same possession at most 3 seconds earlier (a dead ball since means an inbound came first); False otherwise. |
| `is_and_one` | Boolean | True on a made field goal with a foul by the other team at its clock whose team then shoots the next free throw alone and regular (1 of 1) within 5 seconds, or listed that lone free throw just before the make at the same clock; False when that free throw is a technical or flagrant one, and on other rows; null where the next free throw names no n of m (older ESPN college finals: `missed Free Throw.`). |
| `ft_trip_id` | Int32 | On free-throw rows, the trip, numbered 1, 2, ... in the game by its first row, Int32: a run of one team's free throws, each within 5 seconds of the last, in which the j-th 1 of m, 2 of m, ... of one kind and length make trip j (so rows out of order, two trips run together or a technical keyed inside a trip read right). Null off free throws. |
| `ft_trip_kind` | String | The trip's kind, on its free-throw rows: technical or flagrant (the free throw, or the last foul within 5 seconds, says so), and_one, away_from_play, shooting (the other team's foul at that clock, or the last one within 5 seconds, is a shooting foul) or bonus (a classed non-shooting foul); null off free throws and when no foul tells the kind. |
| `is_end_period_heave` | Boolean | True on a field-goal attempt with 4 seconds or less left in the period that is typed a heave or comes from 40 feet or more (shot_distance); False on other attempts and off field goals; null on an attempt with no period clock. |
| `is_clutch` | Boolean | True in the last 5:00 of regulation's last period (the fourth quarter, or the second half of a halves game) or of an overtime, with the score within 5 points before the play; False otherwise. |
| `team_fouls_period` | Int32 | On a foul row, the fouling team's counted fouls in the foul period so far, this one included, Int32. A pro (NBA, WNBA) foul period is the period, and every foul counts but an offensive foul, a charge, a technical or a defensive three seconds; a college one is the half (the quarter in a quarters game, and an overtime continues the last regulation period's count), and every foul counts but a technical (ESPN names no technical's class). A technical row reads the count so far. Null off fouls and in a game whose first period has no clock. |
| `in_penalty` | Boolean | On a foul row, True when team_fouls_period has reached the penalty: a pro team's fifth foul of a quarter, fourth of an overtime, or second in the period's last two minutes; a college team's seventh of a half (the one-and-one; the tenth is the double bonus) or fifth of a quarter. A pro game in halves (the WNBA through 2005) applies the pro rule per half, with no fourth-foul rule in overtime. Null off fouls and on a foul with no clock. |
| `is_foul_to_give` | Boolean | True on a non-shooting defensive foul (personal, take, loose ball, blocking or inbound; never a transition take or clear-path foul, which give free throws and the ball at any count) that leaves the fouling team short of the penalty, with a shot clock (24 seconds) or less left in the period; False otherwise. Null on a row with no clock. |
| `is_intentional_foul` | Boolean | True on a non-shooting defensive foul by the trailing team, down 1 to 10 points before the play, in the last 60 seconds of regulation's last period or of an overtime (the foul to stop the clock, not the officials' intentional-foul call); False otherwise. Null on a row with no clock and in a game where no made shot moves the home score (a truncated frame). |
| `two_for_one` | String | Pro quarters games only, on every row of the possession: the 2-for-1 choice when the change clock (the previous possession's last row in the period; a period's first possession, its own first row) falls in (33, 46] seconds: went when the first field-goal attempt leaves at least 27 seconds, held when not and the possession ends with 24 or fewer left, other otherwise. Null outside the window, on a row in no possession, and in college and halves games. |
| `is_transition` | Boolean | On every row of the possession: True when it starts after a made field goal or free throw, a defensive rebound or a live-ball turnover, has no team timeout before its first shot (is_ato), and gets that first field-goal attempt within 8 seconds (pro) or 10 (college) of the previous possession's last play (a substitution, timeout, foul or technical free throw logged after it does not count), or of its last row when the possession opens on the defensive rebound; False otherwise; null on a row in no possession. |
| `is_garbage_time` | Boolean | On every row of the possession: True when some row of it, in regulation's last period, has a margin of 25 or more with 10:00 or less left, 20 with 5:00, or 15 with 2:00 (bigballR's bands), or comes in an overtime with a margin of 15 or more. ESPN names no on-floor players, so bigballR's starters clause is not applied. False otherwise; null on a row in no possession. |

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

`espn_nba_player_box(game_id: 'int', return_as_pandas: 'bool' = False, **kwargs: 'object') -> 'pl.DataFrame | pd.DataFrame'`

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

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | Unique game identifier. |
| `season` | Int64 | Season year. |
| `season_type` | Int64 | Season type (1=pre-season, 2=regular season, 3=postseason, 4=off-season for ESPN; or string label for WNBA Stats). |
| `game_date` | Date | Game date (YYYY-MM-DD). |
| `game_date_time` | Datetime | Game start date/time (ISO 8601). |
| `athlete_id` | Int64 | Unique athlete identifier (ESPN). |
| `athlete_display_name` | String | Athlete display name (full). |
| `team_id` | Int64 | Unique team identifier. |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
| `team_location` | String | Team city or location string. |
| `team_short_display_name` | String | Short team display name (e.g. 'Aces'). |
| `minutes` | Float64 | Minutes played, formatted MM:SS (V3 PT-duration parsed) or decimal minutes (V2). |
| `field_goals_made` | Int64 | Field goals made (2-pt + 3-pt). |
| `field_goals_attempted` | Int64 | Field goal attempts (2-pt + 3-pt). |
| `three_point_field_goals_made` | Int64 | Three-point field goals made. |
| `three_point_field_goals_attempted` | Int64 | Three-point field goal attempts. |
| `free_throws_made` | Int64 | Free throws made. |
| `free_throws_attempted` | Int64 | Free throw attempts. |
| `offensive_rebounds` | Int64 | Offensive rebounds. |
| `defensive_rebounds` | Int64 | Defensive rebounds. |
| `rebounds` | Int64 | Total rebounds. |
| `assists` | Int64 | Total assists. |
| `steals` | Int64 | Total steals. |
| `blocks` | Int64 | Total blocks. |
| `turnovers` | Int64 | Total turnovers. |
| `fouls` | Int64 | Personal fouls. |
| `plus_minus` | String | Plus/minus point differential while on court. |
| `points` | Int64 | Points scored. |
| `starter` | Boolean | TRUE if the player was in the starting lineup; FALSE otherwise. |
| `ejected` | Boolean | TRUE if the player was ejected from the game. |
| `did_not_play` | Boolean | TRUE if the player did not appear in the game. |
| `reason` | String | Reason. |
| `active` | Boolean | TRUE if the row represents an active record (player / team / season). |
| `athlete_jersey` | String | Athlete jersey number. |
| `athlete_short_name` | String | Athlete short display name. |
| `athlete_headshot_href` | String | Athlete headshot image URL. |
| `athlete_position_name` | String | Athlete position ('Guard', 'Forward', 'Center'). |
| `athlete_position_abbreviation` | String | Athlete position abbreviation (G / F / C). |
| `team_display_name` | String | Full team display name. |
| `team_uid` | String | ESPN universal team identifier (UID format 's:40~l:...~t:...'). |
| `team_slug` | String | URL-safe team identifier (e.g. 'lasvegas-aces' / 'aces'). |
| `team_logo` | String | Team logo image URL. |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `team_color` | String | Team primary color (hex without leading '#'). |
| `team_alternate_color` | String | Team alternate color (hex without leading '#'). |
| `home_away` | String | Game venue label ('home' or 'away'). |
| `team_winner` | Boolean | TRUE if the team won this game. |
| `team_score` | Int64 | Team's score / final score. |
| `opponent_team_id` | Int64 | Unique identifier for the opponent team. |
| `opponent_team_name` | String | Opponent team display name. |
| `opponent_team_location` | String | Opponent team city / location. |
| `opponent_team_display_name` | String | Opponent team full display name. |
| `opponent_team_abbreviation` | String | Opponent team abbreviation. |
| `opponent_team_logo` | String | Opponent team logo URL. |
| `opponent_team_color` | String | Opponent team primary color (hex). |
| `opponent_team_alternate_color` | String | Opponent team alternate color (hex). |
| `opponent_team_score` | Int64 | Opponent team's score. |

**Example**

```python
from sportsdataverse.nba import espn_nba_player_box
player_box = espn_nba_player_box(game_id=401585183)
print(player_box.shape)

# Pipeline next step (one line)

player_box.filter(pl.col("did_not_play") == False).select("athlete_display_name", "points")
```

### espn_nba_team_box {#espn_nba_team_box}

`espn_nba_team_box(game_id: 'int', return_as_pandas: 'bool' = False, **kwargs: 'object') -> 'pl.DataFrame | pd.DataFrame'`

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

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | Unique game identifier. |
| `season` | Int64 | Season year. |
| `season_type` | Int64 | Season type (1=pre-season, 2=regular season, 3=postseason, 4=off-season for ESPN; or string label for WNBA Stats). |
| `game_date` | Date | Game date (YYYY-MM-DD). |
| `game_date_time` | Datetime | Game start date/time (ISO 8601). |
| `team_id` | Int64 | Unique team identifier. |
| `team_uid` | String | ESPN universal team identifier (UID format 's:40~l:...~t:...'). |
| `team_slug` | String | URL-safe team identifier (e.g. 'lasvegas-aces' / 'aces'). |
| `team_location` | String | Team city or location string. |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `team_display_name` | String | Full team display name. |
| `team_short_display_name` | String | Short team display name (e.g. 'Aces'). |
| `team_color` | String | Team primary color (hex without leading '#'). |
| `team_alternate_color` | String | Team alternate color (hex without leading '#'). |
| `team_logo` | String | Team logo image URL. |
| `team_home_away` | String | Team home away. |
| `team_score` | Int64 | Team's score / final score. |
| `team_winner` | Boolean | TRUE if the team won this game. |
| `assists` | Int64 | Total assists. |
| `blocks` | Int64 | Total blocks. |
| `defensive_rebounds` | Int64 | Defensive rebounds. |
| `fast_break_points` | String | Fast-break points scored. |
| `field_goal_pct` | Float64 | Field goal percentage (0-1). |
| `field_goals_made` | Int64 | Field goals made (2-pt + 3-pt). |
| `field_goals_attempted` | Int64 | Field goal attempts (2-pt + 3-pt). |
| `flagrant_fouls` | Int64 | Total flagrant fouls. |
| `fouls` | Int64 | Personal fouls. |
| `free_throw_pct` | Float64 | Free throw percentage (0-1). |
| `free_throws_made` | Int64 | Free throws made. |
| `free_throws_attempted` | Int64 | Free throw attempts. |
| `largest_lead` | String | Largest lead during the game. |
| `lead_changes` | String | Lead changes. |
| `lead_percentage` | String | Percentage of game time this team held the lead. |
| `offensive_rebounds` | Int64 | Offensive rebounds. |
| `points_in_paint` | String | Points scored in the paint. |
| `steals` | Int64 | Total steals. |
| `team_turnovers` | Int64 | Team turnovers (turnovers credited to the team rather than a player). |
| `technical_fouls` | Int64 | Total technical fouls. |
| `three_point_field_goal_pct` | Float64 | Three-point field goal percentage (0-1). |
| `three_point_field_goals_made` | Int64 | Three-point field goals made. |
| `three_point_field_goals_attempted` | Int64 | Three-point field goal attempts. |
| `total_rebounds` | Int64 | Total rebounds. |
| `total_technical_fouls` | Int64 | Total technical fouls (player + team). |
| `total_turnovers` | Int64 | Total turnovers (player + team). |
| `turnover_points` | String | Turnover points. |
| `turnovers` | Int64 | Total turnovers. |
| `opponent_team_id` | Int64 | Unique identifier for the opponent team. |
| `opponent_team_uid` | String | Opponent team uid. |
| `opponent_team_slug` | String | Opponent team slug. |
| `opponent_team_location` | String | Opponent team city / location. |
| `opponent_team_name` | String | Opponent team display name. |
| `opponent_team_abbreviation` | String | Opponent team abbreviation. |
| `opponent_team_display_name` | String | Opponent team full display name. |
| `opponent_team_short_display_name` | String | Opponent team short display name. |
| `opponent_team_color` | String | Opponent team primary color (hex). |
| `opponent_team_alternate_color` | String | Opponent team alternate color (hex). |
| `opponent_team_logo` | String | Opponent team logo URL. |
| `opponent_team_score` | Int64 | Opponent team's score. |

**Example**

```python
from sportsdataverse.nba import espn_nba_team_box
team_box = espn_nba_team_box(game_id=401585183)
print(team_box.shape)

# Pipeline next step (one line)

team_box.select("team_display_name", "team_score", "team_winner")
```

### scoreboard_event_parsing {#scoreboard_event_parsing}

`scoreboard_event_parsing(event: 'dict[str, _Any]') -> 'dict[str, _Any]'`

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
