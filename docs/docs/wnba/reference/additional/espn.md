---
title: "WNBA — additional Python functions — ESPN: wnba"
sidebar_label: "ESPN: wnba"
sidebar_position: 1
description: "WNBA — additional Python functions — ESPN: wnba — function reference in sdv-py, the SportsDataverse Python package."
---
# WNBA — additional Python functions — ESPN: wnba

### espn_wnba_calendar {#espn_wnba_calendar}

`espn_wnba_calendar(season: 'int | None' = None, ondays: 'bool | None' = None, return_as_pandas: 'bool' = False, **kwargs: 'object') -> 'pl.DataFrame | _pd.DataFrame'`

espn_wnba_calendar - look up the WNBA calendar for a given season

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int` | `None` | Used to define different seasons. 2002 is the earliest available season. |
| `ondays` | `boolean` | `None` | Used to return dates for calendar ondays |
| `return_as_pandas` | `bool` | `False` |  |

**Returns**

Polars dataframe containing calendar dates for the requested season.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season identifier (4-digit year or 'YYYY-YY' string). |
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
from sportsdataverse.wnba import espn_wnba_calendar
cal = espn_wnba_calendar(season=2024)
print(cal.shape)
cal.head()

# Just the on-days (game-played dates), useful for batch loops

ondays = espn_wnba_calendar(season=2024, ondays=True)
for url in ondays["url"].head(3).to_list():
    print(url)
```

### espn_wnba_draft {#espn_wnba_draft}

`espn_wnba_draft(season: 'int', *, raw: 'bool' = False, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame | dict[str, Any]'`

Pull ESPN WNBA draft picks for a season.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int` |  | Season year (e.g. `2024` for the 2024 WNBA Draft). Forwarded to ESPN as `?season=YYYY`. |
| `raw` | `bool` | `False` | If True, returns the parsed JSON dict before any flattening. |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas DataFrame; otherwise polars. |

**Returns**

Polars (or pandas) DataFrame with one row per draft pick. Documented columns: `season`, `round_number`, `pick_number`, `overall_pick`, `team_id`, `team_abbreviation`, `team_display_name`, `athlete_id`, `athlete_first_name`, `athlete_last_name`, `athlete_full_name`, `athlete_display_name`, `athlete_position_id`, `athlete_position_name`, `athlete_position_abbreviation`, `athlete_height`, `athlete_weight`, `athlete_age`, `athlete_birth_city`, `athlete_birth_state`, `headshot_href`, `school_id`, `school_name`, `school_abbreviation`, `link_web`. `school_name` is the college (`"Oregon"`), not its nickname. ESPN lists a player drafted from outside US college basketball under a country or a club, and that is what `school_name` holds for them. Fields ESPN does not ship on the draft response (e.g. first / last name, weight, age, birth location, school id) come back as `None`. `athlete_id` is ESPN's draft-prospect id, not the player id the rest of the WNBA functions use. If `raw=True`, returns the raw response dict.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season identifier (4-digit year or 'YYYY-YY' string). |
| `round_number` | Int64 | Numeric round. |
| `pick_number` | Int64 | Pick number. |
| `overall_pick` | Int64 | Overall pick. |
| `team_id` | Int64 | Unique team identifier. |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `team_display_name` | String | Full team display name. |
| `athlete_id` | Int64 | Unique athlete identifier (ESPN). |
| `athlete_first_name` | String | Drafted player's first name; null when ESPN's draft feed omits it (display_name carries the name). |
| `athlete_last_name` | String | Drafted player's last name; null when ESPN's draft feed omits it. |
| `athlete_full_name` | String | Drafted player's full name; null when ESPN's draft feed omits it. |
| `athlete_display_name` | String | Athlete display name (full). |
| `athlete_position_id` | Int64 | ESPN position id of the drafted player. |
| `athlete_position_name` | String | Athlete position ('Guard', 'Forward', 'Center'). |
| `athlete_position_abbreviation` | String | Athlete position abbreviation (G / F / C). |
| `athlete_height` | String | Drafted player's height as display text, e.g. 6'0". |
| `athlete_weight` | Float64 | Drafted player's weight in pounds; null when ESPN does not list it. |
| `athlete_age` | Int64 | Drafted player's age at the draft; null when ESPN does not list it. |
| `athlete_birth_city` | String | Drafted player's birth city; null when ESPN does not list it. |
| `athlete_birth_state` | String | Drafted player's birth state; null when ESPN does not list it. |
| `headshot_href` | String | Headshot image URL. |
| `school_id` | Int64 | High school / club id. |
| `school_name` | String | Name of the player's school or club before the draft, e.g. Huskies, or a country for an international pick. |
| `school_abbreviation` | String | Abbreviation of that school or club, e.g. CONN or ND. |
| `link_web` | String | Web link / URL. |

**Raises**

| Exception | Description |
|---|---|
| `sportsdataverse.errors.NoDataError` | ESPN returned 404. |
| `requests.exceptions.RequestException` | Other network failures after retries. |

**Example**

```python
from sportsdataverse.wnba import espn_wnba_draft
draft = espn_wnba_draft(season=2024)
print(draft.shape)
draft.select(
    ["overall_pick", "round_number", "team_abbreviation", "athlete_display_name", "school_name"]
).head(12)

# First-round picks only

import polars as pl
draft.filter(pl.col("round_number") == 1).head()

# Pandas round-trip — convenient for joining against your own roster table

draft_pd = espn_wnba_draft(season=2024, return_as_pandas=True)
draft_pd[["overall_pick", "athlete_display_name", "school_name"]].head()
```

### espn_wnba_game_officials {#espn_wnba_game_officials}

`espn_wnba_game_officials(game_id: 'int', season: 'int | None' = None, *, raw: 'bool' = False, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame | dict[str, Any]'`

Pull the officials assigned to a WNBA game.

See `sportsdataverse.wbb.espn_wbb_game_officials` for full
documentation of the column set, the empty-frame fallback when ESPN
ships no officials, and the `raw` / `return_as_pandas` flag
semantics.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int` |  | ESPN WNBA event identifier (e.g. `401620238`, Minnesota at Connecticut, 2024-05-23). |
| `season` | `int \| None` | `None` | Season year (recorded as output column only). |
| `raw` | `bool` | `False` | If True, returns the parsed JSON dict before any flattening. |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas DataFrame; otherwise polars. |

**Returns**

Polars (or pandas) DataFrame with the same columns documented in `sportsdataverse.wbb.espn_wbb_game_officials`. If `raw=True`, returns the raw response dict.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | Unique game identifier. |
| `season` | Int64 | Season as a 4-digit starting year (integer). A 'YYYY-YY' string is not accepted. |
| `official_id` | String | Unique official / referee identifier. |
| `first_name` | String | Player's first name. |
| `last_name` | String | Player's last name. |
| `full_name` | String | Player's full name. |
| `display_name` | String | Display name. |
| `position_id` | String | Unique position identifier. |
| `position_name` | String | Listed roster position ('Guard', 'Forward', 'Center'). |
| `position_display_name` | String | Position display name. |
| `order` | Int64 | Display order within the result set. |

**Raises**

| Exception | Description |
|---|---|
| `sportsdataverse.errors.NoDataError` | ESPN returned 404. |
| `requests.exceptions.RequestException` | Other network failures after retries. |

**Example**

```python
from sportsdataverse.wnba import espn_wnba_game_officials
refs = espn_wnba_game_officials(game_id=401620238, season=2024)
print(refs.shape)
refs.select(["full_name", "position_name", "order"]).head()

# Pandas round-trip

refs_pd = espn_wnba_game_officials(
    game_id=401620238, season=2024, return_as_pandas=True
)
refs_pd[["full_name", "position_name"]].head()

# Inspect the raw ESPN payload (e.g. for fields not flattened)

payload = espn_wnba_game_officials(game_id=401620238, season=2024, raw=True)
list(payload.keys())[:8]
```

### espn_wnba_game_rosters {#espn_wnba_game_rosters}

`espn_wnba_game_rosters(game_id: 'int', raw: 'bool' = False, return_as_pandas: 'bool' = False, **kwargs: 'object') -> 'pl.DataFrame | pd.DataFrame | dict'`

espn_wnba_game_rosters() - Pull the game by id.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int` |  | Unique game_id, can be obtained from espn_wnba_schedule(). |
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
| `slug` | String | URL-safe identifier. |
| `jersey` | String | Jersey number worn by the player. |
| `linked` | Boolean | TRUE if the record is linked to a related entity. |
| `active` | Boolean | TRUE if the row represents an active record (player / team / season). |
| `alternate_ids_sdr` | String | ESPN's alternate SDR identifier for the athlete, from the athlete resource's alternateIds node, stored as a string. |
| `birth_place_city` | String | Birth place city. |
| `birth_place_state` | String | Birth place state. |
| `birth_place_country` | String | Birth place country. |
| `headshot_href` | String | Headshot image URL. |
| `headshot_alt` | String | Alternative-text label for the headshot. |
| `contracts_href` | String |  |
| `experience_years` | Int64 | Experience years. |
| `college_athlete_href` | String |  |
| `status_id` | Int64 | Status identifier. |
| `status_name` | String | Status label. |
| `status_type` | String | Status type. |
| `status_abbreviation` | String | Status abbreviation. |
| `position_id` | Int64 | ESPN's numeric identifier of the athlete's listed position (the Core v2 position resource id). |
| `position_name` | String | Name of the athlete's listed position from ESPN's position resource, e.g. Guard or Forward. |
| `position_display_name` | String | Display form of the athlete's listed position as ESPN renders it; usually equal to position_name. |
| `position_abbreviation` | String | Short code of the athlete's listed position (e.g. G, F, RW, OL), from ESPN's position resource. |
| `position_leaf` | Boolean | Whether the position is a leaf of ESPN's position tree; False marks a grouping, not a specific role. |
| `draft_display_text` | String | Draft display text. |
| `draft_round` | Int64 | Round of the draft selection. |
| `draft_year` | Int64 | Draft year (4-digit). |
| `draft_selection` | Int64 | Draft selection. |
| `draft_team_href` | String |  |
| `citizenship` | String | Citizenship. |
| `hand_type` | String | Hand type. |
| `hand_abbreviation` | String | Hand abbreviation. |
| `hand_display_value` | String | Hand display value. |
| `starter` | Boolean | TRUE if the player was in the starting lineup; FALSE otherwise. |
| `jersey_right` | String | Player's jersey number as listed in the game's roster entry, kept beside `jersey` from the athlete record. |
| `valid` | Boolean | Valid. |
| `did_not_play` | Boolean | TRUE if the player did not appear in the game. |
| `display_name` | String | Display name. |
| `reason` | String | Reason. |
| `ejected` | Boolean | TRUE if the player was ejected from the game. |
| `athlete_href` | String | URL of the ESPN Core v2 athlete resource linked from the game roster entry. |
| `position_href` | String | URL of the ESPN Core v2 position resource linked from the game roster entry. |
| `statistics_href` | String | ESPN Core v2 API URL for the player's statistics in the game. |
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
| `is_active` | Boolean | Whether the team was active in this season. |
| `is_all_star` | Boolean | Is all star. |
| `team_alternate_ids_sdr` | String | ESPN's alternate SDR identifier for the team, from the team resource's alternateIds node, stored as a string. |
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
from sportsdataverse.wnba import espn_wnba_game_rosters
rosters = espn_wnba_game_rosters(game_id=401620238)  # MIN at CON, 2024-05-23
print(rosters.shape)
rosters.select(["athlete_display_name", "jersey", "team_abbreviation", "starter"]).head(10)

# Just the starters

import polars as pl
rosters.filter(pl.col("starter") == True).select(["athlete_display_name", "team_abbreviation"])

# Pandas round-trip

rosters_pd = espn_wnba_game_rosters(game_id=401620238, return_as_pandas=True)
rosters_pd[["athlete_display_name", "team_abbreviation", "did_not_play"]].head()
```

### espn_wnba_pbp {#espn_wnba_pbp}

`espn_wnba_pbp(game_id: 'int', raw: 'bool' = False, return_parsed: 'bool' = True, return_as_pandas: 'bool' = False, order_repairs: 'bool' = False, v3_placement: 'bool' = False, **kwargs: 'object') -> 'pl.DataFrame | pd.DataFrame | dict[str, _Any]'`

espn_wnba_pbp() - Pull one game's play-by-play from ESPN's `wnba/summary` endpoint.

By default the plays come back as the frame the `espn_wnba_pbp` release publishes (what
`~sportsdataverse.wnba.load_wnba_pbp` reads): snake_case columns, Int32 team / athlete /
game ids, the Int64 play `id` and its `play_id` copy, sub-second Float64 clocks,
`game_date` / `game_date_time`, the wehoop shot coordinates, `athlete_name_{1,2,3}`, and
`home_score` / `away_score` rebuilt from the scoring plays when that reproduces the final
(`score_source` says which).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int` |  | Unique game_id, can be obtained from wnba_schedule(). |
| `raw` | `bool` | `False` | If True, returns the raw json from the API endpoint (wins over `return_parsed`). |
| `return_parsed` | `bool` | `True` | If True (default), returns the release play-by-play frame. If False, returns the game dictionary (the shape before 0.2.0, which `helper_wnba_play_by_play` / `helper_wnba_team_box` / `helper_wnba_player_box` and `game_page_frames` read). |
| `return_as_pandas` | `bool` | `False` | If True, returns the frame as pandas instead of polars. Ignored with `raw=True` or `return_parsed=False`, which return a dict. |
| `order_repairs` | `bool` | `False` | If True, apply the in-tick order repairs R1 / R2 (`~sportsdataverse.basketball.espn_order_repairs.repair_espn_pbp_order`; see `helper_wnba_play_by_play`). Default False returns ESPN's array order, as the release does. |
| `v3_placement` | `bool` | `False` | If True, place the rows inside each clock tick by the stats.wnba.com v3 event order (`~sportsdataverse.basketball.espn_v3_placement.place_espn_by_v3`; see `helper_wnba_play_by_play`), falling back to R1 / R2. Reads the season's v3 release and schedule crosswalk. A game whose ESPN scores are kept or patched (`score_source` `"espn"` / `"patched"`) stays in array order even where placement or a repair would move a row (`order_source` `"espn_array+scores_kept"`). Default False. |

**Returns**

One row per play, columns (in order) and dtypes as the release (`load_wnba_pbp`), the labeled actor roles (`{role}_player_id` / `{role}_player_name` for the shooter, assist, block, steal, turnover, foul, rebound, sub in / out and jump-ball winner / loser / recoverer) and `shot_distance` (feet) among them, then any column the release lacks; a pandas frame with `return_as_pandas=True`. Zero rows, with every column of the release, when ESPN has no play-by-play for the game (`playByPlaySource == "none"`) or 10 or fewer plays (wehoop returns NULL). With `order_repairs=True`, the rows in the repaired order, with `order_index` (Int64), `order_repair` and `order_source` (String) where the release has them (a zero-row frame always has them). With `v3_placement=True`, the rows in the placed order, with those three and `v3_game_id` (String) and `v3_action_number` (Int64) after `score_source`. A game with no betting line has null spread, home-favorite and home-team-spread values on every play and the spread-available flag False, never a default line. With `return_parsed=False`, a dictionary of game data with keys: "gameId", "plays", "winprobability", "boxscore", "header", "format", "broadcasts", "videos", "playByPlaySource", "standings", "article", "leaders", "seasonseries", "timeouts", "pickcenter", "againstTheSpread", "odds", "predictor", "espnWP", "gameInfo", "teamInfo", "season".

| col_name | type | description |
|---|---|---|
| `game_play_number` | Int32 | Game play number |
| `id` | Int64 | Unique play identification number |
| `play_id` | Int64 | ESPN play id, the same value as id as an Int64, under the name the game-story and win-probability frames use; sdv-py adds it at load when the release does not ship it. |
| `sequence_number` | Int32 | Sequence number representing a shot-possession (V3 PBP). |
| `type_id` | Int32 | Type identifier (numeric). |
| `type_text` | String | Play type text, passed through verbatim from ESPN. ESPN labels the free-throw play type "MadeFreeThrow" for made AND missed free throws; filter makes vs. misses with scoring_play, not type_text. |
| `text` | String | Text description of the play / record. |
| `away_score` | Int32 | Away team's score after the play. Rebuilt from the scoring plays in feed order when that reaches the official final (score_source 'rebuilt', or 'patched' where points the feed is missing were filled in from ESPN's scores), otherwise ESPN's per-play value (score_source 'espn'). Seasons published before the repair carry ESPN's per-play value. |
| `home_score` | Int32 | Home team's score after the play. Rebuilt from the scoring plays in feed order when that reaches the official final (score_source 'rebuilt', or 'patched' where points the feed is missing were filled in from ESPN's scores), otherwise ESPN's per-play value (score_source 'espn'). Seasons published before the repair carry ESPN's per-play value. |
| `period_number` | Int32 | Numeric period (1-4 for quarters; 5+ for OT). |
| `period_display_value` | String | Period display label (e.g. '1st Quarter', 'OT'). |
| `clock_display_value` | String | Game clock display string (e.g. '8:32'). |
| `scoring_play` | Boolean | TRUE if the play resulted in points scored. |
| `score_value` | Int32 | Point value of the attempt (1 / 2 / 3), carried even on misses (a missed free throw still shows 1); use scoring_play to identify points actually scored. |
| `team_id` | Int32 | Unique team identifier. |
| `athlete_id_1` | Int32 | Primary athlete identifier (e.g. shooter). |
| `athlete_id_2` | Int32 | Secondary athlete identifier (e.g. assister / fouler). |
| `athlete_id_3` | Int32 | Athlete id 3. |
| `wallclock` | String | Wallclock. |
| `shooting_play` | Boolean | TRUE if the play was a shooting attempt. |
| `coordinate_x_raw` | Float64 | X coordinate as returned by the API before any adjustment. |
| `coordinate_y_raw` | Float64 | Y coordinate as returned by the API before any adjustment. |
| `points_attempted` | Int32 | Point value at stake on the play's shot attempt (1, 2, or 3); 0 for non-shooting plays. |
| `short_description` | String | Abbreviated ESPN text description of the play. |
| `game_id` | Int32 | Unique game identifier. |
| `season` | Int32 | Season as a 4-digit starting year (integer). A 'YYYY-YY' string is not accepted. |
| `season_type` | Int32 | Season type (1=pre-season, 2=regular season, 3=postseason, 4=off-season for ESPN; or string label for WNBA Stats). |
| `home_team_id` | Int32 | Unique identifier for the home team. |
| `home_team_name` | String | Home team name. |
| `home_team_mascot` | String | Home team mascot. |
| `home_team_abbrev` | String | Home team three-letter abbreviation. |
| `home_team_name_alt` | String | Alternate versions of the home team abbreviation |
| `away_team_id` | Int32 | Unique identifier for the away team. |
| `away_team_name` | String | Away team name. |
| `away_team_mascot` | String | Away team mascot. |
| `away_team_abbrev` | String | Away team three-letter abbreviation. |
| `away_team_name_alt` | String | Alternate versions of the away team abbreviation |
| `game_spread` | Float64 | The home team's line as ESPN gives it (negative = home favored, e.g. -5.5), the negation of home_team_spread. Null when the game has no line. |
| `home_favorite` | Boolean | TRUE when the home team is favored by the line (game_spread < 0, so home_team_spread > 0; a pick'em keeps the stored flag). Null when the game has no line. |
| `game_spread_available` | Boolean | Logical (TRUE/FALSE) indicating whether the spread was available from ESPN. Basically, I would just not recommend using any of the spread information, I think I defaulted a lot of them to -2.5 for the home team. Most games probably do not have spread information. This column should really be listed first |
| `home_team_spread` | Float64 | The line as the expected home margin (positive = home favored, negative = away favored). Null when the game has no line. |
| `qtr` | Int32 | Quarter of the game |
| `time` | String | Time left within the period |
| `clock_minutes` | Int32 | Clock minutes split from seconds for developer convenience |
| `clock_seconds` | Float64 | Clock seconds split from minutes for developer convenience |
| `home_timeout_called` | Boolean | True when the play is a timeout charged to the home team. |
| `away_timeout_called` | Boolean | True when the play is a timeout charged to the away team. |
| `half` | Int32 | Half of the game |
| `game_half` | Int32 | Half of the game |
| `lag_qtr` | Int32 | A lag column on the quarter |
| `lead_qtr` | Int32 | A lead column on the quarter |
| `lag_half` | Int32 | A lag column on the half |
| `lead_half` | Int32 | A lead column on the half |
| `start_quarter_seconds_remaining` | Float64 | Quarter seconds remaining at the start of the play (these are more or less code artifacts from other sports, but may eventually be used more seriously) |
| `start_half_seconds_remaining` | Float64 | Game half seconds remaining at the start of the play (these are more or less code artifacts from other sports, but may eventually be used more seriously) |
| `start_game_seconds_remaining` | Float64 | Game seconds remaining at the start of the play (''') |
| `end_quarter_seconds_remaining` | Float64 | Quarter seconds remaining at the end of the play (''') |
| `end_half_seconds_remaining` | Float64 | Game half seconds remaining at the end of the play (''') |
| `end_game_seconds_remaining` | Float64 | Game seconds remaining at the end of the play (''') |
| `period` | Int32 | Period of the game (1-4 quarters; 5+ for OT). |
| `coordinate_x` | Float64 | X coordinate on the court (half-court layout). |
| `coordinate_y` | Float64 | Y coordinate on the court (half-court layout). |
| `game_date` | Date | Game date (YYYY-MM-DD). |
| `game_date_time` | Datetime(time_unit='us', time_zone='America/New_York') | Game start date/time (ISO 8601). |
| `athlete_name_1` | String | Display name of the primary athlete on the play (e.g. the shooter, rebounder, or fouler), per ESPN participant order. |
| `athlete_name_2` | String | Display name of the secondary athlete on the play (e.g. the assister or fouled player), when present. |
| `athlete_name_3` | String | Display name of the third athlete listed on the play, when present. |
| `type_abbreviation` | String | Play type abbreviation |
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
| `is_team_turnover` | Boolean | True on a turnover charged to the team: no athlete_id_1 (or a player id ESPN uses for the team) in a game whose plays name athletes, or text that starts `Team`; False otherwise. |
| `violation_type` | String | Violation kind, from the text first, then from `type_text`: kicked_ball, delay_of_game, defensive_goaltending, illegal_defense, jump_ball, lane, double_lane or no_violation; null on any other row, a violation scored as a turnover included. |
| `timeout_type` | String | Timeout kind: official (an official or TV timeout), short, or full (full or regular); null off timeouts and on a timeout that names no kind. |
| `challenge_outcome` | String | Ruling on a challenge or review row: overturned, stands (upheld) or supported, read from the text first (ESPN's college challenge types are swapped), then the type; null off those rows and on a review that names no ruling. |
| `is_ref_review` | Boolean | True on a referee-initiated review (`ref-initiated` in the type or text); False otherwise. |
| `challenge_timeout_retained` | Boolean | On a challenge or review row, True when the text says the team retains its timeout and False when it names the timeout otherwise; null when the text names no timeout. False off those rows. |
| `is_offensive_rebound` | Boolean | True on a rebound whose type or text says offensive; False otherwise. ESPN's `Deadball Team Rebound` never says offensive, so it is False there. |
| `is_deadball_rebound` | Boolean | True on a rebound whose type or text says dead ball; False otherwise. |
| `is_team_play` | Boolean | True on a rebound or turnover credited to the team (no athlete_id_1, or a player id ESPN uses for the team, in a game whose plays name athletes), or a rebound, turnover, field goal or free throw whose text says team (`team rebound`, a text starting `Team`); False otherwise. |
| `shot_value` | Int32 | 2 or 3 on a field-goal attempt, made or missed: from the text ("three point"), else `type_text`, `points_attempted`, a make's `score_value`, or 2 for a layup, dunk, hook or tip. Null when none of them gives a value: a miss reading only "24-foot jumper" (older NBA and WNBA) and a few makes. |
| `possession_number` | Int64 | The play's possession, 1-based within the game, Int64: a field-goal attempt, a free throw that is not a technical, a turnover or a rebound names the offense, and a possession runs until such a play is the other team's or the period ends. Null on a play before its period's first play that names an offense. |
| `offense_team_id` | Int32 | ESPN team id of the possession's offense, Int32; null where possession_number is. |
| `possession_start_type` | String | How the row's possession began: period_start for a period's first possession; otherwise the last hand-over since the previous possession began: after_made_fg, after_made_ft (not a technical or flagrant free throw, after which the ball stays), after_live_ball_turnover, after_dead_ball_turnover, after_jump_ball, or after_def_rebound for a missed shot or free throw that a player's rebound won (ESPN keys that rebound on the new possession); after_other_dead_ball when a team rebound won the miss (out of bounds, an inbound) or no hand-over came, unless a held ball opens the possession at the team rebound's clock (a tie-up on the rebound) or after no hand-over (after_jump_ball). Null on a row in no possession. |
| `is_ato` | Boolean | True on every row of a possession that begins after a team timeout (not an official one) called between the hand-over (or the possession's first-row rebound, or a held ball that opens it as after_jump_ball) and its first field-goal attempt, free throw or turnover; False otherwise; null on a row in no possession. |
| `seconds_into_possession` | Float64 | Period-clock seconds since the possession began, Float64: since the hand-over, the period's start for period_start (12:00 for an NBA quarter, 10:00 for a WNBA or women's college quarter, 20:00 for a half, 5:00 for an overtime), the rebound when the possession's first row is a rebound that won a miss, or the held ball that opens an after_jump_ball possession; never negative. Null on a row in no possession. |
| `is_putback` | Boolean | True on an unassisted field-goal attempt whose previous attempt, rebound, free throw or timeout is a live (not dead-ball) offensive rebound in the same possession at most 3 seconds earlier (a dead ball since means an inbound came first); False otherwise. |
| `is_and_one` | Boolean | True on a made field goal with a foul by the other team at its clock whose team then shoots the next free throw alone and regular (1 of 1) within 5 seconds, or listed that lone free throw just before the make at the same clock; False when that free throw is a technical or flagrant one, and on other rows; null where the next free throw names no n of m (older ESPN college finals: `missed Free Throw.`). |
| `ft_trip_id` | Int32 | On free-throw rows, the trip, numbered 1, 2, ... in the game by its first row, Int32: a run of one team's free throws, each within 5 seconds of the last, in which the j-th 1 of m, 2 of m, ... of one kind and length make trip j (so rows out of order, two trips run together or a technical keyed inside a trip read right). Null off free throws. |
| `ft_trip_kind` | String | The trip's kind, on its free-throw rows: technical or flagrant (the free throw, or the last foul within 5 seconds, says so), and_one, away_from_play, shooting (the other team's foul at that clock, or the last one within 5 seconds, is a shooting foul) or bonus (a classed non-shooting foul); null off free throws and when no foul tells the kind. |
| `is_end_period_heave` | Boolean | True on a field-goal attempt with 4 seconds or less left in the period that is typed a heave or comes from 40 feet or more (shot_distance); False on other attempts and off field goals; null on an attempt with no period clock. |
| `is_clutch` | Boolean | True in the last 5:00 of regulation's last period (the fourth quarter, or the second half of a halves game) or of an overtime, with the score within 5 points before the play; False otherwise. |
| `team_fouls_period` | Int32 | On a foul row, the fouling team's counted fouls in the foul period so far, this one included, Int32. A pro (NBA, WNBA) foul period is the period, and every foul counts but an offensive foul, a charge, a technical or a defensive three seconds; a college one is the half (the quarter in a quarters game, and an overtime continues the last regulation period's count), and every foul counts but a technical (ESPN names no technical's class). A technical row reads the count so far. Null off fouls, in a game whose first period has no clock, and in a 10-minute-quarters game whose league is not given (it fits both the WNBA and women's college). |
| `in_penalty` | Boolean | On a foul row, True when team_fouls_period has reached the penalty: a pro team's fifth foul of a quarter, fourth of an overtime, or second in the period's last two minutes; a college team's seventh of a half (the one-and-one; the tenth is the double bonus) or fifth of a quarter. A pro game in halves (the WNBA through 2005) applies the pro rule per half, with no fourth-foul rule in overtime. Null off fouls, on a foul with no clock, and in a 10-minute-quarters game whose league is not given (it fits both the WNBA and women's college). |
| `is_foul_to_give` | Boolean | True on a non-shooting defensive foul (personal, take, loose ball, blocking or inbound; never a transition take or clear-path foul, which give free throws and the ball at any count) that leaves the fouling team short of the penalty, with a shot clock (24 seconds; 30 in the halves era through 2005) or less left in the period; False otherwise. Null on a row with no clock and in a 10-minute-quarters game whose league is not given (it fits both the WNBA and women's college). |
| `is_intentional_foul` | Boolean | True on a non-shooting defensive foul by the trailing team, down 1 to 10 points before the play, in the last 60 seconds of regulation's last period or of an overtime (the foul to stop the clock, not the officials' intentional-foul call); False otherwise. Null on a row with no clock and in a game where no made shot moves the home score (a truncated frame). |
| `two_for_one` | String | Pro quarters games only, on every row of the possession: the 2-for-1 choice when the change clock (the previous possession's last row in the period; a period's first possession, its own first row) falls in (33, 46] seconds: went when the first field-goal attempt leaves at least 27 seconds, held when not and the possession ends with 24 or fewer left, other otherwise. Null outside the window, on a row in no possession, and in college and halves games. |
| `is_transition` | Boolean | On every row of the possession: True when it starts after a made field goal or free throw, a defensive rebound or a live-ball turnover, has no team timeout before its first shot (is_ato), and gets that first field-goal attempt within 8 seconds (pro) or 10 (college) of the change clock; False otherwise; null on a row in no possession and in a 10-minute-quarters game whose league is not given (it fits both the WNBA and women's college). |
| `is_garbage_time` | Boolean | On every row of the possession: True when some row of it, in regulation's last period, has a margin of 25 or more with 10:00 or less left, 20 with 5:00, or 15 with 2:00 (bigballR's bands), or comes in an overtime with a margin of 15 or more. ESPN names no on-floor players, so bigballR's starters clause is not applied. False otherwise; null on a row in no possession. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | When ESPN has no summary for `game_id` (a 404). |
| `AssetFetchError` | When a fetch fails (a 403, a rate limit, an exhausted retry budget): the ESPN summary, or with `v3_placement` the v3 release or the schedule crosswalk. |
| `ValueError` | With `v3_placement`, when the release's game id columns are not the documented dtypes (a float ESPN id, or a v3 id that is not the zero-padded String). |

**Example**

```python
from sportsdataverse.wnba import espn_wnba_pbp
plays = espn_wnba_pbp(game_id=401620238)  # MIN at CON, 2024-05-23
print(plays.shape)
print(plays.select(["period_number", "clock_display_value", "type_text", "text"]).head(5))

# As pandas

plays_pd = espn_wnba_pbp(game_id=401620238, return_as_pandas=True)

# The game dictionary (box score, header, pickcenter, ...)

game = espn_wnba_pbp(game_id=401620238, return_parsed=False)
list(game.keys())  # ['gameId', 'plays', 'winprobability', ...]

# Fetch the unparsed payload for custom downstream parsing

raw = espn_wnba_pbp(game_id=401620238, raw=True)
sorted(raw.keys())[:5]  # raw ESPN summary keys, no flattening
```

### espn_wnba_player_stats {#espn_wnba_player_stats}

`espn_wnba_player_stats(athlete_id: 'int', season: 'int', *, season_type: 'str' = 'regular', total: 'bool' = False, raw: 'bool' = False, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame | dict[str, Any]'`

Pull a WNBA athlete's ESPN **season** stat line.

See `sportsdataverse.wbb.espn_wbb_player_stats` for full
documentation of the wide return shape, the `{category}_{stat}`
stat columns, the athlete / team metadata blocks, and the
`season_type` / `total` parameters.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `athlete_id` | `int` |  | ESPN WNBA athlete identifier (e.g. `3149391` for A'ja Wilson). |
| `season` | `int` |  | Season year, used in the core-v2 path. |
| `season_type` | `str` | `'regular'` | `"regular"` (type 2) or `"postseason"` (type 3). |
| `total` | `bool` | `False` | Forward-compat totals passthrough. |
| `raw` | `bool` | `False` | If True, returns the raw core-v2 statistics JSON dict. |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas DataFrame; else polars. |

**Returns**

A single-row wide DataFrame (polars by default). When `raw=True` returns the raw statistics JSON `dict`. See `sportsdataverse.wbb.espn_wbb_player_stats` for the column layout.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season as a 4-digit starting year (integer). A 'YYYY-YY' string is not accepted. |
| `season_type` | String | Season type (1=pre-season, 2=regular season, 3=postseason, 4=off-season for ESPN; or string label for WNBA Stats). |
| `total` | Boolean | Total. |
| `athlete_id` | Int64 | Unique athlete identifier (ESPN). |
| `athlete_uid` | String | ESPN athlete UID (universal identifier). |
| `athlete_guid` | String | ESPN athlete GUID. |
| `athlete_type` | String | Athlete type / class. |
| `first_name` | String | Player's first name. |
| `last_name` | String | Player's last name. |
| `full_name` | String | Player's full name. |
| `display_name` | String | Display name. |
| `short_name` | String | Short display name. |
| `weight` | Float64 | Player weight in pounds. |
| `display_weight` | String | Player weight in display format (e.g. '180 lbs'). |
| `height` | Float64 | Player height (string e.g. '6-2' or inches). |
| `display_height` | String | Player height in display format (e.g. '6-2'). |
| `age` | Int64 | Player age (in years). |
| `date_of_birth` | String | Date of birth (YYYY-MM-DD). |
| `jersey` | String | Jersey number worn by the player. |
| `slug` | String | URL-safe identifier. |
| `active` | Boolean | TRUE if the row represents an active record (player / team / season). |
| `position_id` | Int64 | Unique position identifier. |
| `position_name` | String | Listed roster position ('Guard', 'Forward', 'Center'). |
| `position_display_name` | String | Position display name. |
| `position_abbreviation` | String | Position abbreviation ('G' / 'F' / 'C'). |
| `college_name` | String | College name. |
| `status_id` | Int64 | Status identifier. |
| `status_name` | String | Status label. |
| `defensive_blocks` | Float64 | Short for blocked shot, number of times when a defensive player legally deflects a field goal attempt from an offensive player. |
| `defensive_defensive_rebounds` | Float64 | The number of times when the defense obtains the possession of the ball after a missed shot by the offense. |
| `defensive_steals` | Float64 | The number of times a defensive player forced a turnover by intercepting or deflecting a pass or a dribble of an offensive player. |
| `defensive_avg_defensive_rebounds` | Float64 | The average defensive rebounds per game. |
| `defensive_avg_blocks` | Float64 | The average blocks per game. |
| `defensive_avg_steals` | Float64 | The average steals per game. |
| `defensive_avg48_defensive_rebounds` | Float64 | Player's defensive rebounds per 48 minutes of play, drawn from the defensive statistical category. |
| `defensive_avg48_blocks` | Float64 | Player's blocked shots per 48 minutes of play, drawn from the defensive statistical category. |
| `defensive_avg48_steals` | Float64 | Player's steals per 48 minutes of play, drawn from the defensive statistical category. |
| `general_disqualifications` | Float64 | The number of times a player reached the foul limit. |
| `general_flagrant_fouls` | Float64 | The number of fouls that the officials thought were unnecessary or excessive. |
| `general_fouls` | Float64 | The number of times a player had illegal contact with the opponent. |
| `general_ejections` | Float64 | The number of times a player or coach is removed from the game as a result of a serious offense. |
| `general_technical_fouls` | Float64 | The number of times an player or coach was called for a technical foul (unsportsmanlike conduct or violations). |
| `general_rebounds` | Float64 | The total number of rebounds (offensive and defensive). |
| `general_vorp` | Float64 | Value Over Replacement Player. |
| `general_minutes` | Float64 | The total number of minutes played. |
| `general_avg_minutes` | Float64 | The average number of minutes per game. |
| `general_fantasy_rating` | Float64 | The Fantasy Rating of a player. |
| `general_nba_rating` | Float64 | General nba rating. |
| `general_plus_minus` | Float64 | A player's estimated on-court impact on team performance measured in point differential per 100 possessions. |
| `general_avg_rebounds` | Float64 | The average rebounds per game. |
| `general_avg_fouls` | Float64 | The average fouls committed per game. |
| `general_avg_flagrant_fouls` | Float64 | The average number of flagrant fouls per game. |
| `general_avg_technical_fouls` | Float64 | The average number of technical fouls per game. |
| `general_avg_ejections` | Float64 | The average ejections per game. |
| `general_avg_disqualifications` | Float64 | The average number of disqualifications per game. |
| `general_assist_turnover_ratio` | Float64 | The average number of assists a player or team records per turnover. |
| `general_steal_foul_ratio` | Float64 | The average number of steals a player or team records per foul committed. |
| `general_block_foul_ratio` | Float64 | The average number of blocks a player or record per foul committed. |
| `general_avg_team_rebounds` | Float64 | The average number of rebounds for a team per game. |
| `general_total_rebounds` | Float64 | The total number of rebounds for a team or player. |
| `general_total_technical_fouls` | Float64 | The total number of technical fouls for a team or player. |
| `general_team_assist_turnover_ratio` | Float64 | The number of assists per turnover for a team. |
| `general_steal_turnover_ratio` | Float64 | The number of steals per turnover. |
| `general_avg48_rebounds` | Float64 | Player's total rebounds (offensive plus defensive) per 48 minutes of play, drawn from the general statistical category. |
| `general_avg48_fouls` | Float64 | Player's personal fouls per 48 minutes of play, drawn from the general statistical category. |
| `general_avg48_flagrant_fouls` | Float64 | Player's flagrant fouls per 48 minutes of play, drawn from the general statistical category. |
| `general_avg48_technical_fouls` | Float64 | Player's technical fouls per 48 minutes of play, drawn from the general statistical category. |
| `general_avg48_ejections` | Float64 | Player's ejections per 48 minutes of play, drawn from the general statistical category. |
| `general_avg48_disqualifications` | Float64 | Player's disqualifications (fouling out) per 48 minutes of play, drawn from the general statistical category. |
| `general_games_played` | Float64 | Games Played. |
| `general_games_started` | Float64 | The number of games started by an athlete. |
| `general_double_double` | Float64 | The number of times double digit values were accumulated in 2 of the following categories: points, rebounds, assists, steals, and blocked shots. |
| `general_triple_double` | Float64 | The number of times double digit values were accumulated in 3 of the following categories: points, rebounds, assists, steals, and blocked shots. |
| `offensive_assists` | Float64 | The number of times a player who passes the ball to a teammate in a way that leads to a score by field goal, meaning that he or she was "assisting" in the basket. There is some judgment involved in deciding whether a passer should be credited with an assist. |
| `offensive_field_goals` | Float64 | Field Goal makes and attempts. |
| `offensive_field_goals_attempted` | Float64 | The number of times a 2pt field goal was attempted. |
| `offensive_field_goals_made` | Float64 | The number of times a 2pt field goal was made. |
| `offensive_field_goal_pct` | Float64 | The ratio of field goals made to field goals attempted: FGM / FGA. |
| `offensive_free_throws` | Float64 | Free Throw makes and attempts. |
| `offensive_free_throw_pct` | Float64 | The ratio of free throws made to free throws attempted: FTM / FTA. |
| `offensive_free_throws_attempted` | Float64 | The number of times a free throw was attempted. |
| `offensive_free_throws_made` | Float64 | The number of times a free throw was made. |
| `offensive_offensive_rebounds` | Float64 | The number of times when the offense obtains the possession of the ball after a missed shot. |
| `offensive_points` | Float64 | The number of points scored. |
| `offensive_turnovers` | Float64 | The number of times a player loses possession to the other team. |
| `offensive_three_point_pct` | Float64 | The ratio of 3pt field goals made to 3pt field goals attempted: 3PM / 3PA. |
| `offensive_three_point_field_goals_attempted` | Float64 | The number of times a 3pt field goal was attempted. |
| `offensive_three_point_field_goals_made` | Float64 | The number of times a 3pt field goal was made. |
| `offensive_total_turnovers` | Float64 | The number of turnovers plus team turnovers for the team. |
| `offensive_points_in_paint` | Float64 | The amount of points scored in the area known as "the Paint"(the rectangle between the foul line and the baseline). |
| `offensive_brick_index` | Float64 | How many points a player costs his team with his shooting compared with the league average on a per-40-minute basis. ((52.8 - TS%) x (FGA + (FTA x 0.44))) / (Min/40) . |
| `offensive_avg_field_goals_made` | Float64 | The average field goals made per game. |
| `offensive_avg_field_goals_attempted` | Float64 | The average field goals attempted per game. |
| `offensive_avg_three_point_field_goals_made` | Float64 | The average three point field goals made per game. |
| `offensive_avg_three_point_field_goals_attempted` | Float64 | The average three point field goals attempted per game. |
| `offensive_avg_free_throws_made` | Float64 | The average free throw shots made per game. |
| `offensive_avg_free_throws_attempted` | Float64 | The average free throw shots attempted per game. |
| `offensive_avg_points` | Float64 | The average number of points scored per game. |
| `offensive_avg_offensive_rebounds` | Float64 | The average offensive rebounds per game. |
| `offensive_avg_assists` | Float64 | The average assists per game. |
| `offensive_avg_turnovers` | Float64 | The average turnovers committed per game. |
| `offensive_offensive_rebound_pct` | Float64 | The percentage of the number of times they obtain the possession of the ball after a missed shot. |
| `offensive_estimated_possessions` | Float64 | An estimation of the number of possessions for a team or player. |
| `offensive_avg_estimated_possessions` | Float64 | The average number of estimated possessions per game for a team or player. |
| `offensive_points_per_estimated_possessions` | Float64 | The number of points per estimated possession for a team or player. |
| `offensive_avg_team_turnovers` | Float64 | The average number of turnovers for a team per game. |
| `offensive_avg_total_turnovers` | Float64 | The average number of total turnovers for a team per game. |
| `offensive_three_point_field_goal_pct` | Float64 | The ratio of 3pt field goals made to 3pt field goals attempted: 3PM / 3PA. |
| `offensive_two_point_field_goals_made` | Float64 | The number of 2-point field goals made for a team or player. |
| `offensive_two_point_field_goals_attempted` | Float64 | The number of 2-point field goals attempted for a team or player. |
| `offensive_avg_two_point_field_goals_made` | Float64 | The number of 2-point field goals made per game for a team or player. |
| `offensive_avg_two_point_field_goals_attempted` | Float64 | The number of 2-point field goals attempted per game for a team or player. |
| `offensive_two_point_field_goal_pct` | Float64 | The percentage of 2-points fields goals made by a team or player. |
| `offensive_shooting_efficiency` | Float64 | The efficiency with which a team or player shoots the basketball. |
| `offensive_scoring_efficiency` | Float64 | The efficiency with which a team or player scores the basketball. |
| `offensive_avg48_field_goals_made` | Float64 | Player's field goals made per 48 minutes of play, drawn from the offensive statistical category. |
| `offensive_avg48_field_goals_attempted` | Float64 | Player's field goal attempts per 48 minutes of play, drawn from the offensive statistical category. |
| `offensive_avg48_three_point_field_goals_made` | Float64 | Player's three-point field goals made per 48 minutes of play, drawn from the offensive statistical category. |
| `offensive_avg48_three_point_field_goals_attempted` | Float64 | Player's three-point field goal attempts per 48 minutes of play, drawn from the offensive statistical category. |
| `offensive_avg48_free_throws_made` | Float64 | Player's free throws made per 48 minutes of play, drawn from the offensive statistical category. |
| `offensive_avg48_free_throws_attempted` | Float64 | Player's free throw attempts per 48 minutes of play, drawn from the offensive statistical category. |
| `offensive_avg48_points` | Float64 | Player's points scored per 48 minutes of play, drawn from the offensive statistical category. |
| `offensive_avg48_offensive_rebounds` | Float64 | Player's offensive rebounds per 48 minutes of play, drawn from the offensive statistical category. |
| `offensive_avg48_assists` | Float64 | Player's assists per 48 minutes of play, drawn from the offensive statistical category. |
| `offensive_avg48_turnovers` | Float64 | Player's turnovers per 48 minutes of play, drawn from the offensive statistical category. |
| `team_id` | Int64 | Unique team identifier. |
| `team_uid` | String | ESPN universal team identifier (UID format 's:40~l:...~t:...'). |
| `team_guid` | String | ESPN team GUID. |
| `team_slug` | String | URL-safe team identifier (e.g. 'lasvegas-aces' / 'aces'). |
| `team_location` | String | Team city or location string. |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `team_display_name` | String | Full team display name. |
| `team_short_display_name` | String | Short team display name (e.g. 'Aces'). |
| `team_color` | String | Team primary color (hex without leading '#'). |
| `team_alternate_color` | String | Team alternate color (hex without leading '#'). |
| `team_is_active` | Boolean | TRUE if the team is currently active. |
| `team_logo_href` | String |  |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `season_type` is not `"regular"`/`"postseason"`. |
| `sportsdataverse.errors.NoDataError` | ESPN returned 404. |
| `sportsdataverse.errors.AssetFetchError` | The statistics, athlete or team fetch failed (403, 429, 5xx, a dead connection); only a 404 on the athlete or team node leaves those columns null. |

**Example**

```python
from sportsdataverse.wnba import espn_wnba_player_stats
df = espn_wnba_player_stats(athlete_id=3149391, season=2024)
df.select(["full_name", "team_display_name", "offensive_points"])
```
