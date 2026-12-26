---
title: "MLB — additional Python functions — ESPN: mlb"
sidebar_label: "ESPN: mlb"
sidebar_position: 1
description: "MLB — additional Python functions — ESPN: mlb — function reference in sdv-py, the SportsDataverse Python package."
---
# MLB — additional Python functions — ESPN: mlb

### espn_mlb_betting {#espn_mlb_betting}

`espn_mlb_betting(game_id: 'int | str', return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'dict[str, Any]'`

Pull the sportsbook lines, spread records and matchup predictor ESPN shows for one MLB game.

The baseballr table of the same name (`baseballr::espn_mlb_betting`), from one `summary`
request. What ESPN keeps varies by season: `pickcenter` is empty for most 2024 and 2025 games,
and `predictor` for nearly every MLB game.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int \| str` |  | ESPN game (event) id, from `espn_mlb_schedule` or `espn_mlb_scoreboard`. |
| `return_as_pandas` | `bool` | `False` | Return pandas frames instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

baseballr's list names as keys. `"pickcenter"` is one row per sportsbook line (which columns a game has depends on the book); `"againstTheSpread"` one row per team, with `logos` and `records` as one JSON text per entry; `"predictor"` one row with each side's projected chance to win and lose (baseballr keeps the away side only). A part ESPN has nothing for is a zero-row frame with its documented columns.

`pickcenter`:

| col_name | type | description |
|---|---|---|
| `details` | String | The line in short, e.g. STL -193: the favorite and its money line. |
| `over_under` | Float64 | Total runs line. |
| `spread` | Float64 | Run line from the home team's side: -1.5 when the home team gives a run and a half. |
| `over_odds` | Float64 | American odds on the over. |
| `under_odds` | Float64 | American odds on the under. |
| `show_team_logos` | Boolean | ESPN page flag: show the team logos beside the line. |
| `provider_id` | Int64 | ESPN's id of the sportsbook or line source. |
| `provider_name` | String | Name of the sportsbook or line source, e.g. consensus or DraftKings. |
| `provider_priority` | Int32 | ESPN's display order among the sources. |
| `provider_logos` | List | The source's logos, one JSON text each with the URL and what it is for. |
| `away_team_odds_win_percentage` | Float64 | ESPN's chance that the away team wins, 0 to 100. |
| `away_team_odds_favorite` | Boolean | True when the away team is the favorite. |
| `away_team_odds_underdog` | Boolean | True when the away team is the underdog. |
| `away_team_odds_money_line` | Int32 | American money line on the away team. |
| `away_team_odds_spread_odds` | Float64 | American odds on the away team's run line. |
| `away_team_odds_team_id` | Int64 | ESPN team id of the away team. |
| `away_team_odds_average_score` | Float64 | Average runs of the away team, as the line source gives it. |
| `away_team_odds_favorite_at_open` | Boolean | True when the away team opened as the favorite. |
| `away_team_odds_team_ref` | String | ESPN Core v2 URL of the away team's season page. |
| `away_team_odds_spread_record_wins` | Int32 | Run lines the away team has covered this season. |
| `away_team_odds_spread_record_losses` | Int32 | Run lines the away team has failed to cover this season. |
| `away_team_odds_spread_record_pushes` | Int32 | Run line pushes of the away team this season. |
| `away_team_odds_spread_record_summary` | String | The away team's run line record this season, e.g. 67-54. |
| `away_team_odds_spread_record_as_favorite_wins` | Int32 | Run lines the away team has covered this season as the favorite. |
| `away_team_odds_spread_record_as_favorite_losses` | Int32 | Run lines the away team has failed to cover this season as the favorite. |
| `away_team_odds_spread_record_as_favorite_pushes` | Int32 | Run line pushes of the away team this season as the favorite. |
| `away_team_odds_spread_record_as_favorite_summary` | String | The away team's run line record this season as the favorite, e.g. 67-54. |
| `away_team_odds_spread_record_as_underdog_wins` | Int32 | Run lines the away team has covered this season as the underdog. |
| `away_team_odds_spread_record_as_underdog_losses` | Int32 | Run lines the away team has failed to cover this season as the underdog. |
| `away_team_odds_spread_record_as_underdog_pushes` | Int32 | Run line pushes of the away team this season as the underdog. |
| `away_team_odds_spread_record_as_underdog_summary` | String | The away team's run line record this season as the underdog, e.g. 67-54. |
| `home_team_odds_win_percentage` | Float64 | ESPN's chance that the home team wins, 0 to 100. |
| `home_team_odds_favorite` | Boolean | True when the home team is the favorite. |
| `home_team_odds_underdog` | Boolean | True when the home team is the underdog. |
| `home_team_odds_money_line` | Int32 | American money line on the home team. |
| `home_team_odds_spread_odds` | Float64 | American odds on the home team's run line. |
| `home_team_odds_team_id` | Int64 | ESPN team id of the home team. |
| `home_team_odds_average_score` | Float64 | Average runs of the home team, as the line source gives it. |
| `home_team_odds_favorite_at_open` | Boolean | True when the home team opened as the favorite. |
| `home_team_odds_team_ref` | String | ESPN Core v2 URL of the home team's season page. |
| `home_team_odds_spread_record_wins` | Int32 | Run lines the home team has covered this season. |
| `home_team_odds_spread_record_losses` | Int32 | Run lines the home team has failed to cover this season. |
| `home_team_odds_spread_record_pushes` | Int32 | Run line pushes of the home team this season. |
| `home_team_odds_spread_record_summary` | String | The home team's run line record this season, e.g. 67-54. |
| `home_team_odds_spread_record_as_favorite_wins` | Int32 | Run lines the home team has covered this season as the favorite. |
| `home_team_odds_spread_record_as_favorite_losses` | Int32 | Run lines the home team has failed to cover this season as the favorite. |
| `home_team_odds_spread_record_as_favorite_pushes` | Int32 | Run line pushes of the home team this season as the favorite. |
| `home_team_odds_spread_record_as_favorite_summary` | String | The home team's run line record this season as the favorite, e.g. 67-54. |
| `home_team_odds_spread_record_as_underdog_wins` | Int32 | Run lines the home team has covered this season as the underdog. |
| `home_team_odds_spread_record_as_underdog_losses` | Int32 | Run lines the home team has failed to cover this season as the underdog. |
| `home_team_odds_spread_record_as_underdog_pushes` | Int32 | Run line pushes of the home team this season as the underdog. |
| `home_team_odds_spread_record_as_underdog_summary` | String | The home team's run line record this season as the underdog, e.g. 67-54. |
| `moneyline_display_name` | String | ESPN's name for the money line block (Moneyline). |
| `moneyline_short_display_name` | String | ESPN's short name for the money line block (ML). |
| `moneyline_home_close_odds` | String | Closing American money line on the home team, as text. |
| `moneyline_home_open_odds` | String | Opening American money line on the home team, as text. |
| `moneyline_away_close_odds` | String | Closing American money line on the away team, as text. |
| `moneyline_away_open_odds` | String | Opening American money line on the away team, as text. |
| `point_spread_display_name` | String | ESPN's name for the run line block (Runline). |
| `point_spread_short_display_name` | String | ESPN's short name for the run line block (RL). |
| `point_spread_home_close_line` | String | Closing run line of the home team, as text, e.g. -1.5. |
| `point_spread_home_close_odds` | String | Closing American odds on the home team's run line, as text. |
| `point_spread_home_open_line` | String | Opening run line of the home team, as text, e.g. -1.5. |
| `point_spread_home_open_odds` | String | Opening American odds on the home team's run line, as text. |
| `point_spread_away_close_line` | String | Closing run line of the away team, as text, e.g. -1.5. |
| `point_spread_away_close_odds` | String | Closing American odds on the away team's run line, as text. |
| `point_spread_away_open_line` | String | Opening run line of the away team, as text, e.g. -1.5. |
| `point_spread_away_open_odds` | String | Opening American odds on the away team's run line, as text. |
| `total_display_name` | String | ESPN's name for the total block (Total Runs). |
| `total_short_display_name` | String | ESPN's short name for the total block (Total). |
| `total_over_close_line` | String | Closing total on the over, as text, e.g. o8. |
| `total_over_close_odds` | String | Closing American odds on the over, as text. |
| `total_over_open_line` | String | Opening total on the over, as text, e.g. o8. |
| `total_over_open_odds` | String | Opening American odds on the over, as text. |
| `total_under_close_line` | String | Closing total on the under, as text, e.g. u8. |
| `total_under_close_odds` | String | Closing American odds on the under, as text. |
| `total_under_open_line` | String | Opening total on the under, as text, e.g. u8. |
| `total_under_open_odds` | String | Opening American odds on the under, as text. |
| `link_text` | String | Text of ESPN's link to more odds. |
| `link_language` | String | Language of the odds link, e.g. en-US. |
| `link_rel` | List | ESPN's tags on the odds link. |
| `link_href` | String | URL of the odds link. |
| `link_is_external` | Boolean | True when the odds link leaves ESPN. |
| `link_is_premium` | Boolean | True when the odds link needs an ESPN subscription. |
| `header_text` | String | Heading of ESPN's odds panel. |
| `header_logo_dark` | String | URL of the panel's logo for dark backgrounds. |
| `header_logo_light` | String | URL of the panel's logo for light backgrounds. |
| `header_logo_exclusives_logo_dark` | String | URL of the panel's exclusives logo for dark backgrounds. |
| `header_logo_exclusives_logo_light` | String | URL of the panel's exclusives logo for light backgrounds. |
| `footer_disclaimer` | String | Responsible gambling notice under ESPN's odds panel. |
| `game_id` | Int64 | ESPN game (event) id. |

`againstTheSpread`:

| col_name | type | description |
|---|---|---|
| `id` | Int64 | ESPN team id of the team, as ESPN names the field. |
| `uid` | String | ESPN's universal id of the team, e.g. s:1~l:10~t:24. |
| `display_name` | String | Full name of the team. |
| `abbreviation` | String | Abbreviation of the team. |
| `logo` | String | URL of the team's logo. |
| `logos` | List | The team's logos, one JSON text each with the URL, size and what it is for. |
| `records` | List | The team's records against the run line, one JSON text each; empty for every captured MLB game. |
| `game_id` | Int64 | ESPN game (event) id. |
| `team_id` | Int64 | ESPN team id of the team, the same value as id. |

`predictor`:

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | ESPN game (event) id. |
| `home_team_id` | Int64 | ESPN team id of the home team. |
| `away_team_id` | Int64 | ESPN team id of the away team. |
| `away_team_game_projection` | Float64 | ESPN's projected chance that the away team wins, 0 to 100. |
| `away_team_chance_loss` | Float64 | ESPN's projected chance that the away team loses, 0 to 100; null when ESPN does not send it. |
| `home_team_game_projection` | Float64 | ESPN's projected chance that the home team wins, 0 to 100. |
| `home_team_chance_loss` | Float64 | ESPN's projected chance that the home team loses, 0 to 100; null when ESPN does not send it. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404 for the game, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.mlb import espn_mlb_betting
betting = espn_mlb_betting(game_id=401472391)
print({part: frame.shape for part, frame in betting.items()})

# Pipeline next step (one line)

betting["pickcenter"].select("provider_name", "details", "over_under")
```

### espn_mlb_calendar {#espn_mlb_calendar}

`espn_mlb_calendar(season: 'int | None' = None, ondays: 'bool | None' = None, return_as_pandas: 'bool' = False, **kwargs: 'object') -> 'pl.DataFrame | pd.DataFrame'`

espn_mlb_calendar - look up the MLB game-day calendar for a season.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int` | `None` | Season year (e.g. 2024). |
| `ondays` | `bool` | `None` | When True, returns the date-only list ESPN exposes; when False, returns a one-row-per-date frame with `eventDate` plus parsed year/month/day. |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe. |

**Returns**

Polars dataframe of valid game dates.

| col_name | type | description |
|---|---|---|
| `event_date` | String | Event date-time in ISO 8601 (e.g. '2017-07-11T00:00:00Z'). |
| `year` | Int64 | Season (4-digit year). |
| `month` | Int64 | Month of the game day, as an integer (1-12). |
| `day` | Int64 | Day of the month of the game day, as an integer. |
| `season` | Int64 | Season year. |

**Example**

```python
from sportsdataverse.mlb import espn_mlb_calendar
cal = espn_mlb_calendar(season=2024)
print(cal.shape)
cal.head()
```

### espn_mlb_game_all {#espn_mlb_game_all}

`espn_mlb_game_all(game_id: 'int | str', return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'dict[str, Any]'`

Pull one MLB game's play-by-play, team box and player box from one ESPN request.

The baseballr table of the same name (`baseballr::espn_mlb_game_all`): a single `summary`
fetch, returned as the three frames `espn_mlb_pbp`, `espn_mlb_team_box` and
`espn_mlb_player_box` return one request each.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int \| str` |  | ESPN game (event) id, from `espn_mlb_schedule` or `espn_mlb_scoreboard`. |
| `return_as_pandas` | `bool` | `False` | Return pandas frames instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

baseballr's list names as keys: `"Plays"` (the play-by-play), `"Team"` (the team box) and `"Player"` (the player box). A part ESPN has no data for is a zero-row frame with its documented columns (baseballr gives `NULL`).

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404 for the game, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.mlb import espn_mlb_game_all
game = espn_mlb_game_all(game_id=401569534)
print(game["Plays"].shape, game["Team"].shape, game["Player"].shape)

# Pipeline next step (one line)

game["Team"].select("team_abbreviation", "batting_hits", "team_score")
```

### espn_mlb_game_info {#espn_mlb_game_info}

`espn_mlb_game_info(game_id: 'int | str', return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

Pull one MLB game's venue, attendance, duration and umpires.

The baseballr table of the same name (`baseballr::espn_mlb_game_info`), plus the left and
right field umpires of a postseason game, which baseballr leaves out.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int \| str` |  | ESPN game (event) id, from `espn_mlb_schedule` or `espn_mlb_scoreboard`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

One row: `game_id`, the venue's id, name, city and state, `attendance`, `game_duration` (`"3:42"`, hours and minutes) and one column per umpire, null for a position ESPN does not list. `game_id` and `venue_id` are `Int64`.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | ESPN game (event) id. |
| `venue_id` | Int64 | ESPN venue id of the ballpark. |
| `venue_name` | String | Full name of the ballpark, e.g. Wrigley Field. |
| `venue_city` | String | City of the ballpark. |
| `venue_state` | String | State or province of the ballpark. |
| `attendance` | Int32 | Announced attendance; null when ESPN has none. |
| `game_duration` | String | Length of the game as hours:minutes text, e.g. 2:30. |
| `home_plate_umpire` | String | Name of the home plate umpire, as ESPN lists the game's officials; null when it lists none. |
| `first_base_umpire` | String | Name of the first base umpire, as ESPN lists the game's officials; null when it lists none. |
| `second_base_umpire` | String | Name of the second base umpire, as ESPN lists the game's officials; null when it lists none. |
| `third_base_umpire` | String | Name of the third base umpire, as ESPN lists the game's officials; null when it lists none. |
| `left_field_umpire` | String | Name of the left field umpire; only postseason and other six-umpire games have one. |
| `right_field_umpire` | String | Name of the right field umpire; only postseason and other six-umpire games have one. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404 for the game, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.mlb import espn_mlb_game_info
info = espn_mlb_game_info(game_id=401701044)
print(info.shape)

# Pipeline next step (one line)

info.select("venue_name", "attendance", "home_plate_umpire")
```

### espn_mlb_game_player_box {#espn_mlb_game_player_box}

`espn_mlb_game_player_box(event_id: 'int | str', team_id: 'int | str', athlete_id: 'int | str', stat_type: 'int' = 0, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

Pull every stat ESPN keeps for one player in one MLB game, one row per stat.

The baseballr table of the same name (`baseballr::espn_mlb_game_player_box`), over ESPN's Core v2
route. `espn_mlb_player_box` has every player of the game in one request, with fewer stats.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `event_id` | `int \| str` |  | ESPN game (event) id, from `espn_mlb_scoreboard`. |
| `team_id` | `int \| str` |  | ESPN team id of one of the game's two teams. |
| `athlete_id` | `int \| str` |  | ESPN athlete id, from `espn_mlb_player_box`. |
| `stat_type` | `int` | `0` | ESPN statistics split; 0 is the game. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

One row per stat, grouped by `category_name` (`"batting"`, `"pitching"`, `"fielding"`), the number in `value` and ESPN's text in `display_value`. Every id is `Int64`.

| col_name | type | description |
|---|---|---|
| `league` | String | ESPN league slug of the request: mlb or college-baseball. |
| `event_id` | Int64 | ESPN game (event) id. |
| `team_id` | Int64 | ESPN team id of the team asked for. |
| `athlete_id` | Int64 | ESPN athlete id of the player. |
| `stat_type` | Int32 | Statistics split asked for (stat_type); 0 is the game's own line. |
| `category_name` | String | Key of the stat's group: batting, pitching or fielding. |
| `category_display` | String | Display name of the stat's group, e.g. Batting. |
| `stat_name` | String | ESPN's key of the stat, e.g. hitByPitch. |
| `stat_abbrev` | String | Abbreviation of the stat, e.g. HBP. |
| `stat_display` | String | Display name of the stat, e.g. Hit By Pitch. |
| `value` | Float64 | The player's value of the stat in the game. |
| `display_value` | String | The same value as ESPN displays it, as text. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404 for the player and game, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.mlb import espn_mlb_game_player_box
box = espn_mlb_game_player_box(event_id=401701044, team_id=10, athlete_id=33192)
print(box.shape)

# Pipeline next step (one line)

box.filter(pl.col("category_name") == "batting").select("stat_display", "display_value")
```

### espn_mlb_game_probables {#espn_mlb_game_probables}

`espn_mlb_game_probables(game_id: 'int | str', return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

Pull one MLB game's probable starting pitchers.

The baseballr table of the same name (`baseballr::espn_mlb_game_probables`), from the
`summary` header.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int \| str` |  | ESPN game (event) id, from `espn_mlb_schedule` or `espn_mlb_scoreboard`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

One row per probable pitcher (two for most games): the game and season, the team and `home_away`, and the pitcher's `athlete_id`, names, jersey, position, throwing hand and headshot. Every id is `Int64`. A zero-row frame with the documented columns when ESPN names none.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | ESPN game (event) id. |
| `season` | Int32 | Season (four-digit year) of the game, from the summary header. |
| `season_type` | Int32 | ESPN season type of the game: 1 preseason, 2 regular season, 3 postseason. |
| `team_id` | Int64 | ESPN team id of the pitcher's team. |
| `team_abbreviation` | String | Abbreviation of the pitcher's team, e.g. CHC. |
| `team_display_name` | String | Full name of the pitcher's team, e.g. Chicago Cubs. |
| `home_away` | String | Side the pitcher's team plays on: home or away. |
| `athlete_id` | Int64 | ESPN athlete id of the probable starting pitcher. |
| `athlete_full_name` | String | Full name of the probable starting pitcher. |
| `athlete_display_name` | String | Display name of the probable starting pitcher. |
| `athlete_short_name` | String | Short name of the probable starting pitcher, e.g. S. Imanaga. |
| `jersey` | String | Jersey number of the pitcher, as text. |
| `position` | String | Listed position abbreviation of the pitcher: SP or RP. |
| `throws` | String | Throwing hand of the pitcher: L or R. |
| `headshot_href` | String | URL of the pitcher's ESPN headshot. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404 for the game, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.mlb import espn_mlb_game_probables
probables = espn_mlb_game_probables(game_id=401569534)
print(probables.shape)

# Pipeline next step (one line)

probables.select("team_abbreviation", "athlete_display_name", "throws")
```

### espn_mlb_game_rosters {#espn_mlb_game_rosters}

`espn_mlb_game_rosters(game_id: 'int', raw: 'bool' = False, return_as_pandas: 'bool' = False, **kwargs: 'object') -> 'pl.DataFrame | _pd.DataFrame | dict[str, object]'`

espn_mlb_game_rosters - pull the active game rosters for both teams.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int` |  | ESPN game id. |
| `raw` | `bool` | `False` | When True, returns `{"competitors": [...], "rows": [...]}`: the competitor items and one dict per roster entry with the documented columns, read from the entry only (no athlete fetch; `athlete_id` is the entry's `playerId`, else the id in its athlete `$ref`; it and `game_position_id` are ints). |
| `return_as_pandas` | `bool` | `False` | When True, returns a pandas dataframe; otherwise polars. |

**Returns**

One row per (game × team × athlete) with columns `game_id, team_id, home_away, athlete_id, athlete_full_name, athlete_jersey, athlete_position_id, athlete_position_abbreviation, athlete_position_name, game_position_id, athlete_starter`; zero rows with those columns when ESPN lists no competitor roster entry.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | ESPN game (event) id the roster belongs to. |
| `team_id` | Int64 | ESPN team id of the competitor whose roster the row comes from. |
| `home_away` | String | Whether the row's team is the home or the away side of the game ("home" / "away"). |
| `athlete_id` | Int64 | ESPN athlete id, from the roster entry's playerId (else the id in its athlete $ref). |
| `athlete_full_name` | String | The athlete's full name, from their ESPN athlete record (the roster entry carries only a short name). |
| `athlete_jersey` | String | The athlete's jersey number as text, from their ESPN athlete record. |
| `athlete_position_id` | Int64 | ESPN position id of the athlete's listed position on their athlete record, i.e. their season position, not necessarily where they played in this game (see game_position_id). |
| `athlete_position_abbreviation` | String | Abbreviation of the athlete's listed (season) position on their athlete record, e.g. RF or SS. |
| `athlete_position_name` | String | Name of the athlete's listed (season) position on their athlete record, e.g. Right Field. |
| `game_position_id` | Int64 | ESPN position id the player entered this game at, from the roster entry's own position $ref (e.g. 8 for a center fielder; 11 is a pinch hitter and 12 a pinch runner). It is the entry position only, not any later move in the game; differs from athlete_position_id when they played out of their listed position. |
| `athlete_starter` | Boolean | Whether the athlete started this game, from the roster entry. |

**Raises**

| Exception | Description |
|---|---|
| `AssetFetchError` | A competitors, roster or athlete fetch failed (not a 404). |
| `NoDataError` | The competitors resource answered 404, or roster entries exist but no athlete record could be read (every athlete `$ref` 404'd, or no entry carries one). |

**Example**

```python
from sportsdataverse.mlb import espn_mlb_game_rosters
ros = espn_mlb_game_rosters(game_id=401569461)
print(ros.shape)
ros.group_by("home_away").len()
```

### espn_mlb_game_team_records {#espn_mlb_game_team_records}

`espn_mlb_game_team_records(event_id: 'int | str', team_id: 'int | str', return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

Pull the win-loss records ESPN attaches to one team in one MLB game.

The baseballr table of the same name (`baseballr::espn_mlb_game_team_records`), over ESPN's Core v2
route.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `event_id` | `int \| str` |  | ESPN game (event) id, from `espn_mlb_scoreboard`. |
| `team_id` | `int \| str` |  | ESPN team id of one of the game's two teams. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

One row per record (overall, home, road where ESPN keeps them): its names, the `summary` (`"8-6"`) and the win percentage in `value`. In a postseason game the records are the postseason's. Every id is `Int64`.

| col_name | type | description |
|---|---|---|
| `league` | String | ESPN league slug of the request: mlb or college-baseball. |
| `event_id` | Int64 | ESPN game (event) id. |
| `team_id` | Int64 | ESPN team id of the team asked for. |
| `record_id` | Int64 | ESPN's id of the record entry. |
| `name` | String | ESPN's name of the record, e.g. overall, Home or Road. |
| `abbreviation` | String | Abbreviation ESPN gives the record, when it has one. |
| `display_name` | String | Display name of the record, e.g. Record Year To Date. |
| `short_display_name` | String | Short display name of the record, e.g. YTD, HOME or AWAY. |
| `type` | String | Split the record covers: total, home or road. |
| `summary` | String | Win-loss record, e.g. 8-6. |
| `value` | Float64 | Winning percentage of the record, 0 to 1. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404 for the team and game, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.mlb import espn_mlb_game_team_records
records = espn_mlb_game_team_records(event_id=401701044, team_id=10)
print(records.shape)

# Pipeline next step (one line)

records.select("name", "summary", "value")
```

### espn_mlb_game_team_roster_entry {#espn_mlb_game_team_roster_entry}

`espn_mlb_game_team_roster_entry(event_id: 'int | str', team_id: 'int | str', athlete_id: 'int | str', return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

Pull one player's roster entry for one MLB game: starter, active, period entered.

The baseballr table of the same name (`baseballr::espn_mlb_game_team_roster_entry`), over ESPN's
Core v2 route.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `event_id` | `int \| str` |  | ESPN game (event) id, from `espn_mlb_scoreboard`. |
| `team_id` | `int \| str` |  | ESPN team id of one of the game's two teams. |
| `athlete_id` | `int \| str` |  | ESPN athlete id, from `espn_mlb_player_box`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

One row: `active`, `starter`, `period` (the inning the player entered), `did_not_play` with its `reason`, `ejected`, `for_player_id` (the player replaced, 0 for a starter), the jersey and name, and ESPN's athlete and position links. A field ESPN does not send is null. Every id is `Int64`.

| col_name | type | description |
|---|---|---|
| `league` | String | ESPN league slug of the request: mlb or college-baseball. |
| `event_id` | Int64 | ESPN game (event) id. |
| `team_id` | Int64 | ESPN team id of the team asked for. |
| `athlete_id` | Int64 | ESPN athlete id asked for. |
| `player_id` | Int64 | ESPN id of the player on the roster entry (playerId). |
| `period` | Int32 | Inning ESPN lists for the entry (1 for a starter). |
| `active` | Boolean | True when ESPN lists the player as active for the game. |
| `starter` | Boolean | True when the player started the game. |
| `did_not_play` | Boolean | True when ESPN marks the player as not having played; null when it does not say. |
| `reason` | String | Reason ESPN gives for a player who did not play. |
| `ejected` | Boolean | True when the player was ejected; null when ESPN does not say. |
| `for_player_id` | Int64 | ESPN athlete id of the player this one replaced; 0 for a starter. |
| `jersey` | String | Jersey number on the roster entry, as text; often null. |
| `display_name` | String | Display name on the roster entry (a surname, e.g. Judge). |
| `athlete_ref` | String | ESPN Core v2 URL of the player's season page. |
| `position_ref` | String | ESPN Core v2 URL of the position the player held. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404 for the player and game, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.mlb import espn_mlb_game_team_roster_entry
entry = espn_mlb_game_team_roster_entry(event_id=401701044, team_id=10, athlete_id=33192)
print(entry.shape)

# Pipeline next step (one line)

entry.select("display_name", "starter", "period")
```

### espn_mlb_game_team_score {#espn_mlb_game_team_score}

`espn_mlb_game_team_score(event_id: 'int | str', team_id: 'int | str', return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

Pull one team's score in one MLB game.

The baseballr table of the same name (`baseballr::espn_mlb_game_team_score`), over ESPN's Core v2
route.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `event_id` | `int \| str` |  | ESPN game (event) id, from `espn_mlb_scoreboard`. |
| `team_id` | `int \| str` |  | ESPN team id of one of the game's two teams. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

One row: the score in `value` and `display_value`, `winner`, and the `source_id` and `source_description` of the feed ESPN took it from. Every id is `Int64`.

| col_name | type | description |
|---|---|---|
| `league` | String | ESPN league slug of the request: mlb or college-baseball. |
| `event_id` | Int64 | ESPN game (event) id. |
| `team_id` | Int64 | ESPN team id of the team asked for. |
| `value` | Float64 | Runs the team scored in the game. |
| `display_value` | String | The team's runs as ESPN displays them, as text. |
| `winner` | Boolean | True when the team won the game. |
| `source_id` | Int64 | ESPN's id of the source the score came from. |
| `source_description` | String | Name of the source the score came from, e.g. feed. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404 for the team and game, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.mlb import espn_mlb_game_team_score
score = espn_mlb_game_team_score(event_id=401701044, team_id=10)
print(score.shape)

# Pipeline next step (one line)

score.select("team_id", "value", "winner")
```

### espn_mlb_pbp {#espn_mlb_pbp}

`espn_mlb_pbp(game_id: 'int', raw: 'bool' = False, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'Union[pl.DataFrame, pd.DataFrame, Dict[str, Any]]'`

espn_mlb_pbp - pull one MLB game's play-by-play from ESPN's `summary` endpoint.

The baseballr table of the same name (`baseballr::espn_mlb_pbp`): one row per pitch and play
event, with every play field ESPN sends flattened to a column, the home and away teams and the

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int` |  | ESPN game id (the "event id"), from `espn_mlb_schedule`. |
| `raw` | `bool` | `False` | Return the full summary payload (a dict) instead of the play-by-play frame. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

One row per play event, in ESPN's order. The columns are ESPN's play fields, flattened and snake-cased the way baseballr names them (`pitch_type_text`, `pitch_coordinate_x`, `period_number`, `on_first_athlete_id` ...); `type` lists the play's participants' roles in order (`pitcher`, `batter`, `onFirst` ...) and `athlete_id_1` - `athlete_id_5` are the first five of them (the pitcher is first; on a pitch with no batter listed the second is a runner); then the `home_team_*` and `away_team_*` columns and `game_id`, `season`, `season_type`, `game_date`, `game_date_time`. A zero-row frame with the documented columns when ESPN has no plays for the game. With `raw=True`, the summary payload's dict (top-level keys such as `header`, `boxscore`, `plays`, `winprobability`, `pickcenter`).

| col_name | type | description |
|---|---|---|
| `id` | Int64 | ESPN play id: unique within the game, it orders the plays and joins alternative_play. |
| `sequence_number` | String | ESPN's sequence number of the play event in the game, as text. |
| `text` | String | ESPN's description of the play event, e.g. Strike 1 Looking or Goldschmidt singled to left. |
| `away_score` | Int32 | Away team's runs after the play event. |
| `home_score` | Int32 | Home team's runs after the play event. |
| `scoring_play` | Boolean | True when a run scored on the play event. |
| `score_value` | Int32 | Runs that scored on the play event. |
| `wallclock` | String | UTC time ESPN logged the play event, ISO 8601 text. |
| `at_bat_id` | Int64 | ESPN id of the plate appearance the play event belongs to; every pitch of one at-bat shares it. |
| `summary_type` | String | ESPN's one-letter play summary code: P a pitch, A the start of an at-bat, I the start of an inning, S / N / C a play result; null on the end-of-at-bat and end-of-inning markers. |
| `outs` | Int32 | ESPN's outs value on the play event, as sent. Not a reliable running count, as it can fall within a half-inning. |
| `type` | List | Roles of the play's participants in ESPN's order (pitcher first, then batter, onFirst, onSecond, onThird); athlete_id_1 - athlete_id_5 are the first five of them. |
| `bat_order` | Int32 | Batting-order spot of the batter at the plate, 1-9. |
| `at_bat_pitch_number` | Int32 | Pitch number within the at-bat. |
| `pitch_velocity` | Int32 | Pitch speed in miles per hour (MLB only). |
| `alternative_play` | String | ESPN play id of the related play event ESPN pairs with this one (the play result behind a pitch, or the reverse). |
| `trajectory` | String | Batted-ball trajectory code on a ball in play (G ground ball, L line drive, F fly ball, P pop-up). |
| `type_id` | Int64 | ESPN's id of the play-event type. |
| `type_text` | String | Play-event type as text, e.g. Strike Looking, Single, Start Inning. |
| `type_type` | String | Play-event type slug, e.g. strike-looking, single, start-inning, play-result. |
| `type_alternative_text` | String | ESPN's alternative text for the play-event type. |
| `type_abbreviation` | String | Play-event type abbreviation. |
| `period_type` | String | Half of the inning: Top or Bottom. |
| `period_number` | Int32 | The inning (10 and up in extra innings). |
| `period_display_value` | String | Half-inning label, e.g. Top 1st or Bottom 12th. |
| `team_id` | Int64 | ESPN team id of the team at bat. |
| `pitch_count_balls` | Int32 | Balls in the count when the pitch was thrown. |
| `pitch_count_strikes` | Int32 | Strikes in the count when the pitch was thrown. |
| `result_count_balls` | Int32 | Balls in the count after the pitch. |
| `result_count_strikes` | Int32 | Strikes in the count after the pitch. |
| `bats_type` | String | Side the batter hit from: LEFT or RIGHT. |
| `bats_abbreviation` | String | Abbreviation of the side the batter hit from: L or R. |
| `bats_display_value` | String | Side the batter hit from, as displayed: Left or Right. |
| `pitch_coordinate_x` | Int32 | Horizontal position of the pitch in ESPN's strike-zone grid. |
| `pitch_coordinate_y` | Int32 | Vertical position of the pitch in ESPN's strike-zone grid. |
| `pitch_type_id` | Int64 | ESPN's id of the pitch type (MLB only). |
| `pitch_type_text` | String | Pitch type, e.g. Four-seam FB, Slider (MLB only). |
| `pitch_type_abbreviation` | String | Pitch type abbreviation, e.g. FF, SL (MLB only). |
| `alternative_type_id` | Int64 | ESPN's id of the event type of the alternative_play event. |
| `alternative_type_text` | String | Event type of the alternative_play event, as text. |
| `alternative_type_abbreviation` | String | Event-type abbreviation of the alternative_play event. |
| `alternative_type_alternative_text` | String | ESPN's alternative text for the alternative_play event's type. |
| `alternative_type_type` | String | Event-type slug of the alternative_play event, e.g. ball, strike-swinging. |
| `hit_coordinate_x` | Int32 | Horizontal position of the batted ball in ESPN's field grid. |
| `hit_coordinate_y` | Int32 | Vertical position of the batted ball in ESPN's field grid. |
| `on_first_athlete_id` | Int64 | ESPN athlete id of the runner on first base. |
| `on_second_athlete_id` | Int64 | ESPN athlete id of the runner on second base. |
| `on_third_athlete_id` | Int64 | ESPN athlete id of the runner on third base. |
| `play_id` | Int64 | The play's ESPN id again (id), as baseballr carries it beside the participant ids. |
| `athlete_id_1` | Int64 | ESPN athlete id of the play's first participant: the pitcher. |
| `athlete_id_2` | Int64 | ESPN athlete id of the play's second participant: the batter, or a runner on a play with no batter listed. |
| `athlete_id_3` | Int64 | ESPN athlete id of the play's third participant, usually the first base runner listed (see type). |
| `athlete_id_4` | Int64 | ESPN athlete id of the play's fourth participant, usually the second base runner listed (see type). |
| `athlete_id_5` | Int64 | ESPN athlete id of the play's fifth participant, usually the third base runner listed (see type). |
| `home_team_id` | Int64 | ESPN team id of the home team. |
| `home_team_mascot` | String | Nickname of the home team, e.g. Cubs. |
| `home_team_name` | String | City or school of the home team, e.g. Chicago. |
| `home_team_abbrev` | String | Abbreviation of the home team, e.g. CHC. |
| `home_team_logo` | String | URL of the home team's logo. |
| `home_team_logo_dark` | String | URL of the home team's logo for dark backgrounds. |
| `home_team_full_name` | String | Full name of the home team, e.g. Chicago Cubs. |
| `home_team_color` | String | Primary color of the home team, hex without the leading #. |
| `home_team_alternate_color` | String | Alternate color of the home team, hex without the leading #. |
| `home_team_score` | Int32 | Runs of the home team in the game header, final once the game is over. |
| `home_team_winner` | Boolean | True when the home team won the game. |
| `home_team_record` | String | Overall win-loss record of the home team, as the summary header gives it (e.g. 34-37). |
| `away_team_id` | Int64 | ESPN team id of the away team. |
| `away_team_mascot` | String | Nickname of the away team, e.g. Cubs. |
| `away_team_name` | String | City or school of the away team, e.g. Chicago. |
| `away_team_abbrev` | String | Abbreviation of the away team, e.g. CHC. |
| `away_team_logo` | String | URL of the away team's logo. |
| `away_team_logo_dark` | String | URL of the away team's logo for dark backgrounds. |
| `away_team_full_name` | String | Full name of the away team, e.g. Chicago Cubs. |
| `away_team_color` | String | Primary color of the away team, hex without the leading #. |
| `away_team_alternate_color` | String | Alternate color of the away team, hex without the leading #. |
| `away_team_score` | Int32 | Runs of the away team in the game header, final once the game is over. |
| `away_team_winner` | Boolean | True when the away team won the game. |
| `away_team_record` | String | Overall win-loss record of the away team, as the summary header gives it (e.g. 34-37). |
| `game_id` | Int64 | ESPN game (event) id. |
| `season` | Int32 | Season (four-digit year) of the game, from the summary header. |
| `season_type` | Int32 | ESPN season type of the game: 1 preseason, 2 regular season, 3 postseason (MLB); ESPN files the college postseason under other types (the 2024 Men's College World Series final is 6). |
| `game_date` | Date | US/Eastern calendar date of the scheduled first pitch. |
| `game_date_time` | Datetime | Scheduled first pitch, US/Eastern. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404 for the game, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.mlb import espn_mlb_pbp
pbp = espn_mlb_pbp(game_id=401569534)
print(pbp.shape)

# The raw payload (what this function returned before it parsed the plays)

game = espn_mlb_pbp(game_id=401569534, raw=True)
sorted(game.keys())

# Pipeline next step (one line)

import polars as pl
pbp.filter(pl.col("type_type") == "play-result").select("period_display_value", "text")
```

### espn_mlb_player_box {#espn_mlb_player_box}

`espn_mlb_player_box(game_id: 'int | str', return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

Pull one MLB game's player box score from ESPN's `summary` endpoint.

The baseballr table of the same name (`baseballr::espn_mlb_player_box`): one row per athlete
and side, batters then pitchers for the first team listed, then the second team. One request.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int \| str` |  | ESPN game (event) id, from `espn_mlb_schedule` or `espn_mlb_scoreboard`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

The game header, `stat_group` (`batting` or `pitching`), the team and athlete identity, `starter`, `bat_order` and `active`, then ESPN's box-score columns as text: `h_ab`, `ab`, `r`, `h`, `rbi`, `hr`, `bb`, `k`, `number_p`, `avg`, `obp`, `slg` for batters and `ip`, `er`, `pc_st`, `era`, `pc` for pitchers (a pitcher's `h` / `r` / `bb` / `k` / `hr` are the ones he allowed). A two-way player has one row per side. A zero-row frame with the documented columns when ESPN lists no athletes for the game.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | ESPN game (event) id. |
| `season` | Int32 | Season (four-digit year) of the game, from the summary header. |
| `season_type` | Int32 | ESPN season type of the game: 1 preseason, 2 regular season, 3 postseason (MLB); ESPN files the college postseason under other types (the 2024 Men's College World Series final is 6). |
| `game_date` | Date | US/Eastern calendar date of the scheduled first pitch. |
| `game_date_time` | Datetime | Scheduled first pitch, US/Eastern. |
| `stat_group` | String | Which side of the box score the row reports: batting or pitching. A two-way player has one row for each. |
| `team_id` | Int64 | ESPN team id of the athlete's team. |
| `team_name` | String | Team nickname, e.g. Cardinals. |
| `team_abbreviation` | String | Team abbreviation, e.g. STL. |
| `team_display_name` | String | Full team name, e.g. St. Louis Cardinals. |
| `athlete_id` | Int64 | ESPN athlete id of the player the row reports. |
| `athlete_display_name` | String | Athlete's full name. |
| `athlete_short_name` | String | Athlete's short name, e.g. N. Arenado. |
| `athlete_position_name` | String | Position the athlete played in the game, e.g. Third Base or Pitcher. |
| `athlete_position_abbreviation` | String | Abbreviation of the position the athlete played, e.g. 3B or P. |
| `starter` | Boolean | True when the athlete started the game (on the batting side, was in the starting lineup). |
| `bat_order` | Int32 | Spot in the batting order, 1-9; a substitute takes the spot of the player they replaced. Null on pitching rows. |
| `active` | Boolean | ESPN's active flag for the athlete's box-score entry. |
| `h_ab` | String | Batting: hits and at-bats as text, e.g. 2-4. |
| `ab` | String | Batting: at-bats. |
| `r` | String | Runs: scored by the batter on a batting row, allowed by the pitcher on a pitching row. |
| `h` | String | Hits: by the batter on a batting row, allowed by the pitcher on a pitching row. |
| `rbi` | String | Batting: runs batted in. |
| `hr` | String | Home runs: hit by the batter on a batting row, allowed by the pitcher on a pitching row. |
| `bb` | String | Walks: drawn by the batter on a batting row, issued by the pitcher on a pitching row. |
| `k` | String | Strikeouts: by the batter on a batting row, by the pitcher on a pitching row. |
| `number_p` | String | Batting: pitches the batter saw (ESPN's #P). |
| `avg` | String | Batting: the batter's season batting average through the game, ESPN's display text (e.g. .286). |
| `obp` | String | Batting: the batter's season on-base percentage through the game. |
| `slg` | String | Batting: the batter's season slugging percentage through the game. |
| `ip` | String | Pitching: innings pitched, in ESPN's thirds notation (6.1 = six and one third). |
| `er` | String | Pitching: earned runs allowed. |
| `pc_st` | String | Pitching: pitches and strikes thrown, e.g. 95-58. |
| `era` | String | Pitching: the pitcher's season ERA through the game. |
| `pc` | String | Pitching: pitches thrown. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404 for the game, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.mlb import espn_mlb_player_box
player_box = espn_mlb_player_box(game_id=401569534)
print(player_box.shape)

# Pipeline next step (one line)

import polars as pl
player_box.filter(pl.col("stat_group") == "pitching").select("athlete_display_name", "ip", "k")
```

### espn_mlb_player_stats {#espn_mlb_player_stats}

`espn_mlb_player_stats(athlete_id: 'int', season: 'int', *, season_type: 'str' = 'regular', total: 'bool' = False, raw: 'bool' = False, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame | dict[str, Any]'`

Pull an MLB athlete's ESPN **season** stat line as one wide row.

See `sportsdataverse.wbb.espn_wbb_player_stats` for full
documentation of the wide return shape, the `{category}_{stat}` stat
columns (for baseball: `batting_*`, `pitching_*`, `fielding_*`),
the athlete / team metadata blocks, and the `season_type` / `total`
parameters. For the richer multi-category web-v3 payload use
`sportsdataverse.mlb.espn_mlb_player_stats_v3`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `athlete_id` | `int` |  | ESPN MLB athlete identifier (e.g. `33192` for Aaron Judge). |
| `season` | `int` |  | Season year, used in the core-v2 path. |
| `season_type` | `str` | `'regular'` | `"regular"` (type 2) or `"postseason"` (type 3). |
| `total` | `bool` | `False` | Forward-compat totals passthrough. |
| `raw` | `bool` | `False` | If True, returns the raw core-v2 statistics JSON dict. |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas DataFrame; else polars. |

**Returns**

A single-row wide DataFrame (polars by default). When `raw=True` returns the raw statistics JSON `dict`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year. |
| `season_type` | String | Season-type id. |
| `total` | Boolean | Total. |
| `athlete_id` | Int64 | Unique ESPN athlete identifier. |
| `athlete_uid` | String | Athlete uid. |
| `athlete_guid` | String | Athlete guid. |
| `athlete_type` | String | Athlete type. |
| `first_name` | String | Player first name. |
| `last_name` | String | Player last name. |
| `full_name` | String | Player's full name. |
| `display_name` | String | Display name. |
| `short_name` | String | Short display name. |
| `weight` | Float64 | Weight in pounds. |
| `display_weight` | String | Display weight. |
| `height` | Float64 | Height (feet and inches). |
| `display_height` | String | Display height. |
| `age` | Int64 | Player age (in years). |
| `date_of_birth` | String | Date of birth. |
| `jersey` | String | Jersey number worn by the player. |
| `slug` | String | URL-safe identifier. |
| `active` | Boolean | Whether the player is currently active. |
| `position_id` | Int64 | Unique position identifier. |
| `position_name` | String | Position name. |
| `position_display_name` | String | Position display name. |
| `position_abbreviation` | String | Position abbreviation. |
| `college_name` | String |  |
| `status_id` | Int64 | Status id. |
| `status_name` | String | Game status (e.g. 'STATUS_FINAL'). |
| `batting_games_played` | Float64 | Team batting: batting games played. |
| `batting_team_games_played` | Float64 | Team batting: batting team games played. |
| `batting_hit_by_pitch` | Float64 | Team batting: batting hit by pitch. |
| `batting_ground_balls` | Float64 | Team batting: batting ground balls. |
| `batting_strikeouts` | Float64 | Team batting: batting strikeouts. |
| `batting_rb_is` | Float64 | Team batting: batting rb is. |
| `batting_sac_hits` | Float64 | Team batting: batting sac hits. |
| `batting_hits` | Float64 | Team batting: batting hits. |
| `batting_stolen_bases` | Float64 | Team batting: batting stolen bases. |
| `batting_walks` | Float64 | Team batting: batting walks. |
| `batting_catcher_interference` | Float64 | Team batting: batting catcher interference. |
| `batting_runs` | Float64 | Team batting: batting runs. |
| `batting_gid_ps` | Float64 | Team batting: batting gid ps. |
| `batting_sac_flies` | Float64 | Team batting: batting sac flies. |
| `batting_at_bats` | Float64 | Team batting: batting at bats. |
| `batting_home_runs` | Float64 | Team batting: batting home runs. |
| `batting_grand_slam_home_runs` | Float64 | Team batting: batting grand slam home runs. |
| `batting_runners_left_on_base` | Float64 | Team batting: batting runners left on base. |
| `batting_triples` | Float64 | Team batting: batting triples. |
| `batting_game_winning_rb_is` | Float64 | Team batting: batting game winning rb is. |
| `batting_intentional_walks` | Float64 | Team batting: batting intentional walks. |
| `batting_doubles` | Float64 | Team batting: batting doubles. |
| `batting_fly_balls` | Float64 | Team batting: batting fly balls. |
| `batting_caught_stealing` | Float64 | Team batting: batting caught stealing. |
| `batting_pitches` | Float64 | Team batting: batting pitches. |
| `batting_games_started` | Float64 | Team batting: batting games started. |
| `batting_pinch_at_bats` | Float64 | Team batting: batting pinch at bats. |
| `batting_pinch_hits` | Float64 | Team batting: batting pinch hits. |
| `batting_player_rating` | Float64 | Team batting: batting player rating. |
| `batting_is_qualified` | Float64 | Team batting: batting is qualified. |
| `batting_is_qualified_steals` | Float64 | Team batting: batting is qualified steals. |
| `batting_total_bases` | Float64 | Team batting: batting total bases. |
| `batting_plate_appearances` | Float64 | Team batting: batting plate appearances. |
| `batting_projected_home_runs` | Float64 | Team batting: batting projected home runs. |
| `batting_extra_base_hits` | Float64 | Team batting: batting extra base hits. |
| `batting_runs_created` | Float64 | Team batting: batting runs created. |
| `batting_avg` | Float64 | Team batting: batting average. |
| `batting_pinch_avg` | Float64 | Team batting: batting pinch avg. |
| `batting_slug_avg` | Float64 | Team batting: batting slug avg. |
| `batting_secondary_avg` | Float64 | Team batting: batting secondary avg. |
| `batting_on_base_pct` | Float64 | Team batting: batting on base pct. |
| `batting_ops` | Float64 | Team batting: batting ops. |
| `batting_ground_to_fly_ratio` | Float64 | Team batting: batting ground to fly ratio. |
| `batting_runs_created_per27_outs` | Float64 | Bill James Runs Created per 27 outs, estimating how many runs a lineup of this batter would score per game. |
| `batting_batter_rating` | Float64 | Team batting: batting batter rating. |
| `batting_at_bats_per_home_run` | Float64 | Team batting: batting at bats per home run. |
| `batting_stolen_base_pct` | Float64 | Team batting: batting stolen base pct. |
| `batting_pitches_per_plate_appearance` | Float64 | Team batting: batting pitches per plate appearance. |
| `batting_isolated_power` | Float64 | Team batting: batting isolated power. |
| `batting_walk_to_strikeout_ratio` | Float64 | Team batting: batting walk to strikeout ratio. |
| `batting_walks_per_plate_appearance` | Float64 | Team batting: batting walks per plate appearance. |
| `batting_secondary_avg_minus_ba` | Float64 | Team batting: batting secondary avg minus ba. |
| `batting_runs_produced` | Float64 | Team batting: batting runs produced. |
| `batting_runs_ratio` | Float64 | Team batting: batting runs ratio. |
| `batting_patience_ratio` | Float64 | Ratio of walks to strikeouts, measuring a batter's plate discipline and ability to work counts. |
| `batting_bipa` | Float64 | Batting average on balls in the air (fly balls and line drives), measuring in-play success on airborne contact. |
| `batting_mlb_rating` | Float64 | ESPN's composite MLB rating for the batter reflecting overall offensive performance. |
| `batting_off_warbr` | Float64 | Offensive Wins Above Replacement (Baseball Reference methodology) attributable to the batter's hitting contributions. |
| `batting_warbr` | Float64 | Total Wins Above Replacement (Baseball Reference methodology) for the batter including offense and baserunning. |
| `fielding_games_played` | Float64 | Number of games in which the player appeared defensively at their position. |
| `fielding_team_games_played` | Float64 | Number of games the player's team played while the player was on the active roster. |
| `fielding_double_plays` | Float64 | Number of double plays the fielder participated in during the season. |
| `fielding_opportunities` | Float64 | Total fielding opportunities defined as putouts plus assists plus errors for the player. |
| `fielding_errors` | Float64 | Number of fielding errors charged to the player during the season. |
| `fielding_passed_balls` | Float64 | Number of pitches ruled as passed balls charged to the catcher during the season. |
| `fielding_assists` | Float64 | Number of assists recorded by the fielder when a thrown ball contributes to an out. |
| `fielding_outfield_assists` | Float64 | Number of outfield assists, recorded when an outfielder throws out a runner. |
| `fielding_pickoffs` | Float64 | Number of baserunners picked off by pitchers while this catcher was behind the plate or this fielder was at their position. |
| `fielding_putouts` | Float64 | Number of putouts recorded by the fielder where they made the final play to retire a batter or runner. |
| `fielding_outs_on_field` | Float64 | Total outs recorded across all innings the player was present on the field. |
| `fielding_triple_plays` | Float64 | Number of triple plays in which the fielder participated during the season. |
| `fielding_balls_in_zone` | Float64 | Number of batted balls that entered the fielder's defined defensive zone. |
| `fielding_extra_bases` | Float64 | Extra bases allowed by the outfielder due to errors or misplays on balls hit into their zone. |
| `fielding_outs_made` | Float64 | Total outs the fielder was directly responsible for recording during the season. |
| `fielding_hits` | Float64 | Number of hits recorded while this fielder was positioned, relevant for zone-rating calculations. |
| `fielding_total_bases` | Float64 | Total bases allowed by the outfielder on balls hit into their zone, used in advanced defensive metrics. |
| `fielding_games_started` | Float64 | Number of games the player started at their primary defensive position. |
| `fielding_catcher_third_innings_played` | Float64 | Total one-third innings played behind the plate by the catcher, expressed in thirds. |
| `fielding_catcher_caught_stealing` | Float64 | Number of opposing baserunners thrown out attempting to steal a base by this catcher. |
| `fielding_catcher_stolen_bases_allowed` | Float64 | Number of successful stolen bases allowed by the catcher during the season. |
| `fielding_catcher_earned_runs` | Float64 | Earned runs allowed while this catcher was behind the plate, used in catcher ERA calculations. |
| `fielding_is_qualified` | Float64 | Indicator flag for whether the player meets minimum innings requirements to qualify for fielding rate stats. |
| `fielding_is_qualified_catcher` | Float64 | Indicator flag for whether the catcher meets the minimum innings threshold to qualify for catcher-specific rate stats. |
| `fielding_is_qualified_pitcher` | Float64 | Indicator flag for whether the pitcher qualifies for pitcher fielding rate statistics. |
| `fielding_successful_chances` | Float64 | Total successful fielding chances defined as putouts plus assists (errors excluded). |
| `fielding_total_chances` | Float64 | Total fielding chances (putouts + assists + errors) offered to the player during the season. |
| `fielding_full_innings_played` | Float64 | Number of complete innings (three outs per side) the player appeared in the field. |
| `fielding_part_innings_played` | Float64 | Number of fractional (partial) innings the player appeared in the field, expressed as a count of thirds. |
| `fielding_fielding_pct` | Float64 | Fielding percentage calculated as successful chances divided by total chances (putouts + assists + errors). |
| `fielding_range_factor` | Float64 | Range factor per nine innings (putouts + assists) / innings * 9, measuring a fielder's defensive range. |
| `fielding_zone_rating` | Float64 | Percentage of batted balls in the fielder's defined zone that were successfully converted into outs. |
| `fielding_catcher_caught_stealing_pct` | Float64 | Percentage of opposing stolen base attempts that resulted in the catcher throwing out the runner. |
| `fielding_catcher_era` | Float64 | ERA of pitchers while this specific catcher was behind the plate over the season. |
| `fielding_def_warbr` | Float64 | Defensive Wins Above Replacement (Baseball Reference methodology) attributable to the player's fielding. |
| `team_id` | Int64 | Unique ESPN team identifier. |
| `team_uid` | String | ESPN universal team identifier (UID). |
| `team_guid` | String | ESPN team GUID. |
| `team_slug` | String | URL-safe team identifier. |
| `team_location` | String | Team city / location. |
| `team_name` | String | Team name. |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'NYY'). |
| `team_display_name` | String | Full team display name (e.g. 'New York Yankees'). |
| `team_short_display_name` | String | Short team display name. |
| `team_color` | String | Team primary color (hex, no leading '#'). |
| `team_alternate_color` | String | Team alternate color (hex). |
| `team_is_active` | Boolean | Team is active. |
| `team_logo_href` | String |  |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `season_type` is not `"regular"`/`"postseason"`. |
| `sportsdataverse.errors.NoDataError` | ESPN returned 404. |
| `sportsdataverse.errors.AssetFetchError` | The statistics, athlete or team fetch failed (403, 429, 5xx, a dead connection); only a 404 on the athlete or team node leaves those columns null. |

**Example**

```python
from sportsdataverse.mlb import espn_mlb_player_stats
df = espn_mlb_player_stats(athlete_id=33192, season=2023)
df.select(["full_name", "team_display_name", "batting_home_runs"])
```

### espn_mlb_schedule {#espn_mlb_schedule}

`espn_mlb_schedule(dates: 'int | str | None' = None, season_type: 'int | None' = None, limit: 'int' = 500, return_as_pandas: 'bool' = False, **kwargs: 'object') -> 'pl.DataFrame | pd.DataFrame'`

espn_mlb_schedule - look up the MLB schedule for a given date or season-year.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `dates` | `int` | `None` | Date filter. Either a calendar date as YYYYMMDD or a season-year (e.g. 2024). When a 4-digit year is passed, the call returns the full season slate (paginated by `limit`). |
| `season_type` | `int` | `None` | Season type — 1 = spring training, 2 = regular, 3 = postseason, 4 = all-star. |
| `limit` | `int` | `500` | Number of records to return. Default 500. |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe. If False (default), returns a polars dataframe. |

**Returns**

Polars dataframe containing the schedule. A day with no games returns a zero-row frame carrying the documented columns.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | Unique ESPN game/event identifier. |
| `date` | String | Date in YYYY-MM-DD format. |
| `season_year` | Int64 | Season year the game belongs to, from the event's season node (e.g., 2024). |
| `season_type` | Int64 | Season-type id. |
| `status_type_state` | String | Game state code from the ESPN scoreboard status, such as "pre" (scheduled), "in" (in progress) or "post" (finished). |
| `status_type_completed` | Boolean | Whether ESPN marks the game as completed. |
| `status_type_description` | String | Human-readable game status from the ESPN scoreboard (e.g., "Final", "Scheduled"). |
| `venue_id` | Int64 | MLBAM venue ID. |
| `venue_full_name` | String | Full name of the ballpark where the game is played. |
| `venue_city` | String | Venue city. |
| `venue_state` | String | Venue state / province. |
| `home_id` | Int64 | ESPN team id of the home team. |
| `home_name` | String | Home team's nickname without the location (e.g., "Yankees"). |
| `home_abbreviation` | String | Short abbreviation of the home team (e.g., "NYY"). |
| `home_display_name` | String | Home team's full display name, location plus nickname (e.g., "New York Yankees"). |
| `home_score` | String | Home team score from the ESPN scoreboard: the final score for a completed game, the live score for one in progress (string). |
| `home_winner` | Boolean | True when ESPN marks the home team as the winner of the game. |
| `away_id` | Int64 | ESPN team id of the away team. |
| `away_name` | String | Away team's nickname without the location (e.g., "Red Sox"). |
| `away_abbreviation` | String | Short abbreviation of the away team (e.g., "BOS"). |
| `away_display_name` | String | Away team's full display name, location plus nickname (e.g., "Boston Red Sox"). |
| `away_score` | String | Away team score from the ESPN scoreboard: the final score for a completed game, the live score for one in progress (string). |
| `away_winner` | Boolean | True when ESPN marks the away team as the winner of the game. |

**Example**

```python
from sportsdataverse.mlb import espn_mlb_schedule
sched = espn_mlb_schedule(dates=20240328)
print(sched.shape)
sched.select(["game_id", "home_name", "away_name", "status_type_description"]).head()

# Pull a regular-season slate from a season-year

reg = espn_mlb_schedule(dates=2024, season_type=2, limit=500)
reg.group_by("status_type_description").len().sort("len", descending=True)

# Pandas round-trip for one date

espn_mlb_schedule(dates=20240328, return_as_pandas=True).head()
```
