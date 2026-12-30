---
title: "Men's college basketball — additional Python functions — ESPN"
sidebar_label: "ESPN"
sidebar_position: 3
description: "Men's college basketball — additional Python functions — ESPN — function reference in sdv-py, the SportsDataverse Python package."
---
# Men's college basketball — additional Python functions — ESPN

### espn_mbb_calendar {#espn_mbb_calendar}

`espn_mbb_calendar(season: 'int | None' = None, ondays: 'bool | None' = None, return_as_pandas: 'bool' = False, **kwargs: 'object') -> 'pl.DataFrame | _pd.DataFrame'`

espn_mbb_calendar - look up the men's college basketball calendar for a given season

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int` | `None` | Used to define different seasons. 2002 is the earliest available season; `None` means the current season. |
| `ondays` | `boolean` | `None` | Used to return dates for calendar ondays |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe. If False, returns a polars dataframe. |

**Returns**

Polars dataframe containing calendar dates for the requested season.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year. |
| `datetime` | String | The calendar day as ESPN sends it, an ISO 8601 UTC timestamp string (e.g. 2024-11-04T08:00Z). |
| `date` | String | Date in YYYY-MM-DD format. |
| `year` | String | 4-digit year. |
| `month` | String | Month of the calendar day as a two-digit string, e.g. 11. |
| `day` | String | Day number within the month. |
| `dateURL` | String | The calendar day as YYYYMMDD, the dates= value of that day's scoreboard request. |
| `url` | String | RotoWire player page URL. |

**Raises**

| Exception | Description |
|---|---|
| `SeasonNotFoundError` | If `season` is less than 2002. |

**Example**

```python
from sportsdataverse.mbb import espn_mbb_calendar
cal = espn_mbb_calendar(season=2024)
cal.head()

# On-days only (dates with games on the schedule)

ondays = espn_mbb_calendar(season=2024, ondays=True)
ondays.head()

# Pandas round-trip

cal_pd = espn_mbb_calendar(season=2024, return_as_pandas=True)
cal_pd.head()
```

### espn_mbb_game_all {#espn_mbb_game_all}

`espn_mbb_game_all(game_id: 'int', return_as_pandas: 'bool' = False, **kwargs: 'object') -> 'dict[str, pl.DataFrame | pd.DataFrame]'`

espn_mbb_game_all() - Pull one game's plays, team box and player box from one ESPN request.

The hoopR name for this request (`hoopR::espn_mbb_game_all`): a single `mens-college-basketball/summary`
fetch, returned as the three frames `espn_mbb_pbp`, `espn_mbb_team_box` and
`espn_mbb_player_box` would return one request each.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int` |  | Unique game_id, can be obtained from `espn_mbb_schedule()`. |
| `return_as_pandas` | `bool` | `False` | If True, the three frames are pandas instead of polars. |

**Returns**

hoopR's list names as keys -- `"Plays"` (the `load_mbb_pbp` release frame), `"Team"` (the team box) and `"Player"` (the player box).

**Example**

```python
from sportsdataverse.mbb import espn_mbb_game_all
game = espn_mbb_game_all(game_id=401638645)
print(game["Plays"].shape, game["Team"].shape, game["Player"].shape)

# Pipeline next step (one line)

game["Player"].sort("points", descending=True, nulls_last=True).select("athlete_display_name", "points").head()
```

### espn_mbb_player_box {#espn_mbb_player_box}

`espn_mbb_player_box(game_id: 'int', return_as_pandas: 'bool' = False, **kwargs: 'object') -> 'pl.DataFrame | pd.DataFrame'`

espn_mbb_player_box() - Pull one game's player box score from ESPN's `mens-college-basketball/summary` endpoint.

The hoopR name for this request (`hoopR::espn_mbb_player_box`): one `summary` fetch run
through `~sportsdataverse.mbb.helper_mbb_player_box`, so the frame is the one the
`espn_mens_college_basketball_player_boxscores` release publishes (what
`~sportsdataverse.mbb.load_mbb_player_boxscore` reads) for that game.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int` |  | Unique game_id, can be obtained from `espn_mbb_schedule()`. |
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
| `points` | Int64 | Points scored. |
| `starter` | Boolean | TRUE if the player was in the starting lineup; FALSE otherwise. |
| `ejected` | Boolean | TRUE if the player was ejected from the game. |
| `did_not_play` | Boolean | TRUE if the player did not appear in the game. |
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
| `active` | Boolean | TRUE if the row represents an active record (player / team / season). |

**Example**

```python
from sportsdataverse.mbb import espn_mbb_player_box
player_box = espn_mbb_player_box(game_id=401638645)
print(player_box.shape)

# Pipeline next step (one line)

player_box.filter(pl.col("did_not_play") == False).select("athlete_display_name", "points")
```

### espn_mbb_team_box {#espn_mbb_team_box}

`espn_mbb_team_box(game_id: 'int', return_as_pandas: 'bool' = False, **kwargs: 'object') -> 'pl.DataFrame | pd.DataFrame'`

espn_mbb_team_box() - Pull one game's team box score from ESPN's `mens-college-basketball/summary` endpoint.

The hoopR name for this request (`hoopR::espn_mbb_team_box`): one `summary` fetch run
through `~sportsdataverse.mbb.helper_mbb_team_box`, so the frame is the one the
`espn_mens_college_basketball_team_boxscores` release publishes (what
`~sportsdataverse.mbb.load_mbb_team_boxscore` reads) for that game.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int` |  | Unique game_id, can be obtained from `espn_mbb_schedule()`. |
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
from sportsdataverse.mbb import espn_mbb_team_box
team_box = espn_mbb_team_box(game_id=401638645)
print(team_box.shape)

# Pipeline next step (one line)

team_box.select("team_display_name", "team_score", "team_winner")
```

### scoreboard_event_parsing {#scoreboard_event_parsing}

`scoreboard_event_parsing(event: 'dict[str, _Any]') -> 'dict[str, _Any]'`

Flatten one ESPN scoreboard event for the schedule frame, in place.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `event` | `dict[str, _Any]` |  | One element of the scoreboard payload's `events` list. |

**Returns**

The same event, modified: `competitions[0]` gains `home` / `away` team dicts (with `score`, `winner`, `currentRank`, `linescores`, `records`), `notes_type` / `notes_headline` and `broadcast_market` / `broadcast_name`, and loses `competitors`, `broadcasts`, `notes`, `odds`, `leaders` and the other nested blocks the schedule frame does not use. An absent poll rank defaults to 99. Missing venue and tournament seed details are not inferred from rank or team order.
