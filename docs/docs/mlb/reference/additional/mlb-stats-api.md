---
title: "MLB — additional Python functions — MLB Stats API"
sidebar_label: "MLB Stats API"
sidebar_position: 4
description: "MLB — additional Python functions — MLB Stats API — function reference in sdv-py, the SportsDataverse Python package."
---
# MLB — additional Python functions — MLB Stats API

### mlb_attendance {#mlb_attendance}

`mlb_attendance(team_id: 'Optional[int]' = None, league_id: 'Optional[Union[int, str]]' = None, season: 'Optional[Union[int, str]]' = None, league_list_id: 'Optional[str]' = None, game_type: 'Optional[str]' = None, **kwargs: '_Unpack[_DownloadOptionsWithHeaders]') -> 'Dict'`

GET /api/v1/attendance — game attendance figures.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `team_id` | `Optional[int]` | `None` |  |
| `league_id` | `Optional[Union[int, str]]` | `None` |  |
| `season` | `Optional[Union[int, str]]` | `None` |  |
| `league_list_id` | `Optional[str]` | `None` |  |
| `game_type` | `Optional[str]` | `None` |  |

**Returns**

The StatsAPI JSON body for this endpoint, unparsed (no committed capture pins its keys yet; inspect `.keys()`).

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | Statsapi answered 404. |
| `ValueError` | Statsapi answered 400 / 422 -- the request is wrong. |
| `AssetFetchError` | Any other non-2xx or a connection failure after retries, or a 2xx whose body is empty or not JSON. |

### mlb_batting_orders {#mlb_batting_orders}

`mlb_batting_orders(game_pk: 'int | None' = None, type: 'str' = 'starting', *, feed: 'Mapping[str, Any] | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Batting orders of both teams: the starting nine, or everyone who took a lineup spot.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_pk` | `int \| None` | `None` | MLB game id. Ignored when `feed` is given. |
| `type` | `str` | `'starting'` | `"starting"` (default) for the starters, `"all"` to add the substitutes in the spot each one took. |
| `feed` | `Mapping[str, Any] \| None` | `None` | A live feed already returned by `~sportsdataverse.mlb.mlb_pbp_live`, to avoid a second download. |
| `return_as_pandas` | `bool` | `False` | If True, return a pandas dataframe, else polars (default). |

**Returns**

One row per player with a lineup spot, away team first, in batting order. Zero rows before the lineups are posted.

| col_name | type | description |
|---|---|---|
| `game_pk` | Int64 | MLB id of the game. |
| `id` | Int64 | MLBAM person id of the player |
| `full_name` | String | Name of the player |
| `abbreviation` | String | Fielding position abbreviation (DH, PH and PR included) |
| `batting_order` | Int64 | Lineup spot, 1 to 9 |
| `batting_position_num` | Int64 | 0 for the starter in that spot, 1 for the first substitute, and so on |
| `team` | String | `away` or `home` |
| `team_name` | String | Full name of the team |
| `team_id` | Int64 | MLBAM id of the team |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `type` is not `"starting"` or `"all"`, or neither `game_pk` nor `feed` was given. |
| `NoDataError` | MLB has no game with that id. |
| `AssetFetchError` | The fetch failed (429, 5xx, a dropped connection), so the answer is unknown. |

**Example**

```python
from sportsdataverse.mlb import mlb_batting_orders
df = mlb_batting_orders(game_pk=775345)
print(df.shape)

# Substitutes too

df = mlb_batting_orders(game_pk=775345, type="all")

# Pipeline next step (one line)

df.filter(pl.col("batting_position_num") > 0).select("team", "batting_order", "full_name")
```

### mlb_divisions {#mlb_divisions}

`mlb_divisions(sport_id: 'int' = 1, league_id: 'Optional[Union[int, str]]' = None, division_id: 'Optional[int]' = None, **kwargs: '_Unpack[_DownloadOptionsWithHeaders]') -> 'Dict'`

GET /api/v1/divisions — list divisions.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `sport_id` | `int` | `1` |  |
| `league_id` | `Optional[Union[int, str]]` | `None` |  |
| `division_id` | `Optional[int]` | `None` |  |

**Returns**

The StatsAPI JSON body, unparsed: `copyright` and `divisions` (one dict per division).

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | Statsapi answered 404. |
| `ValueError` | Statsapi answered 400 / 422 -- the request is wrong. |
| `AssetFetchError` | Any other non-2xx or a connection failure after retries, or a 2xx whose body is empty or not JSON. |

### mlb_draft_prospects {#mlb_draft_prospects}

`mlb_draft_prospects(year: 'Union[int, str]', scouting_report: 'Optional[bool]' = None, limit: 'int' = 100, **kwargs: '_Unpack[_DownloadOptionsWithHeaders]') -> 'Dict'`

GET /api/v1/draft/prospects/{year} — draft prospect list for a year.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `year` | `Union[int, str]` |  |  |
| `scouting_report` | `Optional[bool]` | `None` |  |
| `limit` | `int` | `100` |  |

**Returns**

The StatsAPI JSON body for this endpoint, unparsed (no committed capture pins its keys yet; inspect `.keys()`).

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | Statsapi answered 404. |
| `ValueError` | Statsapi answered 400 / 422 -- the request is wrong. |
| `AssetFetchError` | Any other non-2xx or a connection failure after retries, or a 2xx whose body is empty or not JSON. |

### mlb_game_info {#mlb_game_info}

`mlb_game_info(game_pk: 'int | None' = None, *, feed: 'Mapping[str, Any] | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Venue, weather, attendance, first pitch and length of a game, in one row.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_pk` | `int \| None` | `None` | MLB game id. Ignored when `feed` is given. |
| `feed` | `Mapping[str, Any] \| None` | `None` | A live feed already returned by `~sportsdataverse.mlb.mlb_pbp_live`, to avoid a second download. |
| `return_as_pandas` | `bool` | `False` | If True, return a pandas dataframe, else polars (default). |

**Returns**

One row. Attendance, first pitch and length come from the box score notes, so they are null until the game is over, and any note an older game lacks is null. An empty feed gives zero rows with the same columns.

| col_name | type | description |
|---|---|---|
| `game_date` | String | Date of the game (YYYY-MM-DD) |
| `game_pk` | Int64 | MLB id of the game. |
| `venue_name` | String | Name of the ballpark |
| `venue_id` | Int64 | MLBAM id of the ballpark |
| `temperature` | Int64 | Temperature at first pitch, degrees Fahrenheit |
| `other_weather` | String | Sky or roof condition (Clear, Overcast, Roof Closed) |
| `wind` | String | Wind speed and direction (`8 mph, Out To CF`) |
| `attendance` | Int64 | Announced attendance |
| `start_time` | String | Local time of the first pitch, as the box score prints it |
| `elapsed_time` | String | Length of the game (H:MM), with any delay in parentheses |
| `game_id` | String | MLB Gameday game id (`2024/10/01/detmlb-houmlb-1`) |
| `game_type` | String | Game type code (R regular season, F, D, L and W postseason rounds) |
| `official_scorer` | String | Official scorer |
| `status_ind` | String | Status code of the game (F final, S scheduled) |
| `home_league_id` | Int64 | MLBAM id of the home team's league (103 American, 104 National) |
| `gameday_sw` | String | Gameday coverage type code |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | Neither `game_pk` nor `feed` was given. |
| `NoDataError` | MLB has no game with that id. |
| `AssetFetchError` | The fetch failed (429, 5xx, a dropped connection), so the answer is unknown. |

**Example**

```python
from sportsdataverse.mlb import mlb_game_info
df = mlb_game_info(game_pk=775345)
print(df.select("venue_name", "temperature", "wind", "attendance"))
```

### mlb_game_officials {#mlb_game_officials}

`mlb_game_officials(game_pk: 'int', *, return_parsed: 'bool' = True, return_as_pandas: 'bool' = False, **kwargs: '_Unpack[_DownloadOptionsWithParams]') -> 'Union[pl.DataFrame, pd.DataFrame, Dict]'`

GET /api/v1/game/{gamePk}/boxscore — the umpires who worked one game.

One row per umpire, with the position worked. StatsAPI answers its own per-umpire game list
(`mlb_umpire_games`) with HTTP 401, so a game's crew is read from its boxscore.
See `sportsdataverse.mlb.mlb_api_parsers.parse_mlb_api_officials` for the coverage before 2000.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_pk` | `int` |  | MLB game id. |
| `return_parsed` | `bool` | `True` | Return the tidy frame (default). `False` returns the whole raw boxscore. |
| `return_as_pandas` | `bool` | `False` | With `return_parsed`, return pandas instead of polars. |

**Returns**

One row per umpire: `game_pk`, `official_id`, `official_name`, `official_position`; zero rows with those columns when the boxscore lists none (e.g. before the crew is posted).

| col_name | type | description |
|---|---|---|
| `game_pk` | Int64 | MLB game id (gamePk), the game_pk argument. |
| `official_id` | Int64 | MLBAM person id of the umpire. |
| `official_name` | String | Full name of the umpire. |
| `official_position` | String | Position the umpire worked, one of Home Plate, First Base, Second Base, Third Base, Left Field or Right Field; the outfield umpires work the postseason and some other games. Before 2000 some of the crew can be missing. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | Statsapi answered 404. |
| `ValueError` | Statsapi answered 400 / 422 -- the request is wrong. |
| `AssetFetchError` | Any other non-2xx or a connection failure after retries, or a 2xx whose body is empty or not JSON. |

**Example**

```python
from sportsdataverse.mlb import mlb_game_officials
crew = mlb_game_officials(745282)

# Pipeline next step (the plate umpire)

crew.filter(pl.col("official_position") == "Home Plate")
```

### mlb_game_pks {#mlb_game_pks}

`mlb_game_pks(date: 'str', sport_ids: 'int | str | Sequence[int]' = 1, *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Games of one day in the majors, the minors or any set of levels, with the `game_pk` other functions take.

The levels are 1 MLB, 11 Triple-A, 12 Double-A, 13 High-A, 14 Single-A, 16 Rookie, 17 winter leagues, 22 college
summer leagues, 23 independent leagues and 51 international. Class A Short Season was 15, up to 2020.
`mlb_sports` lists them all.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `date` | `str` |  | Day of the games, as `YYYY-MM-DD`. |
| `sport_ids` | `int \| str \| Sequence[int]` | `1` | One level, or several (`[11, 12]`). |
| `return_as_pandas` | `bool` | `False` | If True, return a pandas dataframe, else polars (default). |

**Returns**

One row per game, postponed ones included. A day without games gives zero rows with the same columns.

| col_name | type | description |
|---|---|---|
| `game_pk` | Int64 | MLB id of the game. |
| `game_date` | String | Date of the game at the ballpark (YYYY-MM-DD) |
| `start_time` | String | Scheduled start in UTC (ISO 8601) |
| `sport_id` | Int64 | Level of the home team, one of `sport_ids` |
| `sport_name` | String | Name of that level (Triple-A) |
| `league_id` | Int64 | MLB id of the home team's league |
| `league_name` | String | Name of the home team's league |
| `season` | Int64 | Season of the game |
| `game_type` | String | Game type code (R regular season, F, D, L and W postseason rounds) |
| `series_description` | String | What the game's series is (Regular Season, World Series) |
| `series_game_number` | Int64 | Number of the game within its series |
| `games_in_series` | Int64 | Games in the series |
| `double_header` | String | N for a single game, Y for a doubleheader, S for a split one |
| `game_number` | Int64 | Number of the game in a doubleheader |
| `scheduled_innings` | Int64 | Innings scheduled: 7 in many minor-league doubleheaders |
| `day_night` | String | Whether it is a `day` or a `night` game |
| `status` | String | State of the game in words (Final, Postponed) |
| `status_code` | String | Code of that state (F final, S scheduled) |
| `home_team_id` | Int64 | MLB id of the home team |
| `home_team` | String | Name of the home team |
| `home_parent_org_id` | Int64 | MLB id of the major-league club the home team belongs to |
| `home_parent_org_name` | String | Name of the major-league club the home team belongs to |
| `home_score` | Int64 | Runs of the home team; null before the game |
| `away_team_id` | Int64 | MLB id of the visiting team |
| `away_team` | String | Name of the visiting team |
| `away_parent_org_id` | Int64 | MLB id of the major-league club the visitors belong to |
| `away_parent_org_name` | String | Name of the major-league club the visitors belong to |
| `away_score` | Int64 | Runs of the visiting team; null before the game |
| `is_tie` | Boolean | Whether the game ended in a tie; null before the game |
| `venue_id` | Int64 | MLB id of the ballpark |
| `venue_name` | String | Name of the ballpark |
| `gameday_type` | String | Gameday coverage code: games with P or E have pitch tracking, the others none |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | MLB can't read the date or a level. |
| `AssetFetchError` | The fetch failed (429, 5xx, a dropped connection), so the answer is unknown. |

**Example**

```python
from sportsdataverse.mlb import mlb_game_pks
games = mlb_game_pks("2026-07-10", sport_ids=[11, 12])

# Pitch by pitch, for one of them

from sportsdataverse.mlb import mlb_pbp
pbp = mlb_pbp(game_pk=games["game_pk"][0])
```

### mlb_pbp_diff {#mlb_pbp_diff}

`mlb_pbp_diff(game_pk: 'int', start_timecode: 'str', end_timecode: 'Optional[str]' = None, **kwargs: '_Unpack[_DownloadOptionsWithHeaders]') -> 'Dict'`

GET /api/v1/game/{gamePk}/feed/live/diffPatch — JSON-patch diff of the live feed.

Replays of in-game state for low-bandwidth clients.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_pk` | `int` |  |  |
| `start_timecode` | `str` |  |  |
| `end_timecode` | `Optional[str]` | `None` |  |

**Returns**

dict | list: The parsed JSON body of the diff, unparsed (no committed capture pins its shape yet).

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | Statsapi answered 404. |
| `ValueError` | Statsapi answered 400 / 422 -- the request is wrong. |
| `AssetFetchError` | Any other non-2xx or a connection failure after retries, or a 2xx whose body is empty or not JSON. |

### mlb_pbp_live {#mlb_pbp_live}

`mlb_pbp_live(game_pk: 'int', language: 'Optional[str]' = None, timecode: 'Optional[str]' = None, hydrate: 'Optional[str]' = None, fields: 'Optional[str]' = None, **kwargs: '_Unpack[_DownloadOptionsWithHeaders]') -> 'Dict'`

GET /api/v1.1/game/{gamePk}/feed/live — live firehose (v1.1).

Top-level keys: `copyright, gamePk, link, metaData, gameData, liveData`.
Includes Statcast metrics where available. The historical name
`mlb_pbp` is preserved as an alias in the generated module.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_pk` | `int` |  |  |
| `language` | `Optional[str]` | `None` |  |
| `timecode` | `Optional[str]` | `None` |  |
| `hydrate` | `Optional[str]` | `None` |  |
| `fields` | `Optional[str]` | `None` |  |

**Returns**

The StatsAPI JSON body, unparsed: `copyright`, `gamePk`, `link`, `metaData`, `gameData` (teams, players, venue, status) and `liveData` (plays, linescore, boxscore).

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | Statsapi answered 404. |
| `ValueError` | Statsapi answered 400 / 422 -- the request is wrong. |
| `AssetFetchError` | Any other non-2xx or a connection failure after retries, or a 2xx whose body is empty or not JSON. |

### mlb_person_stats {#mlb_person_stats}

`mlb_person_stats(person_id: 'int', stats: 'str', group: 'str' = 'hitting', season: 'Optional[Union[int, str]]' = None, season_type: 'Optional[str]' = None, sport_ids: 'Optional[Union[int, List[int]]]' = None, game_type: 'Optional[str]' = None, fields: 'Optional[str]' = None, **kwargs: '_Unpack[_DownloadOptionsWithHeaders]') -> 'Dict'`

GET /api/v1/people/{personId}/stats — player aggregate stats.

`stats`: `season`, `career`, `yearByYear`, `vsTeam`, `vsPlayer`,
`byMonth`, `byDayOfWeek`, `homeAndAway`, `gameLog`, `lastXGames`, …

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `person_id` | `int` |  |  |
| `stats` | `str` |  |  |
| `group` | `str` | `'hitting'` |  |
| `season` | `Optional[Union[int, str]]` | `None` |  |
| `season_type` | `Optional[str]` | `None` |  |
| `sport_ids` | `Optional[Union[int, List[int]]]` | `None` |  |
| `game_type` | `Optional[str]` | `None` |  |
| `fields` | `Optional[str]` | `None` |  |

**Returns**

The StatsAPI JSON body, unparsed: `copyright` and `stats` -- one dict per requested stat type with `type`, `group` and `splits`.

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | Statsapi answered 404. |
| `ValueError` | Statsapi answered 400 / 422 -- the request is wrong. |
| `AssetFetchError` | Any other non-2xx or a connection failure after retries, or a 2xx whose body is empty or not JSON. |

### mlb_probables {#mlb_probables}

`mlb_probables(game_pk: 'int | None' = None, *, feed: 'Mapping[str, Any] | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Probable starting pitchers for a game, with its home-plate umpire.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_pk` | `int \| None` | `None` | MLB game id. Ignored when `feed` is given. |
| `feed` | `Mapping[str, Any] \| None` | `None` | A live feed already returned by `~sportsdataverse.mlb.mlb_pbp_live`, to avoid a second download. |
| `return_as_pandas` | `bool` | `False` | If True, return a pandas dataframe, else polars (default). |

**Returns**

Two rows, the away team first. A pitcher not announced yet is a row with null `full_name` and `id`; the umpire columns are null until the crew is posted. An empty feed gives zero rows with the same columns.

| col_name | type | description |
|---|---|---|
| `game_pk` | Int64 | MLB id of the game. |
| `game_date` | String | Date of the game (YYYY-MM-DD) |
| `full_name` | String | Probable starting pitcher |
| `id` | Int64 | MLBAM person id of the pitcher |
| `team` | String | Full name of the pitcher's team |
| `team_id` | Int64 | MLBAM id of the pitcher's team |
| `home_plate_full_name` | String | Home-plate umpire |
| `home_plate_id` | Int64 | MLBAM person id of the home-plate umpire |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | Neither `game_pk` nor `feed` was given. |
| `NoDataError` | MLB has no game with that id. |
| `AssetFetchError` | The fetch failed (429, 5xx, a dropped connection), so the answer is unknown. |

**Example**

```python
from sportsdataverse.mlb import mlb_probables
df = mlb_probables(game_pk=775345)
print(df.shape)

# One download for all three game tables

from sportsdataverse.mlb import mlb_batting_orders, mlb_game_info, mlb_pbp_live
feed = mlb_pbp_live(game_pk=775345)
starters, lineups, info = mlb_probables(feed=feed), mlb_batting_orders(feed=feed), mlb_game_info(feed=feed)
```

### mlb_schedule {#mlb_schedule}

`mlb_schedule(date: 'Optional[str]' = None, start_date: 'Optional[str]' = None, end_date: 'Optional[str]' = None, team_id: 'Optional[int]' = None, opponent_id: 'Optional[int]' = None, season: 'Optional[Union[int, str]]' = None, sport_id: 'int | str | None' = 1, game_type: 'Optional[str]' = None, league_id: 'Optional[Union[int, str]]' = None, hydrate: 'Optional[str]' = None, fields: 'Optional[str]' = None, **kwargs: '_Unpack[_DownloadOptionsWithHeaders]') -> 'Dict'`

GET /api/v1/schedule — schedule of games for a date, range, team, or season.

Response: `dates[].games[]`. `sport_id` is the level, or several separated by commas: 1 is MLB, 11 Triple-A,
12 Double-A, 13 High-A, 14 Single-A, 16 Rookie. `game_type="F,D,L,W,C"` gives a level's own postseason.
`mlb_game_pks` gives a day's games as a table.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `date` | `Optional[str]` | `None` |  |
| `start_date` | `Optional[str]` | `None` |  |
| `end_date` | `Optional[str]` | `None` |  |
| `team_id` | `Optional[int]` | `None` |  |
| `opponent_id` | `Optional[int]` | `None` |  |
| `season` | `Optional[Union[int, str]]` | `None` |  |
| `sport_id` | `int \| str \| None` | `1` |  |
| `game_type` | `Optional[str]` | `None` |  |
| `league_id` | `Optional[Union[int, str]]` | `None` |  |
| `hydrate` | `Optional[str]` | `None` |  |
| `fields` | `Optional[str]` | `None` |  |

**Returns**

The StatsAPI JSON body, unparsed: `copyright`, the `totalItems` / `totalGames` / `totalGamesInProgress` counts and `dates` -- one dict per date, each with its own counts and a `games` list.

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | Statsapi answered 404. |
| `ValueError` | Statsapi answered 400 / 422 -- the request is wrong. |
| `AssetFetchError` | Any other non-2xx or a connection failure after retries, or a 2xx whose body is empty or not JSON. |

### mlb_seasons {#mlb_seasons}

`mlb_seasons(sport_id: 'int' = 1, season: 'Optional[Union[int, str]]' = None, all_seasons: 'bool' = False, **kwargs: '_Unpack[_DownloadOptionsWithHeaders]') -> 'Dict'`

GET /api/v1/seasons — list of seasons for a sport.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `sport_id` | `int` | `1` |  |
| `season` | `Optional[Union[int, str]]` | `None` |  |
| `all_seasons` | `bool` | `False` |  |

**Returns**

The StatsAPI JSON body, unparsed: `copyright` and `seasons` (one dict per season with its key dates).

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | Statsapi answered 404. |
| `ValueError` | Statsapi answered 400 / 422 -- the request is wrong. |
| `AssetFetchError` | Any other non-2xx or a connection failure after retries, or a 2xx whose body is empty or not JSON. |

### mlb_standings {#mlb_standings}

`mlb_standings(league_id: 'Union[int, str, List[int]]' = '103,104', season: 'Optional[Union[int, str]]' = None, date: 'Optional[str]' = None, standings_types: 'Optional[str]' = None, hydrate: 'Optional[str]' = None, fields: 'Optional[str]' = None, **kwargs: '_Unpack[_DownloadOptionsWithHeaders]') -> 'Dict'`

GET /api/v1/standings — league standings.

`league_id`: `103` AL, `104` NL (comma-separated for both, the default).
`standings_types` e.g. `regularSeason`, `wildCard`, `divisionLeaders`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `league_id` | `Union[int, str, List[int]]` | `'103,104'` |  |
| `season` | `Optional[Union[int, str]]` | `None` |  |
| `date` | `Optional[str]` | `None` |  |
| `standings_types` | `Optional[str]` | `None` |  |
| `hydrate` | `Optional[str]` | `None` |  |
| `fields` | `Optional[str]` | `None` |  |

**Returns**

The StatsAPI JSON body, unparsed: `copyright` and `records` -- one dict per division standings table (`standingsType`, `league`, `division`, `lastUpdated` and `teamRecords`).

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | Statsapi answered 404. |
| `ValueError` | Statsapi answered 400 / 422 -- the request is wrong. |
| `AssetFetchError` | Any other non-2xx or a connection failure after retries, or a 2xx whose body is empty or not JSON. |

### mlb_stats {#mlb_stats}

`mlb_stats(stats: 'str', group: 'str', season: 'Optional[Union[int, str]]' = None, sport_id: 'int' = 1, league_id: 'Optional[Union[int, str]]' = None, team_id: 'Optional[int]' = None, player_pool: 'Optional[str]' = None, game_type: 'Optional[str]' = None, limit: 'int' = 50, offset: 'int' = 0, fields: 'Optional[str]' = None, position: 'str | None' = None, sort_stat: 'str | None' = None, order: 'str | None' = None, sit_codes: 'str | None' = None, start_date: 'str | None' = None, end_date: 'str | None' = None, **kwargs: '_Unpack[_DownloadOptionsWithHeaders]') -> 'Dict'`

GET /api/v1/stats — generic stats query.

`stats` selects the slice (`season`, `career`, `yearByYear`, …) and
`group` selects the stat group (`hitting`, `pitching`, `fielding`).
Filters: `season`, `team_id`, `league_id`, `game_type`, `player_pool`, `position` (`SS`).
`sport_id` is the level: 1 is MLB, 11 Triple-A, 12 Double-A, 13 High-A, 14 Single-A, 16 Rookie.

`sort_stat` orders the players by a stat (`homeRuns`), highest first, or lowest with `order="asc"`. MLB
ignores `sit_codes` (`vl` is against left-handers) unless `stats` is `statSplits`, and `start_date` and
`end_date` (`YYYY-MM-DD`) unless it is `byDateRange`. Only qualified players come back unless `player_pool`
is `ALL` or the answer is sorted.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `stats` | `str` |  |  |
| `group` | `str` |  |  |
| `season` | `Optional[Union[int, str]]` | `None` |  |
| `sport_id` | `int` | `1` |  |
| `league_id` | `Optional[Union[int, str]]` | `None` |  |
| `team_id` | `Optional[int]` | `None` |  |
| `player_pool` | `Optional[str]` | `None` |  |
| `game_type` | `Optional[str]` | `None` |  |
| `limit` | `int` | `50` |  |
| `offset` | `int` | `0` |  |
| `fields` | `Optional[str]` | `None` |  |
| `position` | `str \| None` | `None` |  |
| `sort_stat` | `str \| None` | `None` |  |
| `order` | `str \| None` | `None` |  |
| `sit_codes` | `str \| None` | `None` |  |
| `start_date` | `str \| None` | `None` |  |
| `end_date` | `str \| None` | `None` |  |

**Returns**

The StatsAPI JSON body for this endpoint, unparsed (no committed capture pins its keys yet; inspect `.keys()`).

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | Statsapi answered 404. |
| `ValueError` | Statsapi answered 400 / 422 -- the request is wrong. |
| `AssetFetchError` | Any other non-2xx or a connection failure after retries, or a 2xx whose body is empty or not JSON. |

### mlb_stats_leaders {#mlb_stats_leaders}

`mlb_stats_leaders(leader_categories: 'str', season: 'Optional[Union[int, str]]' = None, leader_game_types: 'Optional[str]' = None, stat_group: 'Optional[str]' = None, league_id: 'Optional[Union[int, str]]' = None, sport_id: 'int' = 1, limit: 'int' = 10, player_pool: 'str | None' = None, position: 'str | None' = None, stat_type: 'str | None' = None, sit_codes: 'str | None' = None, start_date: 'str | None' = None, end_date: 'str | None' = None, **kwargs: '_Unpack[_DownloadOptionsWithHeaders]') -> 'Dict'`

GET /api/v1/stats/leaders — top-N leaders for a stat category.

`sport_id` is the level: 1 is MLB, 11 Triple-A, 12 Double-A, 13 High-A, 14 Single-A, 16 Rookie. `player_pool`
is `qualified`, `all` or `rookies`, and `position` keeps one position (`SS`). MLB ignores `sit_codes`
(`vl` is against left-handers) unless `stat_type` is `statSplits`, and `start_date` and `end_date`
(`YYYY-MM-DD`) unless it is `byDateRange`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `leader_categories` | `str` |  |  |
| `season` | `Optional[Union[int, str]]` | `None` |  |
| `leader_game_types` | `Optional[str]` | `None` |  |
| `stat_group` | `Optional[str]` | `None` |  |
| `league_id` | `Optional[Union[int, str]]` | `None` |  |
| `sport_id` | `int` | `1` |  |
| `limit` | `int` | `10` |  |
| `player_pool` | `str \| None` | `None` |  |
| `position` | `str \| None` | `None` |  |
| `stat_type` | `str \| None` | `None` |  |
| `sit_codes` | `str \| None` | `None` |  |
| `start_date` | `str \| None` | `None` |  |
| `end_date` | `str \| None` | `None` |  |

**Returns**

The StatsAPI JSON body for this endpoint, unparsed (no committed capture pins its keys yet; inspect `.keys()`).

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | Statsapi answered 404. |
| `ValueError` | Statsapi answered 400 / 422 -- the request is wrong. |
| `AssetFetchError` | Any other non-2xx or a connection failure after retries, or a 2xx whose body is empty or not JSON. |

### mlb_stats_streaks {#mlb_stats_streaks}

`mlb_stats_streaks(streak_type: 'str', streak_threshold: 'int' = 1, season: 'Optional[Union[int, str]]' = None, stat_group: 'Optional[str]' = None, active_streak: 'Optional[bool]' = None, sport_id: 'int' = 1, **kwargs: '_Unpack[_DownloadOptionsWithHeaders]') -> 'Dict'`

GET /api/v1/stats/streaks — active or historical streaks.

`streak_type` e.g. `hittingStreakOverall`, `onBaseOverall`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `streak_type` | `str` |  |  |
| `streak_threshold` | `int` | `1` |  |
| `season` | `Optional[Union[int, str]]` | `None` |  |
| `stat_group` | `Optional[str]` | `None` |  |
| `active_streak` | `Optional[bool]` | `None` |  |
| `sport_id` | `int` | `1` |  |

**Returns**

The StatsAPI JSON body for this endpoint, unparsed (no committed capture pins its keys yet; inspect `.keys()`).

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | Statsapi answered 404. |
| `ValueError` | Statsapi answered 400 / 422 -- the request is wrong. |
| `AssetFetchError` | Any other non-2xx or a connection failure after retries, or a 2xx whose body is empty or not JSON. |

### mlb_team_leaders {#mlb_team_leaders}

`mlb_team_leaders(team_id: 'int', leader_categories: 'str', season: 'Optional[Union[int, str]]' = None, leader_game_types: 'Optional[str]' = None, limit: 'int' = 10, **kwargs: '_Unpack[_DownloadOptionsWithHeaders]') -> 'Dict'`

GET /api/v1/teams/{teamId}/leaders — team leaders.

`leader_categories` e.g. `homeRuns`, `battingAverage`, `wins`,
`earnedRunAverage` (comma-separated for multi).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `team_id` | `int` |  |  |
| `leader_categories` | `str` |  |  |
| `season` | `Optional[Union[int, str]]` | `None` |  |
| `leader_game_types` | `Optional[str]` | `None` |  |
| `limit` | `int` | `10` |  |

**Returns**

The StatsAPI JSON body for this endpoint, unparsed (no committed capture pins its keys yet; inspect `.keys()`).

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | Statsapi answered 404. |
| `ValueError` | Statsapi answered 400 / 422 -- the request is wrong. |
| `AssetFetchError` | Any other non-2xx or a connection failure after retries, or a 2xx whose body is empty or not JSON. |

### mlb_team_stats {#mlb_team_stats}

`mlb_team_stats(team_id: 'int', season: 'Union[int, str]', stats: 'str' = 'season', group: 'str' = 'hitting', sport_ids: 'Optional[Union[int, List[int]]]' = None, game_type: 'Optional[str]' = None, fields: 'Optional[str]' = None, **kwargs: '_Unpack[_DownloadOptionsWithHeaders]') -> 'Dict'`

GET /api/v1/teams/{teamId}/stats — team-level stats.

`stats`: `season`, `career`, `yearByYear`, `byMonth`, `byDayOfWeek`, …
`group`: `hitting`, `pitching`, `fielding`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `team_id` | `int` |  |  |
| `season` | `Union[int, str]` |  |  |
| `stats` | `str` | `'season'` |  |
| `group` | `str` | `'hitting'` |  |
| `sport_ids` | `Optional[Union[int, List[int]]]` | `None` |  |
| `game_type` | `Optional[str]` | `None` |  |
| `fields` | `Optional[str]` | `None` |  |

**Returns**

The StatsAPI JSON body for this endpoint, unparsed (no committed capture pins its keys yet; inspect `.keys()`).

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | Statsapi answered 404. |
| `ValueError` | Statsapi answered 400 / 422 -- the request is wrong. |
| `AssetFetchError` | Any other non-2xx or a connection failure after retries, or a 2xx whose body is empty or not JSON. |

### mlb_teams {#mlb_teams}

`mlb_teams(season: 'Optional[Union[int, str]]' = None, sport_id: 'int' = 1, league_ids: 'Optional[Union[int, List[int], str]]' = None, active_status: 'Optional[str]' = None, all_star_statuses: 'Optional[str]' = None, hydrate: 'Optional[str]' = None, fields: 'Optional[str]' = None, **kwargs: '_Unpack[_DownloadOptionsWithHeaders]') -> 'Dict'`

GET /api/v1/teams — list teams. `sport_id=1` = MLB.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `Optional[Union[int, str]]` | `None` |  |
| `sport_id` | `int` | `1` |  |
| `league_ids` | `Optional[Union[int, List[int], str]]` | `None` |  |
| `active_status` | `Optional[str]` | `None` |  |
| `all_star_statuses` | `Optional[str]` | `None` |  |
| `hydrate` | `Optional[str]` | `None` |  |
| `fields` | `Optional[str]` | `None` |  |

**Returns**

The StatsAPI JSON body, unparsed: `copyright` and `teams` (one dict per team).

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | Statsapi answered 404. |
| `ValueError` | Statsapi answered 400 / 422 -- the request is wrong. |
| `AssetFetchError` | Any other non-2xx or a connection failure after retries, or a 2xx whose body is empty or not JSON. |
