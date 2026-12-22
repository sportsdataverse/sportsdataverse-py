---
title: "MLB — additional Python functions — MLB Stats API"
sidebar_label: "MLB Stats API"
sidebar_position: 3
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

### mlb_schedule {#mlb_schedule}

`mlb_schedule(date: 'Optional[str]' = None, start_date: 'Optional[str]' = None, end_date: 'Optional[str]' = None, team_id: 'Optional[int]' = None, opponent_id: 'Optional[int]' = None, season: 'Optional[Union[int, str]]' = None, sport_id: 'int' = 1, game_type: 'Optional[str]' = None, league_id: 'Optional[Union[int, str]]' = None, hydrate: 'Optional[str]' = None, fields: 'Optional[str]' = None, **kwargs: '_Unpack[_DownloadOptionsWithHeaders]') -> 'Dict'`

GET /api/v1/schedule — schedule of games for a date, range, team, or season.

Response: `dates[].games[]`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `date` | `Optional[str]` | `None` |  |
| `start_date` | `Optional[str]` | `None` |  |
| `end_date` | `Optional[str]` | `None` |  |
| `team_id` | `Optional[int]` | `None` |  |
| `opponent_id` | `Optional[int]` | `None` |  |
| `season` | `Optional[Union[int, str]]` | `None` |  |
| `sport_id` | `int` | `1` |  |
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

`mlb_stats(stats: 'str', group: 'str', season: 'Optional[Union[int, str]]' = None, sport_id: 'int' = 1, league_id: 'Optional[Union[int, str]]' = None, team_id: 'Optional[int]' = None, player_pool: 'Optional[str]' = None, game_type: 'Optional[str]' = None, limit: 'int' = 50, offset: 'int' = 0, fields: 'Optional[str]' = None, **kwargs: '_Unpack[_DownloadOptionsWithHeaders]') -> 'Dict'`

GET /api/v1/stats — generic stats query.

`stats` selects the slice (`season`, `career`, `yearByYear`, …) and
`group` selects the stat group (`hitting`, `pitching`, `fielding`).
Filters: `season`, `team_id`, `league_id`, `game_type`, `player_pool`.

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

**Returns**

The StatsAPI JSON body for this endpoint, unparsed (no committed capture pins its keys yet; inspect `.keys()`).

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | Statsapi answered 404. |
| `ValueError` | Statsapi answered 400 / 422 -- the request is wrong. |
| `AssetFetchError` | Any other non-2xx or a connection failure after retries, or a 2xx whose body is empty or not JSON. |

### mlb_stats_leaders {#mlb_stats_leaders}

`mlb_stats_leaders(leader_categories: 'str', season: 'Optional[Union[int, str]]' = None, leader_game_types: 'Optional[str]' = None, stat_group: 'Optional[str]' = None, league_id: 'Optional[Union[int, str]]' = None, sport_id: 'int' = 1, limit: 'int' = 10, **kwargs: '_Unpack[_DownloadOptionsWithHeaders]') -> 'Dict'`

GET /api/v1/stats/leaders — top-N leaders for a stat category.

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
