---
title: "Yahoo Sports — Yahoo Sports Shangrila (graphite-secure.sports.yahoo.com) — Player"
sidebar_label: "Player"
sidebar_position: 5
description: "Yahoo Sports — Yahoo Sports Shangrila (graphite-secure.sports.yahoo.com) — Player — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Yahoo Sports — Yahoo Sports Shangrila (graphite-secure.sports.yahoo.com) — Player

**See also** (this API family):

- [cfbfastR](https://cfbfastR.sportsdataverse.org) — R sister package for college football
- [Yahoo Sports](https://sports.yahoo.com) — data origin (unofficial, undocumented endpoints)

## yahoo_player_basic

Yahoo shangrila persisted query `playerBasic` -> tables: players, leagues

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playerBasic`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playerBasic](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playerBasic)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  |  | `Y` | league query parameter. |
| `playerId` | `player_id` |  |  | `Y` | playerId query parameter. |

### Returns {#yahoo_player_basic-returns}

**`return_parsed=True`** (default) — A dict of polars/pandas DataFrames keyed by the payload's `data` collections (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**players**

| col_name | type | description |
|---|---|---|
| `display_name` | String | Name as Yahoo displays it: a team's short name such as `Philadelphia`, or a player's full name. |
| `first_name` | String | Player's first name. |
| `last_name` | String | Player's last name. |
| `player_id` | String | Yahoo player id, such as `mlb.p.10215`. |
| `positions` | String | JSON-encoded list of the player's positions, each with a `positionId` and an abbreviation. |
| `uniform_number` | String | Jersey number the player wears for the team. |
| `alias_path` | String | Site-relative path portion of the entity's Yahoo alias (e.g., "/ncaaf/teams/tcu/"). |
| `alias_lang` | String | Language/locale tag attached to the entity's Yahoo alias (e.g., "en-US"). |
| `alias_url` | String | Absolute sports.yahoo.com URL of the entity's page (e.g., "https://sports.yahoo.com/ncaaf/players/464024/"). |
| `alias_domain` | String | Host the entity's Yahoo alias resolves against (e.g., "sports.yahoo.com"). |
| `team_display_name` | String | Team's short name, such as `Dallas`. |
| `team_team_id` | String | Yahoo team id, read from the nested team object. |
| `injury_last_updated` | String | When Yahoo last updated the injury report. |
| `injury_report_date` | String | Date the injury was reported, with its UTC offset, such as `2026-10-30-05:00`. |
| `injury_end_date` | String | Date the injury ended; null while Yahoo sends no end date. |
| `injury_type_name` | String | Injury status as displayed, such as `60-day IL`. |
| `injury_description` | String | Injured body part or illness, such as `Shoulder`. |
| `injury_type_id` | String | Yahoo's id for the injury status, such as `IL60`. |
| `injury_type_abbr` | String | Abbreviation of the injury status, such as `IL60`. |
| `injury_start_date` | String | Date the injury began, with its UTC offset. |

**leagues**

| col_name | type | description |
|---|---|---|
| `current_season` | Int64 | Season the league is currently playing, as the four-digit starting year. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_player_basic-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_player_basic-example}

```python
yahoo_player_basic()
```

## yahoo_player_career_stats

Yahoo shangrila persisted query `playerCareerStats` -> one row per `players` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playerCareerStats`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playerCareerStats](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playerCareerStats)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `playerId` | `player_id` |  |  | `Y` | playerId query parameter. |
| `seasonPhases` | `season_phases` |  |  | `Y` | seasonPhases query parameter. |
| `footballStatIds` | `football_stat_ids` |  |  | `Y` | footballStatIds query parameter. |
| `basketballStatIds` | `basketball_stat_ids` |  |  | `Y` | basketballStatIds query parameter. |
| `baseballStatIds` | `baseball_stat_ids` |  |  | `Y` | baseballStatIds query parameter. |
| `hockeyStatIds` | `hockey_stat_ids` |  |  | `Y` | hockeyStatIds query parameter. |
| `soccerStatIds` | `soccer_stat_ids` |  |  | `Y` | soccerStatIds query parameter. |

### Returns {#yahoo_player_career_stats-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `positions` | String | JSON-encoded list of the player's positions, each with a `positionId` and an abbreviation. |
| `stats_by_season` | String | JSON-encoded per-season statistical lines for the player. |
| `total_stats` | String | JSON-encoded career-total statistical line summing the player's seasons. |
| `career_stats` | String | JSON-encoded career statistical totals for the player across every season. |
| `stats_by_season_fielding` | String | JSON-encoded fielding statistics for the player, one block per season. |
| `total_stats_fielding` | String | JSON-encoded fielding totals for the player, each with its season and season phase. |
| `career_stats_fielding` | String | JSON-encoded career fielding statistics for the player; Yahoo gives the career line season 0. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_player_career_stats-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_player_career_stats-example}

```python
yahoo_player_career_stats()
```

## yahoo_player_game_log

Yahoo shangrila persisted query `playerGameLog` -> one row per `players` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playerGameLog`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playerGameLog](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playerGameLog)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `playerId` | `player_id` |  |  | `Y` | playerId query parameter. |
| `count` | `count` |  |  | `Y` | count query parameter. |
| `seasons` | `seasons` |  |  | `Y` | seasons query parameter. |
| `seasonPhases` | `season_phases` |  |  | `Y` | seasonPhases query parameter. |
| `footballStatIds` | `football_stat_ids` |  |  | `Y` | footballStatIds query parameter. |
| `basketballStatIds` | `basketball_stat_ids` |  |  | `Y` | basketballStatIds query parameter. |
| `baseballStatIds` | `baseball_stat_ids` |  |  | `Y` | baseballStatIds query parameter. |
| `hockeyStatIds` | `hockey_stat_ids` |  |  | `Y` | hockeyStatIds query parameter. |
| `soccerStatIds` | `soccer_stat_ids` |  |  | `Y` | soccerStatIds query parameter. |

### Returns {#yahoo_player_game_log-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `player_id` | String | Yahoo player id, such as `mlb.p.10215`. |
| `active` | Boolean | True when Yahoo lists the player as active. |
| `positions` | String | JSON-encoded list of the player's positions, each with a `positionId` and an abbreviation. |
| `team_id` | String | Yahoo team id, such as `nfl.t.21`. |
| `player_game_stats` | String | JSON-encoded per-game statistical lines for the player across the requested game log. |
| `player_season_stats` | String | JSON-encoded season statistical totals for the player. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_player_game_log-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_player_game_log-example}

```python
yahoo_player_game_log()
```

## yahoo_player_props

Yahoo shangrila persisted query `playerProps` -> one row per `players` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playerProps`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playerProps](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playerProps)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `playerId` | `player_id` |  |  | `Y` | playerId query parameter. |

### Returns {#yahoo_player_props-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `games` | String | JSON-encoded list of games, each with its Yahoo game id. |
| `player_id` | String | Yahoo player id, such as `mlb.p.10215`. |
| `display_name` | String | Name as Yahoo displays it: a team's short name such as `Philadelphia`, or a player's full name. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_player_props-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_player_props-example}

```python
yahoo_player_props()
```

## yahoo_player_search

Yahoo shangrila persisted query `playerSearch` -> one row per `leagues.players` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playerSearch`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playerSearch](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playerSearch)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  |  | `Y` | league query parameter. |
| `name` | `name` |  |  | `Y` | name query parameter. |
| `onActiveRosterOnly` | `on_active_roster_only` |  |  | `Y` | onActiveRosterOnly query parameter. |
| `nflPositionId` | `nfl_position_id` |  |  | `Y` | nflPositionId query parameter. |
| `nbaPositionId` | `nba_position_id` |  |  | `Y` | nbaPositionId query parameter. |
| `mlbPositionId` | `mlb_position_id` |  |  | `Y` | mlbPositionId query parameter. |
| `nhlPositionId` | `nhl_position_id` |  |  | `Y` | nhlPositionId query parameter. |

### Returns {#yahoo_player_search-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `player_id` | String | Yahoo player id, such as `mlb.p.10215`. |
| `active` | Boolean | True when Yahoo lists the player as active. |
| `first_name` | String | Player's first name. |
| `last_name` | String | Player's last name. |
| `display_name` | String | Name as Yahoo displays it: a team's short name such as `Philadelphia`, or a player's full name. |
| `alias_url` | String | Absolute sports.yahoo.com URL of the entity's page (e.g., "https://sports.yahoo.com/ncaaf/players/464024/"). |
| `suggested_headshot_url` | String | URL of the headshot Yahoo suggests for the player. |
| `team_team_id` | String | Yahoo team id, read from the nested team object. |
| `team_display_name` | String | Team's short name, such as `Dallas`. |
| `team_full_name` | String | Full name of the player's team, such as `Baltimore Orioles`. |
| `team_alias_url` | String | Yahoo page URL of the team. |
| `team_team_logo_url` | String | Image URL of the team's standard logo. |
| `team_team_logo_white_url` | String | Image URL of the team's white logo. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_player_search-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_player_search-example}

```python
yahoo_player_search()
```

## yahoo_player_season_stats

Yahoo shangrila persisted query `playerSeasonStats` -> one row per `players` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playerSeasonStats`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playerSeasonStats](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playerSeasonStats)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `playerId` | `player_id` |  |  | `Y` | playerId query parameter. |
| `seasons` | `seasons` |  |  | `Y` | seasons query parameter. |
| `seasonPhases` | `season_phases` |  |  | `Y` | seasonPhases query parameter. |
| `footballStatIds` | `football_stat_ids` |  |  | `Y` | footballStatIds query parameter. |
| `footballCutTypeGroups` | `football_cut_type_groups` |  |  | `Y` | footballCutTypeGroups query parameter. |
| `basketballStatIds` | `basketball_stat_ids` |  |  | `Y` | basketballStatIds query parameter. |
| `basketballCutTypeGroups` | `basketball_cut_type_groups` |  |  | `Y` | basketballCutTypeGroups query parameter. |
| `baseballStatIds` | `baseball_stat_ids` |  |  | `Y` | baseballStatIds query parameter. |
| `baseballCutTypeGroups` | `baseball_cut_type_groups` |  |  | `Y` | baseballCutTypeGroups query parameter. |
| `hockeyStatIds` | `hockey_stat_ids` |  |  | `Y` | hockeyStatIds query parameter. |
| `hockeyCutTypeGroups` | `hockey_cut_type_groups` |  |  | `Y` | hockeyCutTypeGroups query parameter. |
| `groupBySeasonPhase` | `group_by_season_phase` |  |  | `Y` | groupBySeasonPhase query parameter. |
| `usePlayerUniqueId` | `use_player_unique_id` |  |  | `Y` | usePlayerUniqueId query parameter. |

### Returns {#yahoo_player_season_stats-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `player_id` | String | Yahoo player id, such as `mlb.p.10215`. |
| `active` | Boolean | True when Yahoo lists the player as active. |
| `positions` | String | JSON-encoded list of the player's positions, each with a `positionId` and an abbreviation. |
| `team_id` | String | Yahoo team id, such as `nfl.t.21`. |
| `player_season_stats` | String | JSON-encoded season statistical totals for the player. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_player_season_stats-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_player_season_stats-example}

```python
yahoo_player_season_stats()
```
