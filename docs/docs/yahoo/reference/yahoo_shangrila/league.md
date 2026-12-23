---
title: "Yahoo Sports — Yahoo Sports Shangrila (graphite-secure.sports.yahoo.com) — League"
sidebar_label: "League"
sidebar_position: 2
description: "Yahoo Sports — Yahoo Sports Shangrila (graphite-secure.sports.yahoo.com) — League — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Yahoo Sports — Yahoo Sports Shangrila (graphite-secure.sports.yahoo.com) — League

**See also** (this API family):

- [cfbfastR](https://cfbfastR.sportsdataverse.org) — R sister package for college football
- [Yahoo Sports](https://sports.yahoo.com) — data origin (unofficial, undocumented endpoints)

## yahoo_league_conferences

Yahoo shangrila persisted query `leagueConferences` -> one row per `leagues` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueConferences`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueConferences](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueConferences)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  |  | `Y` | league query parameter. |
| `divisionIds` | `division_ids` |  |  | `Y` | divisionIds query parameter. |

### Returns {#yahoo_league_conferences-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `short_name` | String | Short name of the league, such as `NFL`. |
| `conferences` | String | JSON-encoded list of the league's conference nodes, each carrying an id, a name and its member teams. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_league_conferences-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_league_conferences-example}

```python
yahoo_league_conferences()
```

## yahoo_league_filters_data

Yahoo shangrila persisted query `leagueFiltersData` -> one row per `leagues` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueFiltersData`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueFiltersData](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueFiltersData)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  |  | `Y` | league query parameter. |
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |
| `viewType` | `view_type` |  |  | `Y` | viewType query parameter. |
| `includePosAndSplitsData` | `include_pos_and_splits_data` |  |  | `Y` | includePosAndSplitsData query parameter. |

### Returns {#yahoo_league_filters_data-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `short_name` | String | Short name of the league, such as `NFL`. |
| `full_name` | String | Yahoo's key for the league, such as `nfl`. |
| `name` | String | Full name of the league, such as `National Football League`. |
| `current_league_day` | String | JSON-encoded list of the league's current days, each with its `date` and its `games`. |
| `teams` | String | JSON-encoded list of teams, each with a Yahoo team id. |
| `current_week` | Int64 | Week number within the league's current season phase, counting from 1. |
| `current_season_phase` | String | Phase of the season currently in effect (e.g., "season.phase.season", "season.phase.offseason"). |
| `current_season` | Int64 | Season the league is currently playing, as the four-digit starting year. |
| `current_league_season` | String | JSON-encoded list of the league's current season, with its name, its season and sometimes its start and end dates. |
| `league_seasons` | String | JSON-encoded list of the seasons for which Yahoo carries data for this league. |
| `league_weeks` | String | JSON-encoded list of the league's week nodes for the season. |
| `current_season_league_weeks` | String | JSON-encoded list of the week nodes making up the current league season. |
| `current_game_season_phase` | String | Season phase of the games the league feed is currently serving. |
| `conferences` | String | JSON-encoded list of the league's conference nodes, each carrying an id, a name and its member teams. |
| `sport_sport_id` | String | Yahoo identifier of the sport the league belongs to. |
| `sport_name` | String | Sport, such as `Football`. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_league_filters_data-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_league_filters_data-example}

```python
yahoo_league_filters_data()
```

## yahoo_league_future_odds

Yahoo shangrila persisted query `leagueFutureOdds` -> one row per `leagues` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueFutureOdds`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueFutureOdds](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueFutureOdds)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  |  | `Y` | league query parameter. |
| `betCategories` | `bet_categories` |  |  | `Y` | betCategories query parameter. |

### Returns {#yahoo_league_future_odds-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `bets` | String | JSON-encoded list of the betting markets offered on the event (spread, moneyline and total). |
| `league` | String | Short name of the league, such as `NCAAF`; null for soccer. |
| `display_short` | String | Short league label used in navigation and compact UI (e.g., "NCAA FB"). |
| `name` | String | Name of the sport when the row has no league, such as `Soccer`. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_league_future_odds-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_league_future_odds-example}

```python
yahoo_league_future_odds()
```

## yahoo_league_game_ids

Yahoo shangrila persisted query `leagueGameIds` -> one row per `leagues` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueGameIds`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueGameIds](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueGameIds)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `count` | `count` |  |  | `Y` | count query parameter. |
| `league` | `league` |  |  | `Y` | league query parameter. |
| `week` | `week` |  |  | `Y` | Week number within the season. |
| `date` | `date` |  |  | `Y` | date query parameter. |
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |
| `gameStatusOrder` | `game_status_order` |  |  | `Y` | gameStatusOrder query parameter. |
| `startTimeOrder` | `start_time_order` |  |  | `Y` | startTimeOrder query parameter. |
| `dateFlipOffset` | `date_flip_offset` |  |  | `Y` | dateFlipOffset query parameter. |
| `seasonPhase` | `season_phase` |  |  | `Y` | seasonPhase query parameter. |
| `conferenceIds` | `conference_ids` |  |  | `Y` | conferenceIds query parameter. |
| `top25` | `top25` |  |  | `Y` | top25 query parameter. |
| `gameDayQueryType` | `game_day_query_type` |  |  | `Y` | gameDayQueryType query parameter. |

### Returns {#yahoo_league_game_ids-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `alias_url` | String | Absolute sports.yahoo.com URL of the entity's page (e.g., "https://sports.yahoo.com/ncaaf/players/464024/"). |
| `alias_navigation_links` | String | JSON-encoded map of navigation links (scores, standings, teams) hanging off the entity's Yahoo alias. |
| `current_week` | Int64 | Week number within the league's current season phase, counting from 1. |
| `games` | String | JSON-encoded list of games, each with its Yahoo game id. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_league_game_ids-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_league_game_ids-example}

```python
yahoo_league_game_ids()
```

## yahoo_league_game_ids_by_date

Yahoo shangrila persisted query `leagueGameIdsByDate` -> one row per `leagues` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueGameIdsByDate`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueGameIdsByDate](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueGameIdsByDate)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `leagues` | `leagues` |  |  | `Y` | leagues query parameter. |
| `week` | `week` |  |  | `Y` | Week number within the season. |
| `dates` | `dates` |  |  | `Y` | Date or date range filter (YYYYMMDD or YYYYMMDD-YYYYMMDD). |
| `startRange` | `start_range` |  |  | `Y` | startRange query parameter. |
| `endRange` | `end_range` |  |  | `Y` | endRange query parameter. |
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |
| `seasonPhases` | `season_phases` |  |  | `Y` | seasonPhases query parameter. |
| `conferenceIds` | `conference_ids` |  |  | `Y` | conferenceIds query parameter. |
| `divisionIds` | `division_ids` |  |  | `Y` | divisionIds query parameter. |
| `top25` | `top25` |  |  | `Y` | top25 query parameter. |
| `tournamentIds` | `tournament_ids` |  |  | `Y` | tournamentIds query parameter. |
| `isTennis` | `is_tennis` |  |  | `Y` | isTennis query parameter. |

### Returns {#yahoo_league_game_ids_by_date-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `display_short` | String | Short league label used in navigation and compact UI (e.g., "NCAA FB"). |
| `full_name` | String | Yahoo's key for the league, such as `nfl`. |
| `name` | String | Full name of the league, such as `National Football League`. |
| `current_week` | Int64 | Week number within the league's current season phase, counting from 1. |
| `current_game_season_phase` | String | Season phase of the games the league feed is currently serving. |
| `current_league_season` | String | JSON-encoded list of the league's current season, with its name, its season and sometimes its start and end dates. |
| `games` | String | JSON-encoded list of games, each with its Yahoo game id. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_league_game_ids_by_date-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_league_game_ids_by_date-example}

```python
yahoo_league_game_ids_by_date()
```

## yahoo_league_games_by_round

Yahoo shangrila persisted query `leagueGamesByRound` -> one row per `leagues` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueGamesByRound`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueGamesByRound](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueGamesByRound)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  |  | `Y` | league query parameter. |
| `tournamentRoundIds` | `tournament_round_ids` |  |  | `Y` | tournamentRoundIds query parameter. |
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |

### Returns {#yahoo_league_games_by_round-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `start_date` | String | Date it starts, with its UTC offset, such as `2026-11-26-08:00`. |
| `away_score` | Float64 | Away team's score. |
| `home_score` | Float64 | Home team's score. |
| `broadcast_channels` | String | JSON-encoded list of the channels broadcasting the event. |
| `tournament_id` | String | Yahoo's number for the tournament the game belongs to; null outside a tournament. |
| `tournament_round_id` | String | Yahoo's id for the tournament round, such as `FIRST_ROUND`. |
| `start_time` | String | Start time, with its UTC offset, such as `2025-06-30T19:05:00-05:00`. |
| `status` | String | Status, such as `PREGAME` or `FINAL`. |
| `status_display_name` | String | Short game or event status as shown on the scoreboard (e.g., "Final", "12:00 pm ET"). |
| `winning_team_id` | String | Composite Yahoo team id of the side that won the game (e.g., "ncaaf.t.29"). |
| `alias_url` | String | Absolute sports.yahoo.com URL of the entity's page (e.g., "https://sports.yahoo.com/ncaaf/players/464024/"). |
| `away_team_team_id` | String | Yahoo composite team id of the away team (e.g., "ncaaf.t.29"). |
| `away_team_display_name` | String | Short name of the away team, such as `Chi Cubs`. |
| `away_team_abbreviation` | String | Away team's abbreviation, such as `BAL`. |
| `away_team_team_logo_white_url` | String | Image URL of the away team's white logo, for dark backgrounds. |
| `away_team_team_logo_url` | String | Image URL of the away team's standard logo. |
| `away_team_rank_polls` | String | JSON-encoded list of the poll rankings the away team currently holds. |
| `away_team_team_tournament_info_seed` | Int64 | Seed of the away team in the tournament, such as 12 in the NCAA tournament. |
| `home_team_team_id` | String | Yahoo composite team id of the home team (e.g., "ncaaf.t.29"). |
| `home_team_display_name` | String | Short name of the home team, such as `Chi Cubs`. |
| `home_team_abbreviation` | String | Home team's abbreviation, such as `BAL`. |
| `home_team_team_logo_white_url` | String | Image URL of the home team's white logo, for dark backgrounds. |
| `home_team_team_logo_url` | String | Image URL of the home team's standard logo. |
| `home_team_rank_polls` | String | JSON-encoded list of the poll rankings the home team currently holds. |
| `home_team_team_tournament_info_seed` | Int64 | Seed of the home team in the tournament, such as 12 in the NCAA tournament. |
| `region_display_name` | String | Region of the tournament bracket, such as `Midwest`. |
| `region` | String | Bracket region of the game; null where Yahoo does not send it. |
| `alias` | String | JSON-encoded Yahoo alias object for the entity, carrying the site URL, path and subpage routing used to build links to its page. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_league_games_by_round-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_league_games_by_round-example}

```python
yahoo_league_games_by_round()
```

## yahoo_league_info

Yahoo shangrila persisted query `leagueInfo` -> one row per `leagues` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueInfo`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueInfo](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueInfo)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  |  | `Y` | league query parameter. |

### Returns {#yahoo_league_info-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `display_short` | String | Short league label used in navigation and compact UI (e.g., "NCAA FB"). |
| `name` | String | Full name of the league, such as `National Football League`. |
| `full_name` | String | Yahoo's key for the league, such as `nfl`. |
| `short_name` | String | Short name of the league, such as `NFL`. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_league_info-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_league_info-example}

```python
yahoo_league_info()
```

## yahoo_league_injuries

Yahoo shangrila persisted query `leagueInjuries` -> one row per `leagues.teams` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueInjuries`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueInjuries](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueInjuries)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `leagueId` | `league_id` |  |  | `Y` | leagueId query parameter. |

### Returns {#yahoo_league_injuries-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `team_id` | String | Yahoo team id, such as `nfl.t.21`. |
| `nickname` | String | Team's nickname, such as `Eagles`. |
| `full_name` | String | Team's full name, such as `Philadelphia Eagles`. |
| `location` | String | City or place the team is named for, such as `Philadelphia`. |
| `display_name` | String | Name as Yahoo displays it: a team's short name such as `Philadelphia`, or a player's full name. |
| `primary_color` | String | Team's main color, as a hex code without the `#`. |
| `abbreviation` | String | Team abbreviation, such as `PHI`. |
| `alias` | String | JSON-encoded Yahoo alias object for the entity, carrying the site URL, path and subpage routing used to build links to its page. |
| `team_logo_white` | String | JSON-encoded image node for the team's white knockout logo. |
| `team_logo` | String | Logo of the team; null when Yahoo sends no team. |
| `players` | String | JSON-encoded list of the team's injured players; null when Yahoo sends no team. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_league_injuries-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_league_injuries-example}

```python
yahoo_league_injuries()
```

## yahoo_league_names

Yahoo shangrila persisted query `leagueNames` -> one row per `leagues` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueNames`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueNames](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueNames)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `leagues` | `leagues` |  |  | `Y` | leagues query parameter. |

### Returns {#yahoo_league_names-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `league_id` | String | Yahoo's number for the league, such as 2 for the NFL. |
| `short_name` | String | Short name of the league, such as `NFL`. |
| `full_name` | String | Yahoo's key for the league, such as `nfl`. |
| `name` | String | Full name of the league, such as `National Football League`. |
| `display_short` | String | Short league label used in navigation and compact UI (e.g., "NCAA FB"). |
| `display_abbr` | String | Compact league abbreviation used in dense UI (e.g., "NCAAF"). |
| `current_season` | Int64 | Season the league is currently playing, as the four-digit starting year. |
| `league_seasons` | String | JSON-encoded list of the seasons for which Yahoo carries data for this league. |
| `alias_url` | String | Absolute sports.yahoo.com URL of the entity's page (e.g., "https://sports.yahoo.com/ncaaf/players/464024/"). |
| `alias_path` | String | Site-relative path portion of the entity's Yahoo alias (e.g., "/ncaaf/teams/tcu/"). |
| `alias_subpages` | String | JSON-encoded list of subpage aliases (roster, schedule, stats) available beneath the entity's Yahoo page. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_league_names-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_league_names-example}

```python
yahoo_league_names()
```

## yahoo_league_prop_odds

Yahoo shangrila persisted query `leaguePropOdds` -> one row per `leagues` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leaguePropOdds`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leaguePropOdds](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leaguePropOdds)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `count` | `count` |  |  | `Y` | count query parameter. |
| `league` | `league` |  |  | `Y` | league query parameter. |

### Returns {#yahoo_league_prop_odds-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `nfl_games` | String | JSON-encoded list of NFL games; an empty list, or null, on the rows of other leagues. |
| `league` | String | Short name of the league, such as `NFL`. |
| `display_short` | String | Short league label used in navigation and compact UI (e.g., "NCAA FB"). |
| `nba_games` | String | JSON-encoded list of NBA games; an empty list, or null, on the rows of other leagues. |
| `ncaab_games` | String | JSON-encoded list of men's college basketball games; an empty list, or null, on the rows of other leagues. |
| `mlb_games` | String | JSON-encoded list of MLB games; an empty list, or null, on the rows of other leagues. |
| `nhl_games` | String | JSON-encoded list of NHL games; an empty list, or null, on the rows of other leagues. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_league_prop_odds-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_league_prop_odds-example}

```python
yahoo_league_prop_odds()
```

## yahoo_league_standings

Yahoo shangrila persisted query `leagueStandings` -> one row per `leagues` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueStandings`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueStandings](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueStandings)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  |  | `Y` | league query parameter. |
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |
| `seasonPhase` | `season_phase` |  |  | `Y` | seasonPhase query parameter. |

### Returns {#yahoo_league_standings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `current_season_phase` | String | Phase of the season currently in effect (e.g., "season.phase.season", "season.phase.offseason"). |
| `current_league_season` | String | JSON-encoded list of the league's current season, with its name, its season and sometimes its start and end dates. |
| `league_seasons` | String | JSON-encoded list of the seasons for which Yahoo carries data for this league. |
| `teams` | String | JSON-encoded list of teams, each with a Yahoo team id. |
| `bets` | String | JSON-encoded list of the betting markets offered on the event (spread, moneyline and total). |
| `divisions` | String | JSON-encoded list of the league's division nodes, each carrying its member conferences and teams. |
| `conferences` | String | JSON-encoded list of the league's conference nodes, each carrying an id, a name and its member teams. |
| `sport_name` | String | Sport, such as `Football`. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_league_standings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_league_standings-example}

```python
yahoo_league_standings()
```

## yahoo_league_stats_by_team

Yahoo shangrila persisted query `leagueStatsByTeam` -> one row per `leagues` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueStatsByTeam`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueStatsByTeam](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueStatsByTeam)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `leagues` | `leagues` |  |  | `Y` | leagues query parameter. |
| `count` | `count` |  |  | `Y` | count query parameter. |
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |
| `leagueStructureId` | `league_structure_id` |  |  | `Y` | leagueStructureId query parameter. |
| `baseballCutType` | `baseball_cut_type` |  |  | `Y` | baseballCutType query parameter. |
| `basketballCutType` | `basketball_cut_type` |  |  | `Y` | basketballCutType query parameter. |
| `footballCutType` | `football_cut_type` |  |  | `Y` | footballCutType query parameter. |
| `hockeyCutType` | `hockey_cut_type` |  |  | `Y` | hockeyCutType query parameter. |

### Returns {#yahoo_league_stats_by_team-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `short_name` | String | Short name of the league, such as `NFL`. |
| `full_name` | String | Yahoo's key for the league, such as `nfl`. |
| `name` | String | Full name of the league, such as `National Football League`. |
| `football_stats` | String | JSON-encoded football statistics block returned by the league stats query. |
| `sport_sport_id` | String | Yahoo identifier of the sport the league belongs to. |
| `sport_name` | String | Sport, such as `Football`. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_league_stats_by_team-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_league_stats_by_team-example}

```python
yahoo_league_stats_by_team()
```

## yahoo_league_stats_individual

Yahoo shangrila persisted query `leagueStatsIndividual` -> one row per `leagues` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueStatsIndividual`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueStatsIndividual](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueStatsIndividual)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `leagues` | `leagues` |  |  | `Y` | leagues query parameter. |
| `count` | `count` |  |  | `Y` | count query parameter. |
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |
| `qualified` | `qualified` |  |  | `Y` | qualified query parameter. |
| `leagueStructureId` | `league_structure_id` |  |  | `Y` | leagueStructureId query parameter. |
| `baseballCutType` | `baseball_cut_type` |  |  | `Y` | baseballCutType query parameter. |
| `baseballPosition` | `baseball_position` |  |  | `Y` | baseballPosition query parameter. |
| `basketballCutType` | `basketball_cut_type` |  |  | `Y` | basketballCutType query parameter. |
| `basketballPosition` | `basketball_position` |  |  | `Y` | basketballPosition query parameter. |
| `footballCutType` | `football_cut_type` |  |  | `Y` | footballCutType query parameter. |
| `hockeyCutType` | `hockey_cut_type` |  |  | `Y` | hockeyCutType query parameter. |
| `hockeyPosition` | `hockey_position` |  |  | `Y` | hockeyPosition query parameter. |
| `golfSortStat` | `golf_sort_stat` |  |  | `Y` | golfSortStat query parameter. |
| `golfStatIds` | `golf_stat_ids` |  |  | `Y` | golfStatIds query parameter. |
| `motorsportsSortStat` | `motorsports_sort_stat` |  |  | `Y` | motorsportsSortStat query parameter. |
| `motorsportsStatIds` | `motorsports_stat_ids` |  |  | `Y` | motorsportsStatIds query parameter. |

### Returns {#yahoo_league_stats_individual-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `short_name` | String | Short name of the league, such as `NFL`. |
| `full_name` | String | Yahoo's key for the league, such as `nfl`. |
| `name` | String | Full name of the league, such as `National Football League`. |
| `football_stats` | String | JSON-encoded football statistics block returned by the league stats query. |
| `sport_sport_id` | String | Yahoo identifier of the sport the league belongs to. |
| `sport_name` | String | Sport, such as `Football`. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_league_stats_individual-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_league_stats_individual-example}

```python
yahoo_league_stats_individual()
```

## yahoo_league_stats_overview

Yahoo shangrila persisted query `leagueStatsOverview` -> one row per `leagues` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueStatsOverview`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueStatsOverview](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueStatsOverview)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `leagues` | `leagues` |  |  | `Y` | leagues query parameter. |
| `count` | `count` |  |  | `Y` | count query parameter. |
| `week` | `week` |  |  | `Y` | Week number within the season. |
| `weekSeasonPhase` | `week_season_phase` |  |  | `Y` | weekSeasonPhase query parameter. |
| `seasonPhase` | `season_phase` |  |  | `Y` | seasonPhase query parameter. |
| `leagueStructureId` | `league_structure_id` |  |  | `Y` | leagueStructureId query parameter. |
| `golfSortStat` | `golf_sort_stat` |  |  | `Y` | golfSortStat query parameter. |
| `golfStatIds` | `golf_stat_ids` |  |  | `Y` | golfStatIds query parameter. |
| `motorsportsSortStat` | `motorsports_sort_stat` |  |  | `Y` | motorsportsSortStat query parameter. |
| `motorsportsStatIds` | `motorsports_stat_ids` |  |  | `Y` | motorsportsStatIds query parameter. |

### Returns {#yahoo_league_stats_overview-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `short_name` | String | Short name of the league, such as `NFL`. |
| `full_name` | String | Yahoo's key for the league, such as `nfl`. |
| `name` | String | Full name of the league, such as `National Football League`. |
| `weekly_football` | String | JSON-encoded football leader boards of one week, with the season and season phase of each. |
| `individual_football` | String | JSON-encoded football leader boards of players, for the league or for the team asked for. |
| `team_football` | String | JSON-encoded football leader boards of teams, for the league or for the team asked for. |
| `sport_sport_id` | String | Yahoo identifier of the sport the league belongs to. |
| `sport_name` | String | Sport, such as `Football`. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_league_stats_overview-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_league_stats_overview-example}

```python
yahoo_league_stats_overview()
```

## yahoo_league_stats_weekly

Yahoo shangrila persisted query `leagueStatsWeekly` -> one row per `leagues` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueStatsWeekly`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueStatsWeekly](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueStatsWeekly)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `leagues` | `leagues` |  |  | `Y` | leagues query parameter. |
| `count` | `count` |  |  | `Y` | count query parameter. |
| `week` | `week` |  |  | `Y` | Week number within the season. |
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |
| `seasonPhase` | `season_phase` |  |  | `Y` | seasonPhase query parameter. |

### Returns {#yahoo_league_stats_weekly-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `short_name` | String | Short name of the league, such as `NFL`. |
| `full_name` | String | Yahoo's key for the league, such as `nfl`. |
| `name` | String | Full name of the league, such as `National Football League`. |
| `football_stats` | String | JSON-encoded football statistics block returned by the league stats query. |
| `sport_sport_id` | String | Yahoo identifier of the sport the league belongs to. |
| `sport_name` | String | Sport, such as `Football`. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_league_stats_weekly-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_league_stats_weekly-example}

```python
yahoo_league_stats_weekly()
```

## yahoo_league_team_ids

Yahoo shangrila persisted query `leagueTeamIds` -> one row per `leagues` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueTeamIds`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueTeamIds](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueTeamIds)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  |  | `Y` | league query parameter. |
| `divisionIds` | `division_ids` |  |  | `Y` | divisionIds query parameter. |
| `getTeamsByDivision` | `get_teams_by_division` |  |  | `Y` | getTeamsByDivision query parameter. |

### Returns {#yahoo_league_team_ids-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `short_name` | String | Short name of the league, such as `NFL`. |
| `teams` | String | JSON-encoded list of teams, each with a Yahoo team id. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_league_team_ids-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_league_team_ids-example}

```python
yahoo_league_team_ids()
```

## yahoo_league_teams

Yahoo shangrila persisted query `leagueTeams` -> one row per `leagues` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueTeams`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueTeams](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueTeams)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  |  | `Y` | league query parameter. |
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |
| `divisionIds` | `division_ids` |  |  | `Y` | divisionIds query parameter. |
| `getTeamsByDivision` | `get_teams_by_division` |  |  | `Y` | getTeamsByDivision query parameter. |

### Returns {#yahoo_league_teams-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `short_name` | String | Short name of the league, such as NCAAF. |
| `teams` | String | Teams in the league as a JSON-style text array, with fields for each team including `teamId`, `displayName` and `fullName`. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_league_teams-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_league_teams-example}

```python
yahoo_league_teams()
```

## yahoo_leagues_season_states

Yahoo shangrila persisted query `leaguesSeasonStates` -> one row per `leagues` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leaguesSeasonStates`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leaguesSeasonStates](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leaguesSeasonStates)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `leagues` | `leagues` |  |  | `Y` | leagues query parameter. |

### Returns {#yahoo_leagues_season_states-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `name` | String | Full name of the league, such as `National Football League`. |
| `short_name` | String | Short name of the league, such as `NFL`. |
| `full_name` | String | Yahoo's key for the league, such as `nfl`. |
| `display_short` | String | Short league label used in navigation and compact UI (e.g., "NCAA FB"). |
| `current_season_phase` | String | Phase of the season currently in effect (e.g., "season.phase.season", "season.phase.offseason"). |
| `current_week` | Float64 | Week number within the league's current season phase, counting from 1. |
| `current_season` | Float64 | Season the league is currently playing, as the four-digit starting year. |
| `stats_season` | String | JSON-encoded list of the season the statistics cover, with its name and season. |
| `league_weeks` | String | JSON-encoded list of the league's week nodes for the season. |
| `league_seasons` | String | JSON-encoded list of the seasons for which Yahoo carries data for this league. |
| `bye_weeks` | String | JSON-encoded list of the week numbers in which the team has no scheduled game. |
| `divisions` | String | JSON-encoded list of the league's division nodes, each carrying its member conferences and teams. |
| `sport_name` | String | Sport, such as `Football`. |
| `alias_url` | String | Absolute sports.yahoo.com URL of the entity's page (e.g., "https://sports.yahoo.com/ncaaf/players/464024/"). |
| `alias_subpages` | String | JSON-encoded list of subpage aliases (roster, schedule, stats) available beneath the entity's Yahoo page. |
| `alias` | String | JSON-encoded Yahoo alias object for the entity, carrying the site URL, path and subpage routing used to build links to its page. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_leagues_season_states-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_leagues_season_states-example}

```python
yahoo_leagues_season_states()
```
