---
title: "Yahoo Sports — Yahoo Sports Shangrila (graphite-secure.sports.yahoo.com) — Team"
sidebar_label: "Team"
sidebar_position: 8
description: "Yahoo Sports — Yahoo Sports Shangrila (graphite-secure.sports.yahoo.com) — Team — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Yahoo Sports — Yahoo Sports Shangrila (graphite-secure.sports.yahoo.com) — Team

**See also** (this API family):

- [cfbfastR](https://cfbfastR.sportsdataverse.org) — R sister package for college football
- [Yahoo Sports](https://sports.yahoo.com) — data origin (unofficial, undocumented endpoints)

## yahoo_team_injuries

Yahoo shangrila persisted query `teamInjuries` -> one row per `teams` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/teamInjuries`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/teamInjuries](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/teamInjuries)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `teamId` | `team_id` |  |  | `Y` | teamId query parameter. |

### Returns {#yahoo_team_injuries-returns}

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
| `players` | String | JSON-encoded list of the team's injured players, each with the injury. |
| `alias_path` | String | Site-relative path portion of the entity's Yahoo alias (e.g., "/ncaaf/teams/tcu/"). |
| `alias_url` | String | Absolute sports.yahoo.com URL of the entity's page (e.g., "https://sports.yahoo.com/ncaaf/players/464024/"). |
| `team_logo_white_url` | String | Absolute URL of the team's white knockout logo, the variant used on dark backgrounds. |
| `team_logo_url` | String | Absolute URL of the team's standard logo image on Yahoo's image CDN. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_team_injuries-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_team_injuries-example}

```python
yahoo_team_injuries()
```

## yahoo_team_playoff_series

Yahoo shangrila persisted query `teamPlayoffSeries` -> one row per `teams.playoffSeries` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/teamPlayoffSeries`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/teamPlayoffSeries](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/teamPlayoffSeries)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `teamId` | `team_id` |  |  | `Y` | teamId query parameter. |
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |

### Returns {#yahoo_team_playoff_series-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `games` | String | JSON-encoded list of games, each with its Yahoo game id. |
| `series_scores` | String | State of the series, as text, such as `Cleveland wins series 4-3`. |
| `low_seed_team_id` | String | Yahoo team id of the lower-seeded team in the series. |
| `high_seed_team_id` | String | Yahoo team id of the better-seeded team in the series. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_team_playoff_series-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_team_playoff_series-example}

```python
yahoo_team_playoff_series()
```

## yahoo_team_roster

Yahoo shangrila persisted query `teamRoster` -> one row per `teams` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/teamRoster`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/teamRoster?teamId=nfl.t.21](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/teamRoster?teamId=nfl.t.21)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `teamId` | `team_id` |  |  | `Y` | teamId query parameter. |
| `playerImageHeight` | `player_image_height` |  |  | `Y` | playerImageHeight query parameter. |
| `playerImageWidth` | `player_image_width` |  |  | `Y` | playerImageWidth query parameter. |

### Returns {#yahoo_team_roster-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `roster` | String | JSON-encoded list of the team's players, some no longer active; `active` in each entry tells them apart. |
| `league_current_season` | Int64 | Season in progress in the league, such as 2026. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_team_roster-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_team_roster-example}

```python
yahoo_team_roster(team_id='nfl.t.21')
```

## yahoo_team_schedule_by_season

Yahoo shangrila persisted query `teamScheduleBySeason` -> one row per `teams` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/teamScheduleBySeason`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/teamScheduleBySeason](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/teamScheduleBySeason)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |
| `teamId` | `team_id` |  |  | `Y` | teamId query parameter. |

### Returns {#yahoo_team_schedule_by_season-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `team_id` | String | Yahoo team id, such as `nfl.t.21`. |
| `display_name` | String | Name as Yahoo displays it: a team's short name such as `Philadelphia`, or a player's full name. |
| `primary_color` | String | Team's main color, as a hex code without the `#`. |
| `secondary_color` | String | Team's second color, as a hex code without the `#`. |
| `gametime_ticket_url` | String | Gametime affiliate ticket-purchase URL for the event or team. |
| `bye_weeks` | String | JSON-encoded list of the week numbers in which the team has no scheduled game. |
| `games` | String | JSON-encoded list of games, each with its Yahoo game id. |
| `leagues` | String | JSON-encoded list of the league nodes the team's schedule spans. |
| `full_name` | String | Team's full name, such as `Philadelphia Eagles`. |
| `abbreviation` | String | Team abbreviation, such as `PHI`. |
| `nickname` | String | Team's nickname, such as `Eagles`. |
| `team_logo_white_url` | String | Absolute URL of the team's white knockout logo, the variant used on dark backgrounds. |
| `team_logo_url` | String | Absolute URL of the team's standard logo image on Yahoo's image CDN. |
| `team_standings_team_record_display_name` | String | The team's record in the standings, such as `4-10`. |
| `alias_url` | String | Absolute sports.yahoo.com URL of the entity's page (e.g., "https://sports.yahoo.com/ncaaf/players/464024/"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_team_schedule_by_season-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_team_schedule_by_season-example}

```python
yahoo_team_schedule_by_season()
```

## yahoo_team_search

Yahoo shangrila persisted query `teamSearch` -> one row per `teams` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/teamSearch`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/teamSearch](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/teamSearch)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `name` | `name` |  |  | `Y` | name query parameter. |
| `imageHeight` | `image_height` |  |  | `Y` | imageHeight query parameter. |
| `imageWidth` | `image_width` |  |  | `Y` | imageWidth query parameter. |

### Returns {#yahoo_team_search-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `team_id` | String | Yahoo team id, such as `nfl.t.21`. |
| `display_name` | String | Name as Yahoo displays it: a team's short name such as `Philadelphia`, or a player's full name. |
| `full_name` | String | Team's full name, such as `Philadelphia Eagles`. |
| `primary_color` | String | Team's main color, as a hex code without the `#`. |
| `secondary_color` | String | Team's second color, as a hex code without the `#`. |
| `abbreviation` | String | Team abbreviation, such as `PHI`. |
| `alias_url` | String | Absolute sports.yahoo.com URL of the entity's page (e.g., "https://sports.yahoo.com/ncaaf/players/464024/"). |
| `alias_path` | String | Site-relative path portion of the entity's Yahoo alias (e.g., "/ncaaf/teams/tcu/"). |
| `league_short_name` | String | Short name of the league, such as `NFL`. |
| `league_display_short` | String | Short league label used in navigation and compact UI (e.g., "NCAA FB"). |
| `league_name` | String | Full name of the league, such as `National Football League`. |
| `team_logo_url` | String | Absolute URL of the team's standard logo image on Yahoo's image CDN. |
| `team_logo_white_url` | String | Absolute URL of the team's white knockout logo, the variant used on dark backgrounds. |
| `alias` | String | JSON-encoded Yahoo alias object for the entity, carrying the site URL, path and subpage routing used to build links to its page. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_team_search-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_team_search-example}

```python
yahoo_team_search()
```

## yahoo_team_stats_leaders_v2

Yahoo shangrila persisted query `teamStatsLeadersV2` -> tables: teams, leagues

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/teamStatsLeadersV2`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/teamStatsLeadersV2](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/teamStatsLeadersV2)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  |  | `Y` | league query parameter. |
| `teamId` | `team_id` |  |  | `Y` | teamId query parameter. |
| `count` | `count` |  |  | `Y` | count query parameter. |
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |
| `baseballCutType` | `baseball_cut_type` |  |  | `Y` | baseballCutType query parameter. |
| `qualified` | `qualified` |  |  | `Y` | qualified query parameter. |
| `includeTeamStats` | `include_team_stats` |  |  | `Y` | includeTeamStats query parameter. |
| `includePlayerStats` | `include_player_stats` |  |  | `Y` | includePlayerStats query parameter. |
| `isBaseball` | `is_baseball` |  |  | `Y` | isBaseball query parameter. |

### Returns {#yahoo_team_stats_leaders_v2-returns}

**`return_parsed=True`** (default) — A dict of polars/pandas DataFrames keyed by the payload's `data` collections (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**teams**

| col_name | type | description |
|---|---|---|
| `display_name` | String | Name as Yahoo displays it: a team's short name such as `Philadelphia`, or a player's full name. |
| `full_name` | String | Team's full name, such as `Philadelphia Eagles`. |
| `nickname` | String | Team's nickname, such as `Eagles`. |
| `team_football` | String | JSON-encoded football leader boards of teams, for the league or for the team asked for. |
| `individual_football` | String | JSON-encoded football leader boards of players, for the league or for the team asked for. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_team_stats_leaders_v2-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_team_stats_leaders_v2-example}

```python
yahoo_team_stats_leaders_v2()
```

## yahoo_team_transactions

Yahoo shangrila persisted query `teamTransactions` -> one row per `teams` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/teamTransactions`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/teamTransactions?teamId=nfl.t.21](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/teamTransactions?teamId=nfl.t.21)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `teamId` | `team_id` |  |  | `Y` | teamId query parameter. |

### Returns {#yahoo_team_transactions-returns}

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
| `transactions` | String | JSON-encoded list of the team's roster transactions over the requested window. |
| `alias_path` | String | Site-relative path portion of the entity's Yahoo alias (e.g., "/ncaaf/teams/tcu/"). |
| `alias_url` | String | Absolute sports.yahoo.com URL of the entity's page (e.g., "https://sports.yahoo.com/ncaaf/players/464024/"). |
| `alias_domain` | String | Site the Yahoo page belongs to, `https://sports.yahoo.com`. |
| `team_logo_white_url` | String | Absolute URL of the team's white knockout logo, the variant used on dark backgrounds. |
| `team_logo_url` | String | Absolute URL of the team's standard logo image on Yahoo's image CDN. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_team_transactions-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_team_transactions-example}

```python
yahoo_team_transactions(team_id='nfl.t.21')
```

## yahoo_teams_basic

Yahoo shangrila persisted query `teamsBasic` -> one row per `teams` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/teamsBasic`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/teamsBasic](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/teamsBasic)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `teamIds` | `team_ids` |  |  | `Y` | teamIds query parameter. |
| `imageHeight` | `image_height` |  |  | `Y` | imageHeight query parameter. |
| `imageWidth` | `image_width` |  |  | `Y` | imageWidth query parameter. |

### Returns {#yahoo_teams_basic-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `team_id` | String | Yahoo team id, such as `nfl.t.21`. |
| `display_name` | String | Name as Yahoo displays it: a team's short name such as `Philadelphia`, or a player's full name. |
| `full_name` | String | Team's full name, such as `Philadelphia Eagles`. |
| `nickname` | String | Team's nickname, such as `Eagles`. |
| `primary_color` | String | Team's main color, as a hex code without the `#`. |
| `secondary_color` | String | Team's second color, as a hex code without the `#`. |
| `abbreviation` | String | Team abbreviation, such as `PHI`. |
| `team_logo_url` | String | Absolute URL of the team's standard logo image on Yahoo's image CDN. |
| `team_logo_white_url` | String | Absolute URL of the team's white knockout logo, the variant used on dark backgrounds. |
| `alias_url` | String | Absolute sports.yahoo.com URL of the entity's page (e.g., "https://sports.yahoo.com/ncaaf/players/464024/"). |
| `alias_path` | String | Site-relative path portion of the entity's Yahoo alias (e.g., "/ncaaf/teams/tcu/"). |
| `league_display_short` | String | Short league label used in navigation and compact UI (e.g., "NCAA FB"). |
| `league_name` | String | Full name of the league, such as `National Football League`. |
| `league_short_name` | String | Short name of the league, such as `NFL`. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_teams_basic-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_teams_basic-example}

```python
yahoo_teams_basic()
```
