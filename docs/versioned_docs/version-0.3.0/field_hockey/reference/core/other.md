---
title: "Field hockey — ESPN core API (v2) — Other"
sidebar_label: "Other"
sidebar_position: 3
description: "Field hockey — ESPN core API (v2) — Other — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Field hockey — ESPN core API (v2) — Other

## espn_field_hockey_league_root

League root.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/field-hockey/leagues/womens-college-field-hockey`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/field-hockey/leagues/womens-college-field-hockey](https://sports.core.api.espn.com/v2/sports/field-hockey/leagues/womens-college-field-hockey)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `womens-college-field-hockey` (required; no default). `womens-college-field-hockey`, the only league https://sports.core.api.espn.com/v2/sports/field-hockey/leagues lists. |

### Returns {#espn_field_hockey_league_root-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this league record (e.g., the NBA league root). |
| `id` | Int64 | ESPN numeric identifier for the league (e.g., 46 for the NBA). |
| `guid` | String | ESPN globally unique identifier (UUID) for the league. |
| `uid` | String | ESPN universal identifier for the league, combining sport and league ids (e.g., "s:40~l:46"). |
| `name` | String | Full official name of the league (e.g., "National Basketball Association"). |
| `display_name` | String | Display name of the league (e.g., "NBA"). |
| `abbreviation` | String | Short abbreviation of the league (e.g., "NBA"). |
| `short_name` | String | Short name of the league (e.g., "NBA"). |
| `midsize_name` | String | Medium-length league name; for rugby and rugby league, the league id again. |
| `slug` | String | URL-friendly lowercase identifier for the league (e.g., "nba"). |
| `is_tournament` | Boolean | Whether the league is a tournament-style competition rather than a standing league. |
| `links` | String | JSON-encoded list of link nodes for the league's ESPN web pages, each with href, text, rel, language and access flags. |
| `logos` | String | JSON-encoded list of league logo image nodes, each with href, width, height, rel and last-updated timestamp. |
| `gender` | String | Gender of the league's competitors, as an uppercase string (e.g., "MALE"). |
| `season_$ref` | String | URL of the ESPN Core API resource for the league's current season. |
| `season_year` | Int64 | Year ESPN uses to label the current season. For a season that crosses calendar years, basketball and hockey leagues use the year it ends (2027 for 2026-27); American football and soccer use the year it starts. |
| `season_start_date` | String | Start date and time of the current season as an ISO 8601 UTC timestamp (e.g., "2026-09-30T07:00Z"). |
| `season_end_date` | String | End date and time of the current season as an ISO 8601 UTC timestamp (e.g., "2027-06-26T06:59Z"). |
| `season_display_name` | String | Display label of the current season (e.g., "2026-27"). |
| `season_type_$ref` | String | URL of the ESPN Core API resource for the current season type (e.g., preseason, regular season). |
| `season_type_id` | Int64 | ESPN identifier of the current season type (e.g., 1 for preseason). |
| `season_type_type` | Int64 | Numeric code of the current season type (e.g., 1 for preseason). |
| `season_type_name` | String | Name of the current season type (e.g., "Preseason"). |
| `season_type_abbreviation` | String | Short abbreviation of the current season type (e.g., "pre"). |
| `season_type_year` | Int64 | Season year the current season type belongs to (e.g., 2027). |
| `season_type_start_date` | String | Start date and time of the current season type as an ISO 8601 UTC timestamp (e.g., "2026-09-30T07:00Z"). |
| `season_type_end_date` | String | End date and time of the current season type as an ISO 8601 UTC timestamp (e.g., "2026-10-20T06:59Z"). |
| `season_type_has_groups` | Boolean | Whether the current season type has groups (conferences/divisions). |
| `season_type_has_standings` | Boolean | Whether standings are published for the current season type. |
| `season_type_has_legs` | Boolean | Whether the current season type is split into legs. |
| `season_type_groups_$ref` | String | URL of the ESPN Core API groups resource for the current season type. |
| `season_type_slug` | String | URL-friendly identifier of the current season type (e.g., "preseason"). |
| `season_types_$ref` | String | URL of the ESPN Core API resource listing all season types for the current season. |
| `season_types_count` | Int64 | Total number of season types in the current season (e.g., 5). |
| `season_types_page_index` | Int64 | Index of the current page of the season types listing (1-based). |
| `season_types_page_size` | Int64 | Number of season types returned per page in the listing. |
| `season_types_page_count` | Int64 | Total number of pages in the season types listing. |
| `season_types_items` | String | JSON-encoded list of season type nodes for the current season, each with id, name, abbreviation, dates, and links to groups, weeks and corrections. |
| `season_rankings_$ref` | String | URL of the ESPN Core API rankings resource for the current season. |
| `seasons_$ref` | String | URL of the ESPN Core API resource listing all seasons for the league. |
| `teams_$ref` | String | URL of the ESPN Core API teams resource for the league's current season. |
| `group_$ref` | String | URL of the ESPN Core API group resource (league-level group within the current season type). |
| `groups_$ref` | String | URL of the ESPN Core API groups resource (conferences/divisions) for the current season type. |
| `events_$ref` | String | URL of the ESPN Core API events resource listing the league's games. |
| `rankings_$ref` | String | URL of the ESPN Core API rankings resource for the league. |
| `calendar_$ref` | String | URL of the ESPN Core API calendar resource for the league. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_field_hockey_league_root-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_field_hockey_league_root-example}

```python
espn_field_hockey_league_root(league='womens-college-field-hockey')
```

## espn_field_hockey_seasons

Seasons.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/field-hockey/leagues/womens-college-field-hockey/seasons`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/field-hockey/leagues/womens-college-field-hockey/seasons?limit=200](https://sports.core.api.espn.com/v2/sports/field-hockey/leagues/womens-college-field-hockey/seasons?limit=200)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `womens-college-field-hockey` (required; no default). `womens-college-field-hockey`, the only league https://sports.core.api.espn.com/v2/sports/field-hockey/leagues lists. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_field_hockey_seasons-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API season resource that this row links to (e.g., ".../leagues/nba/seasons/2027"). |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_field_hockey_seasons-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_field_hockey_seasons-example}

```python
espn_field_hockey_seasons(league='womens-college-field-hockey')
```

## espn_field_hockey_games

Events.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/field-hockey/leagues/womens-college-field-hockey/events`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/field-hockey/leagues/womens-college-field-hockey/events?limit=500](https://sports.core.api.espn.com/v2/sports/field-hockey/leagues/womens-college-field-hockey/events?limit=500)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `womens-college-field-hockey` (required; no default). `womens-college-field-hockey`, the only league https://sports.core.api.espn.com/v2/sports/field-hockey/leagues lists. |
| `dates` | `dates` |  |  | `Y` | Date or date range filter (YYYYMMDD or YYYYMMDD-YYYYMMDD). |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_field_hockey_games-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API event resource the row links to, e.g. "http://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/events/{event_id}". |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_field_hockey_games-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_field_hockey_games-example}

```python
espn_field_hockey_games(league='womens-college-field-hockey')
```

## espn_field_hockey_game

Event.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/field-hockey/leagues/womens-college-field-hockey/events/{event_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/field-hockey/leagues/womens-college-field-hockey/events/401920142](https://sports.core.api.espn.com/v2/sports/field-hockey/leagues/womens-college-field-hockey/events/401920142)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `womens-college-field-hockey` (required; no default). `womens-college-field-hockey`, the only league https://sports.core.api.espn.com/v2/sports/field-hockey/leagues lists. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |

### Returns {#espn_field_hockey_game-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this event (game), the canonical link to the event record. |
| `id` | Int64 | ESPN numeric identifier for the event (game). |
| `uid` | String | ESPN universal identifier string for the event, which combines the sport, league and event id. |
| `date` | String | Scheduled start date and time of the event in ISO 8601 UTC form (e.g., "2025-10-22T00:00Z"). |
| `name` | String | Full event name, normally the matchup written as away team at home team. |
| `short_name` | String | Abbreviated event name using team abbreviations, normally away at home. |
| `time_valid` | Boolean | Whether the event's scheduled start time is confirmed. True means the listed time is valid, and false means it is a placeholder. |
| `competitions` | String | JSON-encoded list of the event's competition nodes, each holding the matchup details (teams, status, and similar) for the game. |
| `alternate_ids_sdr` | String | Id of the team or game in ESPN's older SDR system. |
| `season_$ref` | String | URL of the ESPN Core API season resource that the event belongs to. |
| `season_type_$ref` | String | URL of the ESPN Core API season type resource (e.g., regular season or postseason) that the event belongs to. |
| `league_$ref` | String | URL of the ESPN Core API league resource (e.g., the NBA) that the event belongs to. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_field_hockey_game-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_field_hockey_game-example}

```python
espn_field_hockey_game(league='womens-college-field-hockey', event_id='401920142')
```

## espn_field_hockey_teams_core

Teams core.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/field-hockey/leagues/womens-college-field-hockey/teams`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/field-hockey/leagues/womens-college-field-hockey/teams?limit=1000&page=1](https://sports.core.api.espn.com/v2/sports/field-hockey/leagues/womens-college-field-hockey/teams?limit=1000&page=1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `womens-college-field-hockey` (required; no default). `womens-college-field-hockey`, the only league https://sports.core.api.espn.com/v2/sports/field-hockey/leagues lists. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |
| `page` | `page` |  |  | `Y` | page query parameter. |

### Returns {#espn_field_hockey_teams_core-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | Core v2 URL of one team in the league (.../teams/{team_id}); one row per team on the requested page. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_field_hockey_teams_core-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_field_hockey_teams_core-example}

```python
espn_field_hockey_teams_core(league='womens-college-field-hockey')
```

## espn_field_hockey_team_core

Team core.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/field-hockey/leagues/womens-college-field-hockey/teams/{team_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/field-hockey/leagues/womens-college-field-hockey/teams/77](https://sports.core.api.espn.com/v2/sports/field-hockey/leagues/womens-college-field-hockey/teams/77)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `womens-college-field-hockey` (required; no default). `womens-college-field-hockey`, the only league https://sports.core.api.espn.com/v2/sports/field-hockey/leagues lists. |
| `team_id` | `team_id` |  | `Y` |  | team_id path parameter. |

### Returns {#espn_field_hockey_team_core-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this team in the given season (the team record itself). |
| `id` | Int64 | ESPN numeric team identifier (e.g., 4). |
| `guid` | String | ESPN globally unique identifier (UUID) for the team. |
| `uid` | String | ESPN universal identifier string encoding sport, league and team (e.g., "s:40~l:46~t:4"). |
| `slug` | String | Lowercase hyphenated URL slug for the team (e.g., "chicago-bulls"). |
| `location` | String | Geographic location portion of the team name (e.g., "Chicago"). |
| `name` | String | Team nickname without the location (e.g., "Bulls"). |
| `nickname` | String | Nickname ESPN gives the team, often the same as its name. |
| `abbreviation` | String | Short uppercase team code used by ESPN (e.g., "CHI"). |
| `display_name` | String | Full team name combining location and nickname (e.g., "Chicago Bulls"). |
| `short_display_name` | String | Shortened display name of the team, typically the nickname (e.g., "Bulls"). |
| `color` | String | Primary team brand color as a hex RGB string without the leading hash (e.g., "ce1141"). |
| `is_active` | Boolean | Whether the team is currently active in the league. |
| `is_all_star` | Boolean | Whether the team is an All-Star exhibition team rather than a regular franchise team. |
| `logos` | String | JSON-encoded list of team logo image nodes, each with href, width, height, rel and last-updated timestamp. |
| `links` | String | JSON-encoded list of ESPN web link nodes for the team (e.g., the clubhouse page), each with href, rel, text, language and premium/external flags. |
| `alternate_ids_sdr` | String | Id of the team or game in ESPN's older SDR system. |
| `record_$ref` | String | URL of the ESPN Core API resource for the team's win-loss records for the season. |
| `groups_$ref` | String | URL of the ESPN Core API resource for the league groups (conference/division) the team belongs to in the season. |
| `events_$ref` | String | URL of the ESPN Core API resource listing the team's events (games) for the season. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_field_hockey_team_core-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_field_hockey_team_core-example}

```python
espn_field_hockey_team_core(league='womens-college-field-hockey', team_id='77')
```

### See Also {#espn_field_hockey_team_core-see-also}

- [`espn_field_hockey_team`](../site.md#espn_field_hockey_team) — the same team from Site v2.
