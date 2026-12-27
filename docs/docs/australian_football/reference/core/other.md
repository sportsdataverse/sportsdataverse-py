---
title: "Australian football — ESPN core API (v2) — Other"
sidebar_label: "Other"
sidebar_position: 3
description: "Australian football — ESPN core API (v2) — Other — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Australian football — ESPN core API (v2) — Other

## espn_australian_football_league_root

League root.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/australian-football/leagues/afl`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/australian-football/leagues/afl](https://sports.core.api.espn.com/v2/sports/australian-football/leagues/afl)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `afl` (required; no default). `afl`, the only league https://sports.core.api.espn.com/v2/sports/australian-football/leagues lists. |

### Returns {#espn_australian_football_league_root-returns}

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
| `season_type_weeks_$ref` | String | URL of the ESPN Core API weeks resource for the current season type. |
| `season_type_slug` | String | URL-friendly identifier of the current season type (e.g., "preseason"). |
| `season_types_$ref` | String | URL of the ESPN Core API resource listing all season types for the current season. |
| `season_types_count` | Int64 | Total number of season types in the current season (e.g., 5). |
| `season_types_page_index` | Int64 | Index of the current page of the season types listing (1-based). |
| `season_types_page_size` | Int64 | Number of season types returned per page in the listing. |
| `season_types_page_count` | Int64 | Total number of pages in the season types listing. |
| `season_types_items` | String | JSON-encoded list of season type nodes for the current season, each with id, name, abbreviation, dates, and links to groups, weeks and corrections. |
| `season_rankings_$ref` | String | URL of the ESPN Core API rankings resource for the current season. |
| `seasons_$ref` | String | URL of the ESPN Core API resource listing all seasons for the league. |
| `franchises_$ref` | String | URL of the ESPN Core API franchises resource for the league. |
| `teams_$ref` | String | URL of the ESPN Core API teams resource for the league's current season. |
| `group_$ref` | String | URL of the ESPN Core API group resource (league-level group within the current season type). |
| `groups_$ref` | String | URL of the ESPN Core API groups resource (conferences/divisions) for the current season type. |
| `events_$ref` | String | URL of the ESPN Core API events resource listing the league's games. |
| `notes_$ref` | String | URL of the ESPN Core API notes resource for the league. |
| `rankings_$ref` | String | URL of the ESPN Core API rankings resource for the league. |
| `calendar_$ref` | String | URL of the ESPN Core API calendar resource for the league. |
| `transactions_$ref` | String | URL of the ESPN Core API transactions resource for the league. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_australian_football_league_root-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_australian_football_league_root-example}

```python
espn_australian_football_league_root(league='afl')
```

## espn_australian_football_seasons

Seasons.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/australian-football/leagues/afl/seasons`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/australian-football/leagues/afl/seasons?limit=200](https://sports.core.api.espn.com/v2/sports/australian-football/leagues/afl/seasons?limit=200)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `afl` (required; no default). `afl`, the only league https://sports.core.api.espn.com/v2/sports/australian-football/leagues lists. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_australian_football_seasons-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API season resource that this row links to (e.g., ".../leagues/nba/seasons/2027"). |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_australian_football_seasons-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_australian_football_seasons-example}

```python
espn_australian_football_seasons(league='afl')
```

## espn_australian_football_games

Events.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/australian-football/leagues/afl/events`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/australian-football/leagues/afl/events?limit=500](https://sports.core.api.espn.com/v2/sports/australian-football/leagues/afl/events?limit=500)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `afl` (required; no default). `afl`, the only league https://sports.core.api.espn.com/v2/sports/australian-football/leagues lists. |
| `dates` | `dates` |  |  | `Y` | Date or date range filter (YYYYMMDD or YYYYMMDD-YYYYMMDD). |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_australian_football_games-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API event resource the row links to, e.g. "http://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/events/{event_id}". |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_australian_football_games-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_australian_football_games-example}

```python
espn_australian_football_games(league='afl')
```

## espn_australian_football_game

Event.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/australian-football/leagues/afl/events/{event_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/australian-football/leagues/afl/events/1133711](https://sports.core.api.espn.com/v2/sports/australian-football/leagues/afl/events/1133711)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `afl` (required; no default). `afl`, the only league https://sports.core.api.espn.com/v2/sports/australian-football/leagues lists. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |

### Returns {#espn_australian_football_game-returns}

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
| `links` | String | JSON-encoded list of web link objects for the event, each with a relation type and an href URL. |
| `venues` | String | JSON-encoded list of venue nodes where the event is played, with fields such as venue name, address and indoor flag. |
| `season_$ref` | String | URL of the ESPN Core API season resource that the event belongs to. |
| `season_type_$ref` | String | URL of the ESPN Core API season type resource (e.g., regular season or postseason) that the event belongs to. |
| `week_$ref` | String | URL of the ESPN Core API week the game belongs to. |
| `league_$ref` | String | URL of the ESPN Core API league resource (e.g., the NBA) that the event belongs to. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_australian_football_game-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_australian_football_game-example}

```python
espn_australian_football_game(league='afl', event_id='1133711')
```

## espn_australian_football_teams_core

Teams core.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/australian-football/leagues/afl/teams`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/australian-football/leagues/afl/teams?limit=1000&page=1](https://sports.core.api.espn.com/v2/sports/australian-football/leagues/afl/teams?limit=1000&page=1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `afl` (required; no default). `afl`, the only league https://sports.core.api.espn.com/v2/sports/australian-football/leagues lists. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |
| `page` | `page` |  |  | `Y` | page query parameter. |

### Returns {#espn_australian_football_teams_core-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | Core v2 URL of one team in the league (.../teams/{team_id}); one row per team on the requested page. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_australian_football_teams_core-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_australian_football_teams_core-example}

```python
espn_australian_football_teams_core(league='afl')
```

### See Also {#espn_australian_football_teams_core-see-also}

- [`espn_australian_football_teams_site`](../site.md#espn_australian_football_teams_site) — the team list itself, with names and ids (Site v2).

## espn_australian_football_team_core

Team core.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/australian-football/leagues/afl/teams/{team_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/australian-football/leagues/afl/teams/1](https://sports.core.api.espn.com/v2/sports/australian-football/leagues/afl/teams/1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `afl` (required; no default). `afl`, the only league https://sports.core.api.espn.com/v2/sports/australian-football/leagues lists. |
| `team_id` | `team_id` |  | `Y` |  | team_id path parameter. |

### Returns {#espn_australian_football_team_core-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this team in the given season (the team record itself). |
| `id` | Int64 | ESPN numeric team identifier (e.g., 4). |
| `uid` | String | ESPN universal identifier string encoding sport, league and team (e.g., "s:40~l:46~t:4"). |
| `slug` | String | Lowercase hyphenated URL slug for the team (e.g., "chicago-bulls"). |
| `name` | String | Team nickname without the location (e.g., "Bulls"). |
| `nickname` | String | Nickname ESPN gives the team, often the same as its name. |
| `abbreviation` | String | Short uppercase team code used by ESPN (e.g., "CHI"). |
| `display_name` | String | Full team name combining location and nickname (e.g., "Chicago Bulls"). |
| `short_display_name` | String | Shortened display name of the team, typically the nickname (e.g., "Bulls"). |
| `color` | String | Primary team brand color as a hex RGB string without the leading hash (e.g., "ce1141"). |
| `alternate_color` | String | Secondary team brand color as a hex RGB string without the leading hash (e.g., "000000"). |
| `is_active` | Boolean | Whether the team is currently active in the league. |
| `is_all_star` | Boolean | Whether the team is an All-Star exhibition team rather than a regular franchise team. |
| `logos` | String | JSON-encoded list of team logo image nodes, each with href, width, height, rel and last-updated timestamp. |
| `links` | String | JSON-encoded list of ESPN web link nodes for the team (e.g., the clubhouse page), each with href, rel, text, language and premium/external flags. |
| `record_$ref` | String | URL of the ESPN Core API resource for the team's win-loss records for the season. |
| `athletes_$ref` | String | URL of the ESPN Core API resource listing the athletes on the team's roster for the season. |
| `groups_$ref` | String | URL of the ESPN Core API resource for the league groups (conference/division) the team belongs to in the season. |
| `ranks_$ref` | String | URL of the ESPN Core API resource listing the team's rankings for the season. |
| `injuries_$ref` | String | URL of the ESPN Core API resource listing the team's current injuries. |
| `notes_$ref` | String | URL of the ESPN Core API resource listing notes attached to the team. |
| `franchise_$ref` | String | URL of the ESPN Core API resource for the franchise the team belongs to. |
| `events_$ref` | String | URL of the ESPN Core API resource listing the team's events (games) for the season. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_australian_football_team_core-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_australian_football_team_core-example}

```python
espn_australian_football_team_core(league='afl', team_id='1')
```

### See Also {#espn_australian_football_team_core-see-also}

- [`espn_australian_football_team`](../site.md#espn_australian_football_team) — the same team from Site v2.

## espn_australian_football_venues

Venues.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/australian-football/leagues/afl/venues`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/australian-football/leagues/afl/venues?limit=1000](https://sports.core.api.espn.com/v2/sports/australian-football/leagues/afl/venues?limit=1000)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `afl` (required; no default). `afl`, the only league https://sports.core.api.espn.com/v2/sports/australian-football/leagues lists. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_australian_football_venues-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API venue resource this row links to (e.g., "http://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/venues/14"), which returns the venue's full details. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_australian_football_venues-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_australian_football_venues-example}

```python
espn_australian_football_venues(league='afl')
```

## espn_australian_football_venue

Venue.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/australian-football/leagues/afl/venues/{venue_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/australian-football/leagues/afl/venues/1](https://sports.core.api.espn.com/v2/sports/australian-football/leagues/afl/venues/1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `afl` (required; no default). `afl`, the only league https://sports.core.api.espn.com/v2/sports/australian-football/leagues lists. |
| `venue_id` | `venue_id` |  | `Y` |  | venue_id path parameter. |

### Returns {#espn_australian_football_venue-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API venue resource this row links to (e.g., "http://sports.core.api.espn.com/v2/sports/football/leagues/nfl/venues/3663"). |
| `id` | Int64 | Numeric identifier of the venue in the source's own id system. |
| `guid` | String | ESPN globally unique identifier (UUID string) for the venue. |
| `full_name` | String | Full official name of the venue (e.g., "Burke-Tarr Stadium"). |
| `short_name` | String | Venue name shortened for narrow tables. |
| `grass` | Boolean | Whether the venue's playing surface is natural grass (true) or artificial turf (false). |
| `indoor` | Boolean | Whether the venue is an indoor (enclosed or domed) stadium (true) or an outdoor one (false). |
| `images` | String | JSON-encoded list of venue images; often empty. |
| `address_zip_code` | String | Postal code of the venue's address. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_australian_football_venue-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_australian_football_venue-example}

```python
espn_australian_football_venue(league='afl', venue_id=1)
```

## espn_australian_football_positions

Positions.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/australian-football/leagues/afl/positions`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/australian-football/leagues/afl/positions?limit=200](https://sports.core.api.espn.com/v2/sports/australian-football/leagues/afl/positions?limit=200)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `afl` (required; no default). `afl`, the only league https://sports.core.api.espn.com/v2/sports/australian-football/leagues lists. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_australian_football_positions-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API position resource this row links to (e.g., http://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/positions/0), which holds the position's details. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_australian_football_positions-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_australian_football_positions-example}

```python
espn_australian_football_positions(league='afl')
```

## espn_australian_football_position

Position.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/australian-football/leagues/afl/positions/{position_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/australian-football/leagues/afl/positions/1](https://sports.core.api.espn.com/v2/sports/australian-football/leagues/afl/positions/1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `afl` (required; no default). `afl`, the only league https://sports.core.api.espn.com/v2/sports/australian-football/leagues lists. |
| `position_id` | `position_id` |  | `Y` |  | position_id path parameter. |

### Returns {#espn_australian_football_position-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API position resource for this position (e.g., Point Guard). |
| `id` | Int64 | ESPN numeric identifier for the position within the positions resource (e.g., 1). |
| `name` | String | Name of the position as ESPN labels it (e.g., "Point Guard"). |
| `display_name` | String | Full human-readable label for the position (e.g., "Point Guard"). |
| `leaf` | Boolean | Whether the position is a leaf in the position hierarchy, meaning it has no more specific child positions; TRUE for specific positions like Point Guard. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_australian_football_position-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_australian_football_position-example}

```python
espn_australian_football_position(league='afl', position_id='1')
```
