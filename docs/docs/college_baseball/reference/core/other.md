---
title: "College baseball — ESPN core API (v2) — Other"
sidebar_label: "Other"
sidebar_position: 6
description: "College baseball — ESPN core API (v2) — Other — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# College baseball — ESPN core API (v2) — Other

## espn_college_baseball_league_root

League root.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball](https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#espn_college_baseball_league_root-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this league record (e.g., the NBA league root). |
| `abbreviation` | String | Short abbreviation of the league (e.g., "NBA"). |
| `color` | String | Primary brand color of the league, as a hex RGB string without the leading hash (e.g., "253b73"). |
| `display_name` | String | Display name of the league (e.g., "NBA"). |
| `gender` | String | Gender of the league's competitors, as an uppercase string (e.g., "MALE"). |
| `guid` | String | ESPN globally unique identifier (UUID) for the league. |
| `id` | Int64 | ESPN numeric identifier for the league (e.g., 46 for the NBA). |
| `is_tournament` | Boolean | Whether the league is a tournament-style competition rather than a standing league. |
| `links` | String | JSON-encoded list of link nodes for the league's ESPN web pages, each with href, text, rel, language and access flags. |
| `logos` | String | JSON-encoded list of league logo image nodes, each with href, width, height, rel and last-updated timestamp. |
| `name` | String | Full official name of the league (e.g., "National Basketball Association"). |
| `short_name` | String | Short name of the league (e.g., "NBA"). |
| `slug` | String | URL-friendly lowercase identifier for the league (e.g., "nba"). |
| `uid` | String | ESPN universal identifier for the league, combining sport and league ids (e.g., "s:40~l:46"). |
| `athletes_$ref` | String | URL of the ESPN Core API athletes resource for the league. |
| `awards_$ref` | String | URL of the ESPN Core API awards resource for the league. |
| `calendar_$ref` | String | URL of the ESPN Core API calendar resource for the league. |
| `draft_$ref` | String | URL of the ESPN Core API draft resource for the league's current season. |
| `events_$ref` | String | URL of the ESPN Core API events resource listing the league's games. |
| `franchises_$ref` | String | URL of the ESPN Core API franchises resource for the league. |
| `group_$ref` | String | URL of the ESPN Core API group resource (league-level group within the current season type). |
| `groups_$ref` | String | URL of the ESPN Core API groups resource (conferences/divisions) for the current season type. |
| `leaders_$ref` | String | URL of the ESPN Core API statistical leaders resource for the league. |
| `notes_$ref` | String | URL of the ESPN Core API notes resource for the league. |
| `rankings_$ref` | String | URL of the ESPN Core API rankings resource for the league. |
| `season_$ref` | String | URL of the ESPN Core API resource for the league's current season. |
| `season_athletes_$ref` | String | URL of the ESPN Core API athletes resource for the current season. |
| `season_coaches_$ref` | String | URL of the ESPN Core API coaches resource for the current season. |
| `season_display_name` | String | Display label of the current season (e.g., "2026-27"). |
| `season_end_date` | String | End date and time of the current season as an ISO 8601 UTC timestamp (e.g., "2027-06-26T06:59Z"). |
| `season_futures_$ref` | String | URL of the ESPN Core API futures (betting odds) resource for the current season. |
| `season_power_index_leaders_$ref` | String | URL of the ESPN Core API power index leaders resource for the current season. |
| `season_power_indexes_$ref` | String | URL of the ESPN Core API power indexes resource for the current season. |
| `season_rankings_$ref` | String | URL of the ESPN Core API rankings resource for the current season. |
| `season_start_date` | String | Start date and time of the current season as an ISO 8601 UTC timestamp (e.g., "2026-09-30T07:00Z"). |
| `season_type_$ref` | String | URL of the ESPN Core API resource for the current season type (e.g., preseason, regular season). |
| `season_type_abbreviation` | String | Short abbreviation of the current season type (e.g., "pre"). |
| `season_type_corrections_$ref` | String | URL of the ESPN Core API corrections resource for the current season type. |
| `season_type_end_date` | String | End date and time of the current season type as an ISO 8601 UTC timestamp (e.g., "2026-10-20T06:59Z"). |
| `season_type_groups_$ref` | String | URL of the ESPN Core API groups resource for the current season type. |
| `season_type_has_groups` | Boolean | Whether the current season type has groups (conferences/divisions). |
| `season_type_has_legs` | Boolean | Whether the current season type is split into legs. |
| `season_type_has_standings` | Boolean | Whether standings are published for the current season type. |
| `season_type_id` | Int64 | ESPN identifier of the current season type (e.g., 1 for preseason). |
| `season_type_name` | String | Name of the current season type (e.g., "Preseason"). |
| `season_type_slug` | String | URL-friendly identifier of the current season type (e.g., "preseason"). |
| `season_type_start_date` | String | Start date and time of the current season type as an ISO 8601 UTC timestamp (e.g., "2026-09-30T07:00Z"). |
| `season_type_type` | Int64 | Numeric code of the current season type (e.g., 1 for preseason). |
| `season_type_weeks_$ref` | String | URL of the ESPN Core API weeks resource for the current season type. |
| `season_type_year` | Int64 | Season year the current season type belongs to (e.g., 2027). |
| `season_types_$ref` | String | URL of the ESPN Core API resource listing all season types for the current season. |
| `season_types_count` | Int64 | Total number of season types in the current season (e.g., 5). |
| `season_types_items` | String | JSON-encoded list of season type nodes for the current season, each with id, name, abbreviation, dates, and links to groups, weeks and corrections. |
| `season_types_page_count` | Int64 | Total number of pages in the season types listing. |
| `season_types_page_index` | Int64 | Index of the current page of the season types listing (1-based). |
| `season_types_page_size` | Int64 | Number of season types returned per page in the listing. |
| `season_year` | Int64 | Year ESPN uses to label the current season. For a season that crosses calendar years, basketball and hockey leagues use the year it ends (2027 for 2026-27); American football and soccer use the year it starts. |
| `seasons_$ref` | String | URL of the ESPN Core API resource listing all seasons for the league. |
| `teams_$ref` | String | URL of the ESPN Core API teams resource for the league's current season. |
| `transactions_$ref` | String | URL of the ESPN Core API transactions resource for the league. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_college_baseball_league_root-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_college_baseball_league_root-example}

```python
espn_college_baseball_league_root()
```

## espn_college_baseball_seasons

Seasons.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/seasons`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/seasons?limit=200](https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/seasons?limit=200)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_college_baseball_seasons-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API season resource that this row links to (e.g., ".../leagues/nba/seasons/2027"). |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_college_baseball_seasons-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_college_baseball_seasons-example}

```python
espn_college_baseball_seasons()
```

## espn_college_baseball_games

Events.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/events`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/events?limit=500](https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/events?limit=500)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `dates` | `dates` |  |  | `Y` | Date or date range filter (YYYYMMDD or YYYYMMDD-YYYYMMDD). |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_college_baseball_games-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API event resource the row links to, e.g. "http://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/events/{event_id}". |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_college_baseball_games-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_college_baseball_games-example}

```python
espn_college_baseball_games()
```

## espn_college_baseball_game

Event.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/events/{event_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/events/401584793](https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/events/401584793)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |

### Returns {#espn_college_baseball_game-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this event (game), the canonical link to the event record. |
| `competitions` | String | JSON-encoded list of the event's competition nodes, each holding the matchup details (teams, status, and similar) for the game. |
| `date` | String | Scheduled start date and time of the event in ISO 8601 UTC form (e.g., "2025-10-22T00:00Z"). |
| `id` | Int64 | ESPN numeric identifier for the event (game). |
| `links` | String | JSON-encoded list of web link objects for the event, each with a relation type and an href URL. |
| `name` | String | Full event name, normally the matchup written as away team at home team. |
| `short_name` | String | Abbreviated event name using team abbreviations, normally away at home. |
| `time_valid` | Boolean | Whether the event's scheduled start time is confirmed. True means the listed time is valid, and false means it is a placeholder. |
| `uid` | String | ESPN universal identifier string for the event, which combines the sport, league and event id. |
| `venues` | String | JSON-encoded list of venue nodes where the event is played, with fields such as venue name, address and indoor flag. |
| `league_$ref` | String | URL of the ESPN Core API league resource (e.g., the NBA) that the event belongs to. |
| `season_$ref` | String | URL of the ESPN Core API season resource that the event belongs to. |
| `season_type_$ref` | String | URL of the ESPN Core API season type resource (e.g., regular season or postseason) that the event belongs to. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_college_baseball_game-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_college_baseball_game-example}

```python
espn_college_baseball_game(event_id='401584793')
```

## espn_college_baseball_teams_core

Teams core.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/teams`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/teams?limit=1000&page=1](https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/teams?limit=1000&page=1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |
| `page` | `page` |  |  | `Y` | page query parameter. |

### Returns {#espn_college_baseball_teams_core-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | Core v2 URL of one team in the league (.../teams/{team_id}); one row per team on the requested page. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_college_baseball_teams_core-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_college_baseball_teams_core-example}

```python
espn_college_baseball_teams_core()
```

### See Also {#espn_college_baseball_teams_core-see-also}

- [`espn_college_baseball_teams_site`](../site/team.md#espn_college_baseball_teams_site) — the team list itself, with names and ids (Site v2).

## espn_college_baseball_team_core

Team core.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/teams/{team_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/teams/4](https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/teams/4)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `team_id` | `team_id` |  | `Y` |  | team_id path parameter. |

### Returns {#espn_college_baseball_team_core-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this team in the given season (the team record itself). |
| `abbreviation` | String | Short uppercase team code used by ESPN (e.g., "CHI"). |
| `alternate_color` | String | Secondary team brand color as a hex RGB string without the leading hash (e.g., "000000"). |
| `color` | String | Primary team brand color as a hex RGB string without the leading hash (e.g., "ce1141"). |
| `display_name` | String | Full team name combining location and nickname (e.g., "Chicago Bulls"). |
| `guid` | String | ESPN globally unique identifier (UUID) for the team. |
| `id` | Int64 | ESPN numeric team identifier (e.g., 4). |
| `is_active` | Boolean | Whether the team is currently active in the league. |
| `is_all_star` | Boolean | Whether the team is an All-Star exhibition team rather than a regular franchise team. |
| `links` | String | JSON-encoded list of ESPN web link nodes for the team (e.g., the clubhouse page), each with href, rel, text, language and premium/external flags. |
| `location` | String | Geographic location portion of the team name (e.g., "Chicago"). |
| `logos` | String | JSON-encoded list of team logo image nodes, each with href, width, height, rel and last-updated timestamp. |
| `name` | String | Team nickname without the location (e.g., "Bulls"). |
| `short_display_name` | String | Shortened display name of the team, typically the nickname (e.g., "Bulls"). |
| `slug` | String | Lowercase hyphenated URL slug for the team (e.g., "chicago-bulls"). |
| `uid` | String | ESPN universal identifier string encoding sport, league and team (e.g., "s:40~l:46~t:4"). |
| `against_the_spread_records_$ref` | String | URL of the ESPN Core API resource listing the team's against-the-spread betting records for the season. |
| `athletes_$ref` | String | URL of the ESPN Core API resource listing the athletes on the team's roster for the season. |
| `awards_$ref` | String | URL of the ESPN Core API resource listing awards associated with the team for the season. |
| `coaches_$ref` | String | URL of the ESPN Core API resource listing the team's coaches. |
| `depth_charts_$ref` | String | URL of the ESPN Core API resource for the team's depth charts for the season. |
| `events_$ref` | String | URL of the ESPN Core API resource listing the team's events (games) for the season. |
| `franchise_$ref` | String | URL of the ESPN Core API resource for the franchise the team belongs to. |
| `groups_$ref` | String | URL of the ESPN Core API resource for the league groups (conference/division) the team belongs to in the season. |
| `injuries_$ref` | String | URL of the ESPN Core API resource listing the team's current injuries. |
| `notes_$ref` | String | URL of the ESPN Core API resource listing notes attached to the team. |
| `odds_records_$ref` | String | URL of the ESPN Core API resource listing the team's betting odds records for the season. |
| `ranks_$ref` | String | URL of the ESPN Core API resource listing the team's rankings for the season. |
| `record_$ref` | String | URL of the ESPN Core API resource for the team's win-loss records for the season. |
| `transactions_$ref` | String | URL of the ESPN Core API resource listing the team's transactions for the season. |
| `venue_$ref` | String | URL of the ESPN Core API resource for the team's home venue. |
| `venue_address_city` | String | City where the team's home venue is located (e.g., "Chicago"). |
| `venue_address_state` | String | Two-letter state abbreviation where the home venue is located (e.g., "IL"). |
| `venue_full_name` | String | Full name of the team's home venue (e.g., "United Center"). |
| `venue_grass` | Boolean | Whether the home venue has a natural grass playing surface. |
| `venue_guid` | String | ESPN globally unique identifier (UUID) for the home venue. |
| `venue_id` | Int64 | ESPN numeric identifier for the home venue (e.g., 1847). |
| `venue_images` | String | JSON-encoded list of image nodes for the home venue, each with href, width, height and rel. |
| `venue_indoor` | Boolean | Whether the home venue is an indoor facility. |
| `venue_short_name` | String | Shortened name of the home venue (e.g., "United Center"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_college_baseball_team_core-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_college_baseball_team_core-example}

```python
espn_college_baseball_team_core(team_id='4')
```

### See Also {#espn_college_baseball_team_core-see-also}

- [`espn_college_baseball_team`](../site/team.md#espn_college_baseball_team) — the same team from Site v2.

## espn_college_baseball_venues

Venues.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/venues`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/venues?limit=1000](https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/venues?limit=1000)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_college_baseball_venues-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API venue resource this row links to (e.g., "http://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/venues/14"), which returns the venue's full details. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_college_baseball_venues-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_college_baseball_venues-example}

```python
espn_college_baseball_venues()
```

## espn_college_baseball_venue

Venue.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/venues/{venue_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/venues/3663](https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/venues/3663)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `venue_id` | `venue_id` |  | `Y` |  | venue_id path parameter. |

### Returns {#espn_college_baseball_venue-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API venue resource this row links to (e.g., "http://sports.core.api.espn.com/v2/sports/football/leagues/nfl/venues/3663"). |
| `full_name` | String | Full official name of the venue (e.g., "Burke-Tarr Stadium"). |
| `grass` | Boolean | Whether the venue's playing surface is natural grass (true) or artificial turf (false). |
| `guid` | String | ESPN globally unique identifier (UUID string) for the venue. |
| `id` | Int64 | Numeric identifier of the venue in the source's own id system. |
| `images` | String |  |
| `indoor` | Boolean | Whether the venue is an indoor (enclosed or domed) stadium (true) or an outdoor one (false). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_college_baseball_venue-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_college_baseball_venue-example}

```python
espn_college_baseball_venue(venue_id='3663')
```

## espn_college_baseball_franchises

Franchises.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/franchises`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/franchises?limit=200](https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/franchises?limit=200)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_college_baseball_franchises-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API franchise resource this row links to (e.g., "http://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/franchises/1"), which returns that franchise's full record. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_college_baseball_franchises-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_college_baseball_franchises-example}

```python
espn_college_baseball_franchises()
```

## espn_college_baseball_franchise

Franchise.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/franchises/{franchise_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/franchises/2](https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/franchises/2)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `franchise_id` | `franchise_id` |  | `Y` |  | franchise_id path parameter. |

### Returns {#espn_college_baseball_franchise-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API franchise resource for this franchise. |
| `abbreviation` | String | Short alphabetic code for the franchise (e.g., "BOS"). |
| `color` | String | Primary brand color of the franchise as a hex RGB string without the leading hash (e.g., "008348"). |
| `display_name` | String | Full franchise name combining location and nickname (e.g., "Boston Celtics"). |
| `id` | Int64 | Numeric identifier of the franchise in the source's own id system. |
| `is_active` | Boolean | Whether the franchise is currently active in the league. |
| `location` | String | City or region the franchise represents (e.g., "Boston"). |
| `name` | String | Franchise nickname without the location (e.g., "Celtics"). |
| `short_display_name` | String | Shortened display name for the franchise, usually the nickname (e.g., "Celtics"). |
| `slug` | String | Lowercase hyphenated URL-friendly identifier for the franchise (e.g., "boston-celtics"). |
| `uid` | String | ESPN universal identifier for the franchise, composed of sport, league and franchise ids (e.g., "s:40~l:46~f:2"). |
| `team_$ref` | String | URL of the ESPN Core API season-specific team resource linked to this franchise. |
| `venue_$ref` | String | URL of the ESPN Core API venue resource for the franchise's home arena. |
| `venue_address_city` | String | City where the franchise's home venue is located (e.g., "Boston"). |
| `venue_address_state` | String | Two-letter state abbreviation where the home venue is located (e.g., "MA"). |
| `venue_full_name` | String | Full official name of the franchise's home venue (e.g., "TD Garden"). |
| `venue_grass` | Boolean | Whether the home venue has a natural grass playing surface; false for indoor venues such as basketball arenas. |
| `venue_guid` | String | Globally unique identifier (GUID) of the home venue. |
| `venue_id` | Int64 | ESPN numeric identifier of the home venue. |
| `venue_images` | String | JSON-encoded list of image nodes for the home venue, each with alt text, height, width, href URL and rel tags. |
| `venue_indoor` | Boolean | Whether the home venue is an indoor facility. |
| `venue_short_name` | String | Abbreviated or alternate name of the home venue (e.g., "TD Banknorth Garden"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_college_baseball_franchise-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_college_baseball_franchise-example}

```python
espn_college_baseball_franchise(franchise_id='2')
```

## espn_college_baseball_coach

Coach.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/coaches/{coach_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/coaches/1](https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/coaches/1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `coach_id` | `coach_id` |  | `Y` |  | coach_id path parameter. |

### Returns {#espn_college_baseball_coach-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API coach resource for this coach or manager, including the coach id and a language query parameter. |
| `career_records` | String | JSON-encoded list of '$ref' links to the ESPN Core API career record resources for this coach. |
| `coach_seasons` | String | JSON-encoded list of '$ref' links to the ESPN Core API coach-season resources, one per season in which the coach managed. |
| `experience` | Int64 | Number of years of experience the coach has, as an integer (e.g., 2). |
| `first_name` | String | Coach's given name. |
| `id` | Int64 | Numeric identifier of the coach in the source's own id system. |
| `last_name` | String | Coach's family name. |
| `uid` | String | ESPN universal identifier for the coach, combining sport, league and coach ids (e.g., "s:1~l:10~co:1"). |
| `birth_place_city` | String | City where the coach was born (e.g., "Brooklyn"). |
| `birth_place_state` | String | Two-letter state abbreviation of the coach's birthplace (e.g., "NY"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_college_baseball_coach-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_college_baseball_coach-example}

```python
espn_college_baseball_coach(coach_id='1')
```

## espn_college_baseball_coach_record

Coach record.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/coaches/{coach_id}/record/{record_type}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/coaches/1/record/0](https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/coaches/1/record/0)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `coach_id` | `coach_id` |  | `Y` |  | coach_id path parameter. |
| `record_type` | `record_type` |  |  | `Y` | record_type path parameter. |

### Returns {#espn_college_baseball_coach_record-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this coach's record (e.g., the MLB coach record endpoint for a given coach id). |
| `display_value` | String | Win-loss record as a display string for this record split (e.g., "129-140"). |
| `id` | Int64 | Identifier of the record split within the coach's records (e.g., 0 for the overall total). |
| `name` | String | Name of the record split (e.g., "Total"). |
| `stats` | String | JSON-encoded list of stat objects for this record split, each with name, displayName, abbreviation, description, type and numeric value (e.g., wins and losses). |
| `summary` | String | Short text summary of the coach's record for this split, as wins-losses (e.g., "129-140"). |
| `type` | String | Type label of the record split (e.g., "Total"). |
| `value` | Float64 | Winning percentage for this record split as a decimal fraction between 0 and 1 (e.g., 0.4796). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_college_baseball_coach_record-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_college_baseball_coach_record-example}

```python
espn_college_baseball_coach_record(coach_id='1')
```

## espn_college_baseball_coach_season

Coach season.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/coaches/{coach_id}/seasons/{season}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/coaches/1/seasons/2024](https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/coaches/1/seasons/2024)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `coach_id` | `coach_id` |  | `Y` |  | coach_id path parameter. |
| `season` | `season` |  | `Y` |  | season path parameter. |

### Returns {#espn_college_baseball_coach_season-returns}

**`return_parsed=True`** (default) — the output of `parse_single_entity`; pass `return_as_pandas=True` for a `pandas.DataFrame`.

No returns table is published for this endpoint: no capture: 404 in nba, nfl, mlb, nhl, wnba, cfb, mbb, wbb with the documented example arguments (2026-10-07).

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_college_baseball_coach_season-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_college_baseball_coach_season-example}

```python
espn_college_baseball_coach_season(coach_id='1', season=2024)
```

## espn_college_baseball_positions

Positions.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/positions`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/positions?limit=200](https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/positions?limit=200)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_college_baseball_positions-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API position resource this row links to (e.g., http://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/positions/0), which holds the position's details. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_college_baseball_positions-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_college_baseball_positions-example}

```python
espn_college_baseball_positions()
```

## espn_college_baseball_position

Position.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/positions/{position_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/positions/1](https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/positions/1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `position_id` | `position_id` |  | `Y` |  | position_id path parameter. |

### Returns {#espn_college_baseball_position-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API position resource for this position (e.g., Point Guard). |
| `abbreviation` | String | Short code for the position (e.g., "PG"). |
| `display_name` | String | Full human-readable label for the position (e.g., "Point Guard"). |
| `id` | Int64 | ESPN numeric identifier for the position within the positions resource (e.g., 1). |
| `leaf` | Boolean | Whether the position is a leaf in the position hierarchy, meaning it has no more specific child positions; TRUE for specific positions like Point Guard. |
| `name` | String | Name of the position as ESPN labels it (e.g., "Point Guard"). |
| `parent_$ref` | String | URL of the ESPN Core API position resource for this position's parent in the hierarchy, such as a broader position group (e.g., Guard). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_college_baseball_position-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_college_baseball_position-example}

```python
espn_college_baseball_position(position_id='1')
```

## espn_college_baseball_tournaments

Tournaments.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/tournaments`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/tournaments?limit=200](https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/tournaments?limit=200)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_college_baseball_tournaments-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API tournament resource this row links to (e.g., "http://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/tournaments/1"). |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_college_baseball_tournaments-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_college_baseball_tournaments-example}

```python
espn_college_baseball_tournaments()
```

## espn_college_baseball_awards

Awards.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/awards`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/awards?limit=200](https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/awards?limit=200)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_college_baseball_awards-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for an individual award (e.g., an award entry under the league's awards collection), which can be fetched for the award's details. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_college_baseball_awards-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_college_baseball_awards-example}

```python
espn_college_baseball_awards()
```

## espn_college_baseball_award

Award.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/awards/{award_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/awards/1](https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/awards/1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `award_id` | `award_id` |  | `Y` |  | award_id path parameter. |

### Returns {#espn_college_baseball_award-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `count` | Int64 | Total number of award records matching the request across all pages; 0 when the response contains no awards. |
| `items` | String | JSON-encoded list of award entries returned for the request, typically ESPN Core API reference links to individual award resources. |
| `page_count` | Int64 | Total number of pages available for the award listing at the current page size. |
| `page_index` | Int64 | Page number of this response within the paginated award listing, starting at 0 in this payload. |
| `page_size` | Int64 | Maximum number of award items returned per page (e.g., 25). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_college_baseball_award-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_college_baseball_award-example}

```python
espn_college_baseball_award(award_id='1')
```

## espn_college_baseball_standings_core

Standings core.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/standings`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/standings](https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/standings)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#espn_college_baseball_standings_core-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | Core v2 URL of the league's current standings (.../seasons/{year}/types/{type}/groups/{group}/standings); fetch it for the standings themselves. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_college_baseball_standings_core-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_college_baseball_standings_core-example}

```python
espn_college_baseball_standings_core()
```

### See Also {#espn_college_baseball_standings_core-see-also}

- [`espn_college_baseball_standings`](../site/other.md#espn_college_baseball_standings) — the standings table itself (ESPN's `/apis/v2` Site host).

## espn_college_baseball_leaders_core

All-time league leaders. ESPN ignores `season` here (nba with and without `season=2015` returned the same career totals, 2026-11-17).

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/leaders`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/leaders](https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/leaders)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#espn_college_baseball_leaders_core-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Null on this all-time leaderboard (its $ref names no season). |
| `season_type` | Int64 | Null on this all-time leaderboard (its $ref names no season type). |
| `event_id` | Int64 | Null on this all-time leaderboard (only the per-game leaders' $ref names an event). |
| `category_name` | String | ESPN stat key of the leaderboard (e.g., "points", "passingYards"). |
| `category_display_name` | String | Full name of the leaderboard (e.g., "Points"). |
| `category_short_display_name` | String | Short name of the leaderboard (e.g., "PTS"). |
| `category_abbreviation` | String | Abbreviation of the leaderboard's stat (e.g., "PTS"). |
| `sort_order` | Int64 | Place of the leader in the category's list, from 1 (25 a category); a position, not a rank, so tied values still count up. |
| `athlete_id` | Int64 | ESPN athlete id, read from the leader's athlete link. |
| `team_id` | Int64 | ESPN team id, read from the leader's team link (the athlete's team in the season the link names); null in the NFL, MLB and NHL, whose all-time leaders carry no team link (only the NBA's do). |
| `value` | Float64 | The leader's career value of the category's stat. |
| `display_value` | String | The value as ESPN displays it (e.g., "38387"). |
| `short_display_value` | String | Short form of the value; soccer only, null in these leagues. |
| `active` | Boolean | Whether the leader is still an active player, as ESPN flags it on the all-time leaderboard. |
| `athlete_ref` | String | Core v2 URL of the athlete. |
| `team_ref` | String | Core v2 URL of the athlete's team for the season the link names. |
| `statistics_ref` | String | Core v2 URL of the athlete's career statistics. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_college_baseball_leaders_core-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_college_baseball_leaders_core-example}

```python
espn_college_baseball_leaders_core()
```

## espn_college_baseball_league_notes

League notes.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/notes`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/notes](https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/notes)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#espn_college_baseball_league_notes-returns}

**`return_parsed=True`** (default) — the output of `parse_items`; pass `return_as_pandas=True` for a `pandas.DataFrame`.

No returns table is published for this endpoint: no capture: the page holds zero items (count 0) in nba, nfl, mlb, nhl, wnba, cfb, mbb, wbb with the documented example arguments (2026-10-07).

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_college_baseball_league_notes-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_college_baseball_league_notes-example}

```python
espn_college_baseball_league_notes()
```

## espn_college_baseball_talentpicks

Talentpicks.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/talentpicks`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/talentpicks](https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/talentpicks)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#espn_college_baseball_talentpicks-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `pick_competition_$ref` | String | URL of the ESPN Core API event (competition) resource the expert's pick applies to. |
| `pick_competitor_$ref` | String | URL of the ESPN Core API competitor resource for the team the expert picked to win the game. |
| `pick_correct` | Boolean | Whether the expert's pick turned out correct (true) or incorrect (false) once the game was decided. |
| `pick_person_display_name` | String | Full display name of the expert (analyst or columnist) who made the pick (e.g., "Matt Bowen"). |
| `pick_person_first_name` | String | First name of the expert who made the pick (e.g., "Matt"). |
| `pick_person_headshot_alt` | String | Alt text for the expert's headshot image, typically the expert's full name. |
| `pick_person_headshot_href` | String | URL of the expert's headshot image on ESPN's CDN. |
| `pick_person_id` | Int64 | ESPN numeric identifier for the expert who made the pick (e.g., 2329). |
| `pick_person_last_name` | String | Last name of the expert who made the pick (e.g., "Bowen"). |
| `week_record_display_value` | String | Win-loss record shown on the expert's weekly entry, as display text (e.g., "38-25"); it does not equal that week's own wins and losses, so read it as a running record. |
| `week_record_season_$ref` | String | URL of the ESPN Core API season resource that the expert's weekly record belongs to. |
| `week_record_stats` | String | JSON-encoded list of the expert's weekly record stat entries (e.g., wins and losses), each with name, abbreviation, display value and numeric value. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_college_baseball_talentpicks-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_college_baseball_talentpicks-example}

```python
espn_college_baseball_talentpicks()
```

## espn_college_baseball_recruiting_years

Recruiting years.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/recruiting`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/recruiting](https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/recruiting)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#espn_college_baseball_recruiting_years-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API recruiting year resource for a recruiting class, one per row, e.g. http://sports.core.api.espn.com/v2/sports/football/leagues/college-football/recruiting/2024. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_college_baseball_recruiting_years-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_college_baseball_recruiting_years-example}

```python
espn_college_baseball_recruiting_years()
```

## espn_college_baseball_recruiting_players

Recruiting athletes.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/recruiting/{year}/athletes`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/recruiting/2026/athletes?limit=1000&page=1](https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/recruiting/2026/athletes?limit=1000&page=1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `year` | `year` |  | `Y` |  | year path parameter. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |
| `page` | `page` |  |  | `Y` | page query parameter. |

### Returns {#espn_college_baseball_recruiting_players-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this recruit's recruiting-class entry in the recruiting rankings. |
| `activity` | String | Activity indicator for the recruit as reported by ESPN (e.g., "1"); the digest does not define its scale. |
| `analysis` | String | JSON-encoded list of ESPN analysis entries for the recruit, each with an id and a type (e.g., "raw"). |
| `attributes` | String | JSON-encoded list of the recruit's ranking attributes, each with an abbreviation, display name, display value, name, type and numeric value (e.g., overall rank "RK"). |
| `grade` | Int64 | ESPN's numeric scouting grade for the recruit (e.g., 94). |
| `grade_display_value` | String | Scouting grade formatted as display text (e.g., "94"). |
| `recruiting_class` | Int64 | Year of the recruiting class the athlete belongs to, generally the year of high school graduation (e.g., 2026). |
| `schools` | String | JSON-encoded list of schools tied to the recruit, each with a recruiting status, a team $ref link to the ESPN Core API team resource, and a visit timestamp. |
| `athlete_alternate_id` | Int64 | Alternate numeric identifier for the recruit in ESPN's system (e.g., 5158949). |
| `athlete_display_name` | String | Recruit's full name as displayed (e.g., "Lamar Brown"). |
| `athlete_first_name` | String | Recruit's first name (e.g., "Lamar"). |
| `athlete_full_name` | String | Recruit's full name (e.g., "Lamar Brown"). |
| `athlete_height` | Float64 | Recruit's height in inches (e.g., 77.0). |
| `athlete_high_school_address_address1` | String | Street address of the recruit's high school (e.g., "46 Dalrymple Dr"). |
| `athlete_high_school_address_city` | String | City where the recruit's high school is located (e.g., "Baton Rouge"). |
| `athlete_high_school_address_state` | String | Full state name where the recruit's high school is located (e.g., "Louisiana"). |
| `athlete_high_school_address_state_abbreviation` | String | Two-letter state abbreviation for the recruit's high school location (e.g., "LA"). |
| `athlete_high_school_address_zip_code` | String | ZIP code of the recruit's high school (e.g., "70803"). |
| `athlete_high_school_id` | Int64 | ESPN identifier for the recruit's high school (e.g., 14166). |
| `athlete_high_school_name` | String | Name of the recruit's high school (e.g., "University Laboratory School"). |
| `athlete_high_school_proper_name` | String | Formal name of the recruit's high school (e.g., "University Laboratory School"). |
| `athlete_hometown_city` | String | City of the recruit's hometown (e.g., "Baton Rouge"). |
| `athlete_hometown_state` | String | Full state name of the recruit's hometown (e.g., "Louisiana"). |
| `athlete_hometown_state_abbreviation` | String | Two-letter state abbreviation of the recruit's hometown (e.g., "LA"). |
| `athlete_id` | Int64 | ESPN recruiting identifier for the athlete (e.g., 256474). |
| `athlete_last_name` | String | Recruit's last name (e.g., "Brown"). |
| `athlete_links` | String | JSON-encoded list of ESPN web links for the recruit, such as the player card, each with href, rel, text and language. |
| `athlete_position_abbreviation` | String | Abbreviation of the recruit's position (e.g., "DT"). |
| `athlete_position_id` | Int64 | ESPN identifier for the recruit's position (e.g., 7). |
| `athlete_short_name` | String | Recruit's abbreviated name, first initial and last name (e.g., "L. Brown"). |
| `athlete_weight` | Float64 | Recruit's weight in pounds (e.g., 285.0). |
| `status_description` | String | Text description of the recruit's current recruiting status (e.g., "Signed"). |
| `status_id` | Int64 | Numeric code for the recruit's current recruiting status (e.g., 3 for "Signed"). |
| `athlete_hometown_zip_code` | String |  |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_college_baseball_recruiting_players-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_college_baseball_recruiting_players-example}

```python
espn_college_baseball_recruiting_players(year=2026)
```

## espn_college_baseball_recruiting_rankings

Recruiting rankings.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/recruiting/{year}/rankings`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/recruiting/2026/rankings](https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/recruiting/2026/rankings)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `year` | `year` |  | `Y` |  | year path parameter. |

### Returns {#espn_college_baseball_recruiting_rankings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for a recruiting class ranking item, which the row links to. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_college_baseball_recruiting_rankings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_college_baseball_recruiting_rankings-example}

```python
espn_college_baseball_recruiting_rankings(year=2026)
```
