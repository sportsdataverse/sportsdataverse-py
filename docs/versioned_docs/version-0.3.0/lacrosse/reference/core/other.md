---
title: "Lacrosse — ESPN core API (v2) — Other"
sidebar_label: "Other"
sidebar_position: 3
description: "Lacrosse — ESPN core API (v2) — Other — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Lacrosse — ESPN core API (v2) — Other

## espn_lacrosse_league_root

League root.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/lacrosse/leagues/pll`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/lacrosse/leagues/pll](https://sports.core.api.espn.com/v2/sports/lacrosse/leagues/pll)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `pll` (required; no default). One of `pll`, `nll`, `mens-college-lacrosse` or `womens-college-lacrosse`: the four https://sports.core.api.espn.com/v2/sports/lacrosse/leagues lists. |

### Returns {#espn_lacrosse_league_root-returns}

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

### Raises {#espn_lacrosse_league_root-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_lacrosse_league_root-example}

```python
espn_lacrosse_league_root(league='pll')
```

## espn_lacrosse_seasons

Seasons.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/lacrosse/leagues/pll/seasons`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/lacrosse/leagues/pll/seasons?limit=200](https://sports.core.api.espn.com/v2/sports/lacrosse/leagues/pll/seasons?limit=200)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `pll` (required; no default). One of `pll`, `nll`, `mens-college-lacrosse` or `womens-college-lacrosse`: the four https://sports.core.api.espn.com/v2/sports/lacrosse/leagues lists. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_lacrosse_seasons-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API season resource that this row links to (e.g., ".../leagues/nba/seasons/2027"). |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_lacrosse_seasons-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_lacrosse_seasons-example}

```python
espn_lacrosse_seasons(league='pll')
```

## espn_lacrosse_games

Events.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/lacrosse/leagues/pll/events`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/lacrosse/leagues/pll/events?limit=500](https://sports.core.api.espn.com/v2/sports/lacrosse/leagues/pll/events?limit=500)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `pll` (required; no default). One of `pll`, `nll`, `mens-college-lacrosse` or `womens-college-lacrosse`: the four https://sports.core.api.espn.com/v2/sports/lacrosse/leagues lists. |
| `dates` | `dates` |  |  | `Y` | Date or date range filter (YYYYMMDD or YYYYMMDD-YYYYMMDD). |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_lacrosse_games-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API event resource the row links to, e.g. "http://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/events/{event_id}". |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_lacrosse_games-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_lacrosse_games-example}

```python
espn_lacrosse_games(league='pll')
```

## espn_lacrosse_game

Event.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/lacrosse/leagues/pll/events/{event_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/lacrosse/leagues/pll/events/401867221](https://sports.core.api.espn.com/v2/sports/lacrosse/leagues/pll/events/401867221)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `pll` (required; no default). One of `pll`, `nll`, `mens-college-lacrosse` or `womens-college-lacrosse`: the four https://sports.core.api.espn.com/v2/sports/lacrosse/leagues lists. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |

### Returns {#espn_lacrosse_game-returns}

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

### Raises {#espn_lacrosse_game-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_lacrosse_game-example}

```python
espn_lacrosse_game(league='pll', event_id='401867221')
```

## espn_lacrosse_teams_core

Teams core.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/lacrosse/leagues/pll/teams`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/lacrosse/leagues/pll/teams?limit=1000&page=1](https://sports.core.api.espn.com/v2/sports/lacrosse/leagues/pll/teams?limit=1000&page=1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `pll` (required; no default). One of `pll`, `nll`, `mens-college-lacrosse` or `womens-college-lacrosse`: the four https://sports.core.api.espn.com/v2/sports/lacrosse/leagues lists. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |
| `page` | `page` |  |  | `Y` | page query parameter. |

### Returns {#espn_lacrosse_teams_core-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | Core v2 URL of one team in the league (.../teams/{team_id}); one row per team on the requested page. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_lacrosse_teams_core-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_lacrosse_teams_core-example}

```python
espn_lacrosse_teams_core(league='pll')
```

### See Also {#espn_lacrosse_teams_core-see-also}

- [`espn_lacrosse_teams_site`](../site.md#espn_lacrosse_teams_site) — the team list itself, with names and ids (Site v2).

## espn_lacrosse_team_core

Team core.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/lacrosse/leagues/pll/teams/{team_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/lacrosse/leagues/pll/teams/122896](https://sports.core.api.espn.com/v2/sports/lacrosse/leagues/pll/teams/122896)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `pll` (required; no default). One of `pll`, `nll`, `mens-college-lacrosse` or `womens-college-lacrosse`: the four https://sports.core.api.espn.com/v2/sports/lacrosse/leagues lists. |
| `team_id` | `team_id` |  | `Y` |  | team_id path parameter. |

### Returns {#espn_lacrosse_team_core-returns}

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

### Raises {#espn_lacrosse_team_core-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_lacrosse_team_core-example}

```python
espn_lacrosse_team_core(league='pll', team_id='122896')
```

### See Also {#espn_lacrosse_team_core-see-also}

- [`espn_lacrosse_team`](../site.md#espn_lacrosse_team) — the same team from Site v2.

## espn_lacrosse_franchises

Franchises.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/lacrosse/leagues/pll/franchises`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/lacrosse/leagues/pll/franchises?limit=200](https://sports.core.api.espn.com/v2/sports/lacrosse/leagues/pll/franchises?limit=200)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `pll` (required; no default). One of `pll`, `nll`, `mens-college-lacrosse` or `womens-college-lacrosse`: the four https://sports.core.api.espn.com/v2/sports/lacrosse/leagues lists. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_lacrosse_franchises-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API franchise resource this row links to (e.g., "http://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/franchises/1"), which returns that franchise's full record. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_lacrosse_franchises-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_lacrosse_franchises-example}

```python
espn_lacrosse_franchises(league='pll')
```

## espn_lacrosse_franchise

Franchise.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/lacrosse/leagues/pll/franchises/{franchise_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/lacrosse/leagues/pll/franchises/122896](https://sports.core.api.espn.com/v2/sports/lacrosse/leagues/pll/franchises/122896)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `pll` (required; no default). One of `pll`, `nll`, `mens-college-lacrosse` or `womens-college-lacrosse`: the four https://sports.core.api.espn.com/v2/sports/lacrosse/leagues lists. |
| `franchise_id` | `franchise_id` |  | `Y` |  | franchise_id path parameter. |

### Returns {#espn_lacrosse_franchise-returns}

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

### Raises {#espn_lacrosse_franchise-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_lacrosse_franchise-example}

```python
espn_lacrosse_franchise(league='pll', franchise_id='122896')
```
