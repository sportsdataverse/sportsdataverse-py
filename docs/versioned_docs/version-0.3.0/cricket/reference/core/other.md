---
title: "Cricket — ESPN core API (v2) — Other"
sidebar_label: "Other"
sidebar_position: 7
description: "Cricket — ESPN core API (v2) — Other — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Cricket — ESPN core API (v2) — Other

## espn_cricket_seasons

Deprecated, removed in 0.4.0. Seasons.

:::warning[Deprecated]

`espn_cricket_seasons` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/seasons`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/seasons?limit=200](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/seasons?limit=200)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_cricket_seasons-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API season resource that this row links to (e.g., ".../leagues/nba/seasons/2027"). |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_seasons-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_seasons-example}

```python
espn_cricket_seasons(league='8048')
```

## espn_cricket_games

Deprecated, removed in 0.4.0. Events.

:::warning[Deprecated]

`espn_cricket_games` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/events`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/events?limit=500](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/events?limit=500)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `dates` | `dates` |  |  | `Y` | Date or date range filter (YYYYMMDD or YYYYMMDD-YYYYMMDD). |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_cricket_games-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API event resource the row links to, e.g. "http://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/events/{event_id}". |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_games-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_games-example}

```python
espn_cricket_games(league='8048')
```

## espn_cricket_game

Deprecated, removed in 0.4.0. Event.

:::warning[Deprecated]

`espn_cricket_game` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/events/{event_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/events/401584793](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/events/401584793)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |

### Returns {#espn_cricket_game-returns}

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

### Raises {#espn_cricket_game-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_game-example}

```python
espn_cricket_game(league='8048', event_id='401584793')
```

## espn_cricket_teams_core

Deprecated, removed in 0.4.0. Teams core.

:::warning[Deprecated]

`espn_cricket_teams_core` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/teams`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/teams?limit=1000&page=1](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/teams?limit=1000&page=1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |
| `page` | `page` |  |  | `Y` | page query parameter. |

### Returns {#espn_cricket_teams_core-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | Core v2 URL of one team in the league (.../teams/{team_id}); one row per team on the requested page. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_teams_core-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_teams_core-example}

```python
espn_cricket_teams_core(league='8048')
```

## espn_cricket_team_core

Deprecated, removed in 0.4.0. Team core.

:::warning[Deprecated]

`espn_cricket_team_core` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/teams/{team_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/teams/4](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/teams/4)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `team_id` | `team_id` |  | `Y` |  | team_id path parameter. |

### Returns {#espn_cricket_team_core-returns}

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

### Raises {#espn_cricket_team_core-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_team_core-example}

```python
espn_cricket_team_core(league='8048', team_id='4')
```

## espn_cricket_venues

Deprecated, removed in 0.4.0. Venues.

:::warning[Deprecated]

`espn_cricket_venues` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/venues`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/venues?limit=1000](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/venues?limit=1000)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_cricket_venues-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API venue resource this row links to (e.g., "http://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/venues/14"), which returns the venue's full details. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_venues-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_venues-example}

```python
espn_cricket_venues(league='8048')
```

## espn_cricket_venue

Deprecated, removed in 0.4.0. Venue.

:::warning[Deprecated]

`espn_cricket_venue` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/venues/{venue_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/venues/3663](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/venues/3663)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `venue_id` | `venue_id` |  | `Y` |  | venue_id path parameter. |

### Returns {#espn_cricket_venue-returns}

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

### Raises {#espn_cricket_venue-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_venue-example}

```python
espn_cricket_venue(league='8048', venue_id='3663')
```

## espn_cricket_franchises

Deprecated, removed in 0.4.0. Franchises.

:::warning[Deprecated]

`espn_cricket_franchises` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/franchises`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/franchises?limit=200](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/franchises?limit=200)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_cricket_franchises-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API franchise resource this row links to (e.g., "http://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/franchises/1"), which returns that franchise's full record. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_franchises-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_franchises-example}

```python
espn_cricket_franchises(league='8048')
```

## espn_cricket_franchise

Deprecated, removed in 0.4.0. Franchise.

:::warning[Deprecated]

`espn_cricket_franchise` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/franchises/{franchise_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/franchises/2](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/franchises/2)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `franchise_id` | `franchise_id` |  | `Y` |  | franchise_id path parameter. |

### Returns {#espn_cricket_franchise-returns}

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

### Raises {#espn_cricket_franchise-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_franchise-example}

```python
espn_cricket_franchise(league='8048', franchise_id='2')
```

## espn_cricket_coach

Deprecated, removed in 0.4.0. Coach.

:::warning[Deprecated]

`espn_cricket_coach` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/coaches/{coach_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/coaches/1](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/coaches/1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `coach_id` | `coach_id` |  | `Y` |  | coach_id path parameter. |

### Returns {#espn_cricket_coach-returns}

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

### Raises {#espn_cricket_coach-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_coach-example}

```python
espn_cricket_coach(league='8048', coach_id='1')
```

## espn_cricket_coach_record

Deprecated, removed in 0.4.0. Coach record.

:::warning[Deprecated]

`espn_cricket_coach_record` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/coaches/{coach_id}/record/{record_type}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/coaches/1/record/0](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/coaches/1/record/0)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `coach_id` | `coach_id` |  | `Y` |  | coach_id path parameter. |
| `record_type` | `record_type` |  |  | `Y` | record_type path parameter. |

### Returns {#espn_cricket_coach_record-returns}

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

### Raises {#espn_cricket_coach_record-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_coach_record-example}

```python
espn_cricket_coach_record(league='8048', coach_id='1')
```

## espn_cricket_coach_season

Deprecated, removed in 0.4.0. One coach's season with one team: team, experience and record links, one row.

:::warning[Deprecated]

`espn_cricket_coach_season` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/seasons/{season}/coaches/{coach_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/seasons/2027/coaches/52120](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/seasons/2027/coaches/52120)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `coach_id` | `coach_id` |  | `Y` |  | coach_id path parameter. |
| `season` | `season` |  | `Y` |  | season path parameter. |

### Returns {#espn_cricket_coach_season-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | Core v2 URL of the coach's season. |
| `experience` | Int64 | Years of head-coaching experience ESPN credits the coach with. |
| `first_name` | String | Coach's first name. |
| `id` | Int64 | ESPN id of the coach, the same id the coach's person document (person_$ref) and other seasons use. |
| `last_name` | String | Coach's last name. |
| `records` | String | JSON-encoded list of links to the coach's records for the season. |
| `uid` | String | ESPN universal id of the coach (sport, league and coach ids). |
| `college_$ref` | String | Core v2 URL of the coach's college. |
| `person_$ref` | String | Core v2 URL of the coach's career document. |
| `team_$ref` | String | Core v2 URL of the team the coach led that season. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_coach_season-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_coach_season-example}

```python
espn_cricket_coach_season(league='8048', coach_id='52120', season=2027)
```

## espn_cricket_positions

Deprecated, removed in 0.4.0. Positions.

:::warning[Deprecated]

`espn_cricket_positions` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/positions`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/positions?limit=200](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/positions?limit=200)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_cricket_positions-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API position resource this row links to (e.g., http://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/positions/0), which holds the position's details. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_positions-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_positions-example}

```python
espn_cricket_positions(league='8048')
```

## espn_cricket_position

Deprecated, removed in 0.4.0. Position.

:::warning[Deprecated]

`espn_cricket_position` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/positions/{position_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/positions/1](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/positions/1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `position_id` | `position_id` |  | `Y` |  | position_id path parameter. |

### Returns {#espn_cricket_position-returns}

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

### Raises {#espn_cricket_position-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_position-example}

```python
espn_cricket_position(league='8048', position_id='1')
```

## espn_cricket_tournaments

Deprecated, removed in 0.4.0. Tournaments.

:::warning[Deprecated]

`espn_cricket_tournaments` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/tournaments`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/tournaments?limit=200](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/tournaments?limit=200)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_cricket_tournaments-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API tournament resource this row links to (e.g., "http://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/tournaments/1"). |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_tournaments-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_tournaments-example}

```python
espn_cricket_tournaments(league='8048')
```

## espn_cricket_awards

Deprecated, removed in 0.4.0. Awards.

:::warning[Deprecated]

`espn_cricket_awards` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/awards`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/awards?limit=200](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/awards?limit=200)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_cricket_awards-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for an individual award (e.g., an award entry under the league's awards collection), which can be fetched for the award's details. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_awards-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_awards-example}

```python
espn_cricket_awards(league='8048')
```

## espn_cricket_award

Deprecated, removed in 0.4.0. Award.

:::warning[Deprecated]

`espn_cricket_award` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/awards/{award_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/awards/1](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/awards/1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `award_id` | `award_id` |  | `Y` |  | award_id path parameter. |

### Returns {#espn_cricket_award-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `count` | Int64 | Total number of award records matching the request across all pages; 0 when the response contains no awards. |
| `items` | String | JSON-encoded list of award entries returned for the request, typically ESPN Core API reference links to individual award resources. |
| `page_count` | Int64 | Total number of pages available for the award listing at the current page size. |
| `page_index` | Int64 | Page number of this response within the paginated award listing, starting at 0 in this payload. |
| `page_size` | Int64 | Maximum number of award items returned per page (e.g., 25). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_award-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_award-example}

```python
espn_cricket_award(league='8048', award_id='1')
```

## espn_cricket_standings_core

Deprecated, removed in 0.4.0. Standings core.

:::warning[Deprecated]

`espn_cricket_standings_core` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/standings`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/standings](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/standings)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |

### Returns {#espn_cricket_standings_core-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | Core v2 URL of the league's current standings (.../seasons/{year}/types/{type}/groups/{group}/standings); fetch it for the standings themselves. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_standings_core-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_standings_core-example}

```python
espn_cricket_standings_core(league='8048')
```

## espn_cricket_leaders_core

Deprecated, removed in 0.4.0. All-time league leaders. ESPN ignores `season` here (nba with and without `season=2015` returned the same career totals, 2026-11-17).

:::warning[Deprecated]

`espn_cricket_leaders_core` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/leaders`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/leaders](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/leaders)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |

### Returns {#espn_cricket_leaders_core-returns}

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

### Raises {#espn_cricket_leaders_core-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_leaders_core-example}

```python
espn_cricket_leaders_core(league='8048')
```

## espn_cricket_talentpicks

Deprecated, removed in 0.4.0. Talentpicks.

:::warning[Deprecated]

`espn_cricket_talentpicks` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/talentpicks`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/talentpicks](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/talentpicks)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |

### Returns {#espn_cricket_talentpicks-returns}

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

### Raises {#espn_cricket_talentpicks-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_talentpicks-example}

```python
espn_cricket_talentpicks(league='8048')
```
