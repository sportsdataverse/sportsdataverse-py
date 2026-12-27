---
title: "Racing (F1, IndyCar, NASCAR) — ESPN core API (v2) — Other"
sidebar_label: "Other"
sidebar_position: 3
description: "Racing (F1, IndyCar, NASCAR) — ESPN core API (v2) — Other — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Racing (F1, IndyCar, NASCAR) — ESPN core API (v2) — Other

## espn_racing_league_root

League root.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/racing/leagues/f1`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/racing/leagues/f1](https://sports.core.api.espn.com/v2/sports/racing/leagues/f1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `f1` (required; no default). `f1` (Formula 1), `irl` (IndyCar), `nascar-premier` (Cup Series), `nascar-secondary` (O'Reilly Series, formerly Xfinity) or `nascar-truck` (Truck Series). |

### Returns {#espn_racing_league_root-returns}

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
| `color` | String | Primary brand color of the league, as a hex RGB string without the leading hash (e.g., "253b73"). |
| `slug` | String | URL-friendly lowercase identifier for the league (e.g., "nba"). |
| `links` | String | JSON-encoded list of link nodes for the league's ESPN web pages, each with href, text, rel, language and access flags. |
| `logos` | String | JSON-encoded list of league logo image nodes, each with href, width, height, rel and last-updated timestamp. |
| `series_id` | Int64 | ESPN id of the racing series. |
| `season_$ref` | String | URL of the ESPN Core API resource for the league's current season. |
| `season_year` | Int64 | Year ESPN uses to label the current season. For a season that crosses calendar years, basketball and hockey leagues use the year it ends (2027 for 2026-27); American football and soccer use the year it starts. |
| `season_start_date` | String | Start date and time of the current season as an ISO 8601 UTC timestamp (e.g., "2026-09-30T07:00Z"). |
| `season_end_date` | String | End date and time of the current season as an ISO 8601 UTC timestamp (e.g., "2027-06-26T06:59Z"). |
| `season_display_name` | String | Display label of the current season (e.g., "2026-27"). |
| `season_short_display_name` | String | Short name ESPN shows for the season; Formula 1 sends the series name. |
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
| `season_type_standings_$ref` | String | URL of the ESPN Core API standings of the season type. |
| `season_type_slug` | String | URL-friendly identifier of the current season type (e.g., "preseason"). |
| `season_types_$ref` | String | URL of the ESPN Core API resource listing all season types for the current season. |
| `season_types_count` | Int64 | Total number of season types in the current season (e.g., 5). |
| `season_types_page_index` | Int64 | Index of the current page of the season types listing (1-based). |
| `season_types_page_size` | Int64 | Number of season types returned per page in the listing. |
| `season_types_page_count` | Int64 | Total number of pages in the season types listing. |
| `season_types_items` | String | JSON-encoded list of season type nodes for the current season, each with id, name, abbreviation, dates, and links to groups, weeks and corrections. |
| `season_athletes_$ref` | String | URL of the ESPN Core API athletes resource for the current season. |
| `seasons_$ref` | String | URL of the ESPN Core API resource listing all seasons for the league. |
| `events_$ref` | String | URL of the ESPN Core API events resource listing the league's games. |
| `calendar_$ref` | String | URL of the ESPN Core API calendar resource for the league. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_racing_league_root-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_racing_league_root-example}

```python
espn_racing_league_root(league='f1')
```

## espn_racing_seasons

Seasons.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/seasons`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/seasons?limit=200](https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/seasons?limit=200)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `f1` (required; no default). `f1` (Formula 1), `irl` (IndyCar), `nascar-premier` (Cup Series), `nascar-secondary` (O'Reilly Series, formerly Xfinity) or `nascar-truck` (Truck Series). |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_racing_seasons-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API season resource that this row links to (e.g., ".../leagues/nba/seasons/2027"). |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_racing_seasons-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_racing_seasons-example}

```python
espn_racing_seasons(league='f1')
```

## espn_racing_player_core

Athlete core.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/athletes/{athlete_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/athletes/4665](https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/athletes/4665)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `f1` (required; no default). `f1` (Formula 1), `irl` (IndyCar), `nascar-premier` (Cup Series), `nascar-secondary` (O'Reilly Series, formerly Xfinity) or `nascar-truck` (Truck Series). |
| `athlete_id` | `athlete_id` |  | `Y` |  | ESPN driver id. |

### Returns {#espn_racing_player_core-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this athlete (the athlete record in the league's athletes collection). |
| `id` | Int64 | ESPN numeric athlete identifier (e.g., 4239). |
| `uid` | String | ESPN universal identifier string encoding sport, league and athlete ids (e.g., "s:40~l:46~a:4239"). |
| `guid` | String | ESPN globally unique identifier (UUID string) for the athlete. |
| `type` | String | Sport type of the athlete record (e.g., "basketball"). |
| `alternate_id` | Int64 | Second id ESPN keeps for the driver. |
| `first_name` | String | Athlete's given name (e.g., "Evan"). |
| `middle_name` | String | Middle name; empty when ESPN has none. |
| `last_name` | String | Athlete's family name (e.g., "Turner"). |
| `full_name` | String | Athlete's complete name, first and last (e.g., "Evan Turner"). |
| `display_name` | String | Athlete's full name as shown on ESPN (e.g., "Evan Turner"). |
| `short_name` | String | Abbreviated athlete name, first initial plus last name (e.g., "E. Turner"). |
| `date_of_birth` | String | Athlete's birth date and time as an ISO 8601 UTC timestamp (e.g., "1988-10-27T07:00Z"). |
| `links` | String | JSON-encoded list of ESPN web link nodes for the athlete (e.g., the player card), each with href, rel, text, language and premium/external flags. |
| `slug` | String | URL-friendly lowercase hyphenated athlete name used in ESPN links (e.g., "evan-turner"). |
| `linked` | Boolean | Whether the athlete record is linked to related ESPN entities or pages (true/false). |
| `active` | Boolean | Whether the athlete is currently active on a roster (true) or not (false). |
| `abbreviation` | String | Three-letter code of the driver (e.g. "VER"). |
| `vehicles` | String | JSON-encoded list of the driver's cars: number, manufacturer, engine, chassis and team. |
| `birth_place_city` | String | City where the athlete was born (e.g., "Chicago"). |
| `headshot_href` | String | URL of the athlete's headshot image on the ESPN CDN. |
| `headshot_alt` | String | Alt text for the athlete's headshot image, typically the athlete's name. |
| `flag_href` | String | URL of the flag image of the driver's country. |
| `flag_alt` | String | Country the flag stands for. |
| `flag_rel` | String | JSON-encoded list of link tags on the flag image. |
| `status_id` | Int64 | ESPN numeric identifier of the athlete's roster status (e.g., 2). |
| `status_name` | String | Name of the athlete's roster status (e.g., "Inactive"). |
| `status_type` | String | Lowercase code for the athlete's roster status type (e.g., "inactive"). |
| `status_abbreviation` | String | Short label for the athlete's roster status (e.g., "Inactive"). |
| `leagues_$ref` | String | URL of the ESPN Core API list of leagues the driver appears in. |
| `default_league_$ref` | String | URL of the ESPN Core API league ESPN files the driver under. |
| `debut_year` | Int64 | Four-digit year of the athlete's professional debut season in the league (e.g., 2010). |
| `birth_place_state` | String | State or region abbreviation where the athlete was born (e.g., "IL"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_racing_player_core-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_racing_player_core-example}

```python
espn_racing_player_core(league='f1', athlete_id='4665')
```

## espn_racing_player_eventlog

Athlete eventlog.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/athletes/{athlete_id}/eventlog`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/athletes/4665/eventlog](https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/athletes/4665/eventlog)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `f1` (required; no default). `f1` (Formula 1), `irl` (IndyCar), `nascar-premier` (Cup Series), `nascar-secondary` (O'Reilly Series, formerly Xfinity) or `nascar-truck` (Truck Series). |
| `athlete_id` | `athlete_id` |  | `Y` |  | ESPN driver id. |

### Returns {#espn_racing_player_eventlog-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season of the log, read from the payload's $ref (/seasons/<year>/); ESPN serves the athlete's current season. |
| `event_id` | Int64 | ESPN event (game) id, read from the item's event link. |
| `competition_id` | Int64 | ESPN competition id, read from the item's competition link (the event id for a one-game event). |
| `team_id` | Int64 | ESPN id of the team the athlete played for in that game. |
| `played` | Boolean | True when the athlete appeared in the game. |
| `event_ref` | String | Core v2 URL of the event. |
| `competition_ref` | String | Core v2 URL of the competition. |
| `statistics_ref` | String | Core v2 URL of the athlete's statistics for that game (one more request reads them). |
| `count` | Int64 | Games in the athlete's log across every page (the events envelope's count), the same on every row; more than the row count means this is one page of several (pass params={'page': n}). |
| `page_count` | Int64 | Pages the log spans (the events envelope's pageCount, 25 games a page), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_racing_player_eventlog-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_racing_player_eventlog-example}

```python
espn_racing_player_eventlog(league='f1', athlete_id='4665')
```

## espn_racing_games

Events.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/events`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/events?limit=500](https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/events?limit=500)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `f1` (required; no default). `f1` (Formula 1), `irl` (IndyCar), `nascar-premier` (Cup Series), `nascar-secondary` (O'Reilly Series, formerly Xfinity) or `nascar-truck` (Truck Series). |
| `dates` | `dates` |  |  | `Y` | Date or date range filter (YYYYMMDD or YYYYMMDD-YYYYMMDD). |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_racing_games-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API event resource the row links to, e.g. "http://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/events/{event_id}". |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_racing_games-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_racing_games-example}

```python
espn_racing_games(league='f1')
```

## espn_racing_game

Event.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/events/{event_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/events/600057451](https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/events/600057451)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `f1` (required; no default). `f1` (Formula 1), `irl` (IndyCar), `nascar-premier` (Cup Series), `nascar-secondary` (O'Reilly Series, formerly Xfinity) or `nascar-truck` (Truck Series). |
| `event_id` | `event_id` |  | `Y` |  | ESPN event id: one race weekend, from the scoreboard's ``event_id``. |

### Returns {#espn_racing_game-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `event_id` | Int64 | ESPN event id of the race weekend; the wrappers' event_id argument. |
| `session_id` | Int64 | ESPN competition id of the session; the wrappers' cid argument. NASCAR and IndyCar reuse the event id. |
| `session` | String | Session as ESPN codes it (e.g. "Race", "Qual", "FP1"); null when ESPN names none, as for NASCAR and IndyCar. |
| `session_date` | String | Scheduled start of the session as ESPN sends it (ISO 8601, UTC). |
| `position` | Int64 | Place in the session's order, 1 the best; null when ESPN gives none. |
| `start_position` | Int64 | Place on the starting grid; null for practice and qualifying. |
| `athlete_id` | Int64 | ESPN athlete id of the driver. |
| `winner` | Boolean | True for the driver ESPN flags as the winner. Null when ESPN flags nobody, as in several 2026 NASCAR races. |
| `vehicle_number` | String | Car number, as text. |
| `manufacturer` | String | Manufacturer or constructor (e.g. "Chevrolet", "McLaren"). |
| `team` | String | Team that entered the car; null when ESPN names none. |
| `sponsor` | String | Main sponsor on the car. |
| `owner` | String | Owner of the car. |
| `crew_chief` | String | Crew chief; ESPN lists one for NASCAR. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_racing_game-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_racing_game-example}

```python
espn_racing_game(league='f1', event_id='600057451')
```

## espn_racing_teams_core

Teams core.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/teams`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/teams?limit=1000&page=1](https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/teams?limit=1000&page=1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `f1` (required; no default). `f1` (Formula 1), `irl` (IndyCar), `nascar-premier` (Cup Series), `nascar-secondary` (O'Reilly Series, formerly Xfinity) or `nascar-truck` (Truck Series). |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |
| `page` | `page` |  |  | `Y` | page query parameter. |

### Returns {#espn_racing_teams_core-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | Core v2 URL of one team in the league (.../teams/{team_id}); one row per team on the requested page. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_racing_teams_core-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_racing_teams_core-example}

```python
espn_racing_teams_core(league='f1')
```

### See Also {#espn_racing_teams_core-see-also}

- [`espn_racing_teams_site`](../site.md#espn_racing_teams_site) — the team list itself, with names and ids (Site v2).

## espn_racing_venues

Venues.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/venues`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/venues?limit=1000](https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/venues?limit=1000)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `f1` (required; no default). `f1` (Formula 1), `irl` (IndyCar), `nascar-premier` (Cup Series), `nascar-secondary` (O'Reilly Series, formerly Xfinity) or `nascar-truck` (Truck Series). |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_racing_venues-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API venue resource this row links to (e.g., "http://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/venues/14"), which returns the venue's full details. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_racing_venues-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_racing_venues-example}

```python
espn_racing_venues(league='f1')
```

## espn_racing_venue

Venue.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/venues/{venue_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/venues/1](https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/venues/1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `f1` (required; no default). `f1` (Formula 1), `irl` (IndyCar), `nascar-premier` (Cup Series), `nascar-secondary` (O'Reilly Series, formerly Xfinity) or `nascar-truck` (Truck Series). |
| `venue_id` | `venue_id` |  | `Y` |  | venue_id path parameter. |

### Returns {#espn_racing_venue-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API venue resource this row links to (e.g., "http://sports.core.api.espn.com/v2/sports/football/leagues/nfl/venues/3663"). |
| `id` | Int64 | Numeric identifier of the venue in the source's own id system. |
| `full_name` | String | Full official name of the venue (e.g., "Burke-Tarr Stadium"). |
| `images` | String | JSON-encoded list of venue images; often empty. |
| `shape` | String | Shape of the track (e.g. "Super Speedway Tri-Oval"). |
| `length` | Float64 | Lap length, in miles for the captured American tracks. |
| `alternate_id` | Int64 | Second id ESPN keeps for the venue. |
| `address_city` | String | City or town the track is in. |
| `address_state` | String | State or region; for rugby, sometimes the country. |
| `address_country` | String | Country the track is in. |
| `country_flag_href` | String | URL of the country's flag image. |
| `country_flag_alt` | String | Country the flag stands for. |
| `country_flag_rel` | String | JSON-encoded list of link tags on the flag image. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_racing_venue-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_racing_venue-example}

```python
espn_racing_venue(league='f1', venue_id=1)
```

## espn_racing_circuits

The circuits of a series, as reference links (Formula 1 only; the others answer an empty list).

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/circuits`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/circuits?limit=1000](https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/circuits?limit=1000)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `f1` (required; no default). `f1` (Formula 1), `irl` (IndyCar), `nascar-premier` (Cup Series), `nascar-secondary` (O'Reilly Series, formerly Xfinity) or `nascar-truck` (Truck Series). |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_racing_circuits-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API circuit; its id is the last path segment. |
| `count` | Int64 | Rows ESPN holds for the request across every page, the same on every row. |
| `page_count` | Int64 | Pages the rows span at the requested limit, the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_racing_circuits-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_racing_circuits-example}

```python
espn_racing_circuits(league='f1')
```

## espn_racing_circuit

One circuit, with its length, turns, race distance and lap record holder.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/circuits/{circuit_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/circuits/601](https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/circuits/601)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `f1` (required; no default). `f1` (Formula 1), `irl` (IndyCar), `nascar-premier` (Cup Series), `nascar-secondary` (O'Reilly Series, formerly Xfinity) or `nascar-truck` (Truck Series). |
| `circuit_id` | `circuit_id` |  | `Y` |  | ESPN circuit id, from the scoreboard's ``circuit_id``. |

### Returns {#espn_racing_circuit-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API circuit. |
| `id` | Int64 | ESPN's numeric circuit id, the circuit_id of an event or a session. |
| `full_name` | String | Full name of the circuit as ESPN prints it. |
| `type` | String | Kind of circuit (e.g. "Street"). |
| `length` | String | Lap length with its unit (e.g. "5.303 km"). |
| `distance` | String | Race distance with its unit. |
| `laps` | Int64 | Laps in the race. |
| `turns` | Int64 | Turns on a lap. |
| `direction` | String | Direction of travel (e.g. "Clockwise"). |
| `established` | Int64 | Year the circuit was first used. |
| `fastest_lap_time` | String | Lap record, as minutes:seconds. |
| `fastest_lap_year` | Int64 | Year the lap record was set. |
| `diagrams` | String | JSON-encoded list of circuit diagram images. |
| `address_city` | String | City or town the circuit is in. |
| `address_country` | String | Country the circuit is in. |
| `fastest_lap_driver_$ref` | String | URL of the ESPN Core API driver who holds the lap record. |
| `track_$ref` | String | URL of the ESPN Core API venue record of the track. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_racing_circuit-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_racing_circuit-example}

```python
espn_racing_circuit(league='f1', circuit_id=601)
```
