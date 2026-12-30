---
title: "Tennis — ESPN core API (v2) — Other"
sidebar_label: "Other"
sidebar_position: 4
description: "Tennis — ESPN core API (v2) — Other — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Tennis — ESPN core API (v2) — Other

## espn_tennis_league_root

League root.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp](https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `atp` (required; no default). `atp` (men) or `wta` (women): the two https://sports.core.api.espn.com/v2/sports/tennis/leagues lists. For a tournament both tours play, the scoreboard returns every draw under either; the `espn_tennis_game*` functions return the asked tour's draws and mixed doubles. |

### Returns {#espn_tennis_league_root-returns}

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
| `midsize_name` | String | Mid-length name of the tour. |
| `color` | String | Primary brand color of the league, as a hex RGB string without the leading hash (e.g., "253b73"). |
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
| `season_type_slug` | String | URL-friendly identifier of the current season type (e.g., "preseason"). |
| `season_types_$ref` | String | URL of the ESPN Core API resource listing all season types for the current season. |
| `season_types_count` | Int64 | Total number of season types in the current season (e.g., 5). |
| `season_types_page_index` | Int64 | Index of the current page of the season types listing (1-based). |
| `season_types_page_size` | Int64 | Number of season types returned per page in the listing. |
| `season_types_page_count` | Int64 | Total number of pages in the season types listing. |
| `season_types_items` | String | JSON-encoded list of season type nodes for the current season, each with id, name, abbreviation, dates, and links to groups, weeks and corrections. |
| `season_rankings_$ref` | String | URL of the ESPN Core API rankings resource for the current season. |
| `season_athletes_$ref` | String | URL of the ESPN Core API athletes resource for the current season. |
| `seasons_$ref` | String | URL of the ESPN Core API resource listing all seasons for the league. |
| `events_$ref` | String | URL of the ESPN Core API events resource listing the league's games. |
| `tournaments_$ref` | String | URL of the ESPN Core API list of the tour's tournaments. |
| `rankings_$ref` | String | URL of the ESPN Core API rankings resource for the league. |
| `calendar_$ref` | String | URL of the ESPN Core API calendar resource for the league. |
| `transactions_$ref` | String | URL of the ESPN Core API transactions resource for the league. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_tennis_league_root-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_tennis_league_root-example}

```python
espn_tennis_league_root(league='atp')
```

## espn_tennis_seasons

Seasons.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/seasons`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/seasons?limit=200](https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/seasons?limit=200)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `atp` (required; no default). `atp` (men) or `wta` (women): the two https://sports.core.api.espn.com/v2/sports/tennis/leagues lists. For a tournament both tours play, the scoreboard returns every draw under either; the `espn_tennis_game*` functions return the asked tour's draws and mixed doubles. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_tennis_seasons-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API season resource that this row links to (e.g., ".../leagues/nba/seasons/2027"). |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_tennis_seasons-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_tennis_seasons-example}

```python
espn_tennis_seasons(league='atp')
```

## espn_tennis_games

Events.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/events`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/events?limit=500](https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/events?limit=500)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `atp` (required; no default). `atp` (men) or `wta` (women): the two https://sports.core.api.espn.com/v2/sports/tennis/leagues lists. For a tournament both tours play, the scoreboard returns every draw under either; the `espn_tennis_game*` functions return the asked tour's draws and mixed doubles. |
| `dates` | `dates` |  |  | `Y` | Date or date range filter (YYYYMMDD or YYYYMMDD-YYYYMMDD). |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_tennis_games-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API event resource the row links to, e.g. "http://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/events/{event_id}". |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_tennis_games-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_tennis_games-example}

```python
espn_tennis_games(league='atp')
```

## espn_tennis_game

Event.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/events/{event_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/events/189-2026](https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/events/189-2026)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `atp` (required; no default). `atp` (men) or `wta` (women): the two https://sports.core.api.espn.com/v2/sports/tennis/leagues lists. For a tournament both tours play, the scoreboard returns every draw under either; the `espn_tennis_game*` functions return the asked tour's draws and mixed doubles. |
| `event_id` | `event_id` |  | `Y` |  | ESPN event id, ``<tournament id>-<season>`` (``189-2026`` is the 2026 US Open). |

### Returns {#espn_tennis_game-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `event_id` | String | ESPN event id, the tournament in one season, as text: "<tournament id>-<season>" (e.g. "189-2026"). |
| `tournament_id` | Int64 | ESPN tournament id, the same every season (e.g. 189, the US Open); the number event_id starts with. |
| `event_name` | String | Tournament name (e.g. "US Open"). |
| `event_short_name` | String | Short form of the tournament name; often the same as event_name. |
| `event_date` | String | Start of the tournament as ESPN sends it (ISO 8601, UTC). |
| `event_end_date` | String | End of the tournament as ESPN sends it (ISO 8601, UTC). |
| `event_status` | String | Tournament status name (e.g. "STATUS_FINAL"). |
| `season` | Int64 | Season the tournament belongs to. |
| `city` | String | City the tournament is played in (e.g. "New York"). |
| `country` | String | Country the tournament is played in, as ESPN writes it (e.g. "USA"). |
| `matches` | Int64 | Matches ESPN holds for the tournament in the asked tour's draws and mixed doubles, qualifying included. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_tennis_game-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_tennis_game-example}

```python
espn_tennis_game(league='atp', event_id='189-2026')
```

## espn_tennis_tournaments

Tournaments.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/tournaments`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/tournaments?limit=200](https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/tournaments?limit=200)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `atp` (required; no default). `atp` (men) or `wta` (women): the two https://sports.core.api.espn.com/v2/sports/tennis/leagues lists. For a tournament both tours play, the scoreboard returns every draw under either; the `espn_tennis_game*` functions return the asked tour's draws and mixed doubles. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_tennis_tournaments-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API tournament resource this row links to (e.g., "http://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/tournaments/1"). |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_tennis_tournaments-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_tennis_tournaments-example}

```python
espn_tennis_tournaments(league='atp')
```

## espn_tennis_tournament

Tournament.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/tournaments/{tournament_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/tournaments/189](https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/tournaments/189)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `atp` (required; no default). `atp` (men) or `wta` (women): the two https://sports.core.api.espn.com/v2/sports/tennis/leagues lists. For a tournament both tours play, the scoreboard returns every draw under either; the `espn_tennis_game*` functions return the asked tour's draws and mixed doubles. |
| `tournament_id` | `tournament_id` |  | `Y` |  | ESPN tournament id, the same every season (189 is the US Open); ``event_id`` starts with it. |

### Returns {#espn_tennis_tournament-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this tournament. |
| `id` | Int64 | ESPN tournament id, the same every season (e.g. 189, the US Open). |
| `display_name` | String | Tournament name as ESPN writes it here (e.g. "U.s. Open"). |
| `major` | Boolean | True for a Grand Slam tournament. |
| `seasons_$ref` | String | URL of the ESPN Core API list of the tournament's seasons. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_tennis_tournament-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_tennis_tournament-example}

```python
espn_tennis_tournament(league='atp', tournament_id='189')
```

## espn_tennis_tournament_seasons

Tournament seasons.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/tournaments/{tournament_id}/seasons`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/tournaments/189/seasons?limit=200](https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/tournaments/189/seasons?limit=200)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `atp` (required; no default). `atp` (men) or `wta` (women): the two https://sports.core.api.espn.com/v2/sports/tennis/leagues lists. For a tournament both tours play, the scoreboard returns every draw under either; the `espn_tennis_game*` functions return the asked tour's draws and mixed doubles. |
| `tournament_id` | `tournament_id` |  | `Y` |  | ESPN tournament id, the same every season (189 is the US Open); ``event_id`` starts with it. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_tennis_tournament_seasons-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for one season of the tournament. |
| `count` | Int64 | Seasons ESPN lists for the tournament across every page, the same on every row. |
| `page_count` | Int64 | Pages the seasons span at the requested limit, the same on every row. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_tennis_tournament_seasons-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_tennis_tournament_seasons-example}

```python
espn_tennis_tournament_seasons(league='atp', tournament_id='189')
```

## espn_tennis_tournament_season

Champions and runners-up of one tournament in one season, by draw.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/tournaments/{tournament_id}/seasons/{season}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/tournaments/189/seasons/2026](https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/tournaments/189/seasons/2026)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `atp` (required; no default). `atp` (men) or `wta` (women): the two https://sports.core.api.espn.com/v2/sports/tennis/leagues lists. For a tournament both tours play, the scoreboard returns every draw under either; the `espn_tennis_game*` functions return the asked tour's draws and mixed doubles. |
| `tournament_id` | `tournament_id` |  | `Y` |  | ESPN tournament id, the same every season (189 is the US Open); ``event_id`` starts with it. |
| `season` | `season` |  | `Y` |  | Season (YYYY). |

### Returns {#espn_tennis_tournament_season-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season of the edition. |
| `event_id` | String | ESPN event id, the tournament in one season, as text: "<tournament id>-<season>" (e.g. "189-2026"). |
| `tournament_id` | Int64 | ESPN tournament id, the same every season (e.g. 189, the US Open); the number event_id starts with. |
| `tournament_name` | String | Tournament name (e.g. "US Open"). |
| `major` | Boolean | True for a Grand Slam tournament. |
| `draw` | String | Draw the row describes: "mens-singles", "womens-singles", "mens-doubles", "womens-doubles" or "mixed-doubles". |
| `champion_id` | Int64 | ESPN athlete id of the champion (the first of a doubles pair). |
| `champion_partner_id` | Int64 | ESPN athlete id of the champion's doubles partner; null in singles. |
| `runner_up_id` | Int64 | ESPN athlete id of the losing finalist (the first of a doubles pair). |
| `runner_up_partner_id` | Int64 | ESPN athlete id of the losing finalist's doubles partner; null in singles. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_tennis_tournament_season-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_tennis_tournament_season-example}

```python
espn_tennis_tournament_season(league='atp', tournament_id='189', season=2026)
```
