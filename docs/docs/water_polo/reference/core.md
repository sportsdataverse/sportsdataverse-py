---
title: Water polo — ESPN core API (v2)
sidebar_label: ESPN core API (v2)
description: "Water polo — ESPN core API (v2) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 21
toc_max_heading_level: 2
---
# Water polo — ESPN core API (v2)

`sportsdataverse.water_polo` — 18 endpoints.

## espn_water_polo_league_root

League root.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo](https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `mens-college-water-polo` (required; no default). `mens-college-water-polo` or `womens-college-water-polo`. |

### Returns {#espn_water_polo_league_root-returns}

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
| `events_$ref` | String | URL of the ESPN Core API events resource listing the league's games. |
| `rankings_$ref` | String | URL of the ESPN Core API rankings resource for the league. |
| `calendar_$ref` | String | URL of the ESPN Core API calendar resource for the league. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_water_polo_league_root-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_water_polo_league_root-example}

```python
espn_water_polo_league_root(league='mens-college-water-polo')
```

## espn_water_polo_season_pointer

Season pointer.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/season`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/season](https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/season)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `mens-college-water-polo` (required; no default). `mens-college-water-polo` or `womens-college-water-polo`. |

### Returns {#espn_water_polo_season_pointer-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API season resource for this league season (e.g., the NBA 2027 season), which this pointer row links to. |
| `year` | Int64 | Year ESPN uses to label the season. For a season that crosses calendar years, basketball and hockey leagues use the year it ends (2027 for 2026-27); American football and soccer use the year it starts. |
| `start_date` | String | ISO 8601 UTC timestamp for the start of the season (e.g., "2026-09-30T07:00Z"). |
| `end_date` | String | ISO 8601 UTC timestamp for the end of the season, including the postseason (e.g., "2027-06-26T06:59Z"). |
| `display_name` | String | Display label for the season, typically spanning two calendar years (e.g., "2026-27"). |
| `type_$ref` | String | URL of the ESPN Core API season-type resource for the current season type (e.g., preseason, regular season). |
| `type_id` | Int64 | ESPN identifier of the current season type (e.g., 1 for preseason). |
| `type_type` | Int64 | Numeric code of the current season type (e.g., 1 for preseason). |
| `type_name` | String | Full name of the current season type (e.g., "Preseason"). |
| `type_abbreviation` | String | Short abbreviation of the current season type (e.g., "pre"). |
| `type_year` | Int64 | Season year the current season type belongs to (e.g., 2027). |
| `type_start_date` | String | ISO 8601 UTC timestamp for the start of the current season type (e.g., "2026-09-30T07:00Z"). |
| `type_end_date` | String | ISO 8601 UTC timestamp for the end of the current season type (e.g., "2026-10-20T06:59Z"). |
| `type_has_groups` | Boolean | Whether the current season type is organized into groups such as conferences or divisions. |
| `type_has_standings` | Boolean | Whether standings are tracked for the current season type. |
| `type_has_legs` | Boolean | Whether the current season type is played in legs (e.g., two-leg ties). |
| `type_slug` | String | URL-friendly slug of the current season type (e.g., "preseason"). |
| `types_$ref` | String | URL of the ESPN Core API resource listing all season types for this season. |
| `types_count` | Int64 | Total number of season types available for the season (e.g., 5). |
| `types_page_index` | Int64 | Index of the current page in the paginated season-types listing, starting at 1. |
| `types_page_size` | Int64 | Maximum number of season types returned per page in the listing. |
| `types_page_count` | Int64 | Total number of pages in the paginated season-types listing. |
| `types_items` | String | JSON-encoded list of season-type objects for the season, each with id, name, abbreviation, start and end dates, standings/groups flags, and links to weeks, groups and corrections. |
| `rankings_$ref` | String | URL of the ESPN Core API resource listing the rankings for this season. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_water_polo_season_pointer-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_water_polo_season_pointer-example}

```python
espn_water_polo_season_pointer(league='mens-college-water-polo')
```

## espn_water_polo_seasons

Seasons.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/seasons`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/seasons?limit=200](https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/seasons?limit=200)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `mens-college-water-polo` (required; no default). `mens-college-water-polo` or `womens-college-water-polo`. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_water_polo_seasons-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API season resource that this row links to (e.g., ".../leagues/nba/seasons/2027"). |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_water_polo_seasons-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_water_polo_seasons-example}

```python
espn_water_polo_seasons(league='mens-college-water-polo')
```

## espn_water_polo_season_info

Season info.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/seasons/{season}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/seasons/2026](https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/seasons/2026)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `mens-college-water-polo` (required; no default). `mens-college-water-polo` or `womens-college-water-polo`. |
| `season` | `season` |  | `Y` |  | season path parameter. |

### Returns {#espn_water_polo_season_info-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API season resource for this league season (e.g., the NBA 2024 season). |
| `year` | Int64 | Year ESPN uses to label the season. For a season that crosses calendar years, basketball and hockey leagues use the year it ends (2024 for 2023-24); American football and soccer use the year it starts. |
| `start_date` | String | UTC timestamp when the season starts, in ISO 8601 form (e.g., "2023-10-05T07:00Z"). |
| `end_date` | String | UTC timestamp when the season ends, in ISO 8601 form (e.g., "2024-06-21T06:59Z"). |
| `display_name` | String | Display label for the season (e.g., "2023-24"). |
| `type_$ref` | String | URL of the ESPN Core API season type resource for the current season type (e.g., regular season). |
| `type_id` | Int64 | ESPN identifier for the current season type (e.g., 2 for regular season). |
| `type_type` | Int64 | Numeric code for the season type (e.g., 2 for regular season). |
| `type_name` | String | Full name of the current season type (e.g., "Regular Season"). |
| `type_abbreviation` | String | Short code for the current season type (e.g., "reg"). |
| `type_year` | Int64 | Season year the current season type belongs to (e.g., 2024). |
| `type_start_date` | String | UTC timestamp when the current season type starts, in ISO 8601 form (e.g., "2023-10-24T07:00Z"). |
| `type_end_date` | String | UTC timestamp when the current season type ends, in ISO 8601 form (e.g., "2024-04-15T06:59Z"). |
| `type_has_groups` | Boolean | Whether the current season type is organized into groups such as conferences or divisions. |
| `type_has_standings` | Boolean | Whether standings are kept for the current season type. |
| `type_has_legs` | Boolean | Whether the current season type is played in legs, i.e. multi-game rounds. |
| `type_slug` | String | URL-friendly slug for the current season type (e.g., "regular-season"). |
| `types_$ref` | String | URL of the ESPN Core API resource listing all season types (preseason, regular season, etc.) for this season. |
| `types_count` | Int64 | Total number of season types available for this season (e.g., 5). |
| `types_page_index` | Int64 | One-based index of the current page in the season types listing. |
| `types_page_size` | Int64 | Maximum number of season types returned per page. |
| `types_page_count` | Int64 | Total number of pages in the paginated season types listing. |
| `types_items` | String | JSON-encoded list of the season types for this season, each with id, name, abbreviation, start and end dates, and links to its related resources. |
| `rankings_$ref` | String | URL of the ESPN Core API resource with rankings for this season. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_water_polo_season_info-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_water_polo_season_info-example}

```python
espn_water_polo_season_info(league='mens-college-water-polo', season=2026)
```

## espn_water_polo_season_types

Season types.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/seasons/{season}/types`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/seasons/2026/types](https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/seasons/2026/types)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `mens-college-water-polo` (required; no default). `mens-college-water-polo` or `womens-college-water-polo`. |
| `season` | `season` |  | `Y` |  | season path parameter. |

### Returns {#espn_water_polo_season_types-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API season-type resource for the season (e.g., preseason, regular season, postseason), as listed in the collection's items array. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_water_polo_season_types-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_water_polo_season_types-example}

```python
espn_water_polo_season_types(league='mens-college-water-polo', season=2026)
```

## espn_water_polo_season_type

Season type.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/seasons/{season}/types/{season_type}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/seasons/2026/types/2](https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/seasons/2026/types/2)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `mens-college-water-polo` (required; no default). `mens-college-water-polo` or `womens-college-water-polo`. |
| `season` | `season` |  | `Y` |  | season path parameter. |
| `season_type` | `season_type` |  | `Y` |  | season_type path parameter. |

### Returns {#espn_water_polo_season_type-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API season-type resource this row describes (a season-type node under a league season, e.g., regular season or postseason). |
| `id` | Int64 | ESPN identifier of the season type, as a string-like integer (e.g., 2 for the regular season). |
| `type` | Int64 | Numeric code of the season type within the season (1 preseason, 2 regular season, 3 postseason, 4 offseason). |
| `name` | String | Full display name of the season type (e.g., "Regular Season"). |
| `abbreviation` | String | Short label for the season type (e.g., "reg" for the regular season). |
| `year` | Int64 | Calendar year of the season that this season type belongs to (e.g., 2024). |
| `start_date` | String | ISO 8601 timestamp for when the season type begins (e.g., "2024-09-05T07:00Z"). |
| `end_date` | String | ISO 8601 timestamp for when the season type ends (e.g., "2025-01-06T07:59Z"). |
| `has_groups` | Boolean | Whether the season type is divided into groups such as conferences and divisions. |
| `has_standings` | Boolean | Whether ESPN publishes standings for this season type. |
| `has_legs` | Boolean | Whether the season type is played in multiple legs, as in two-leg ties; usually false for leagues that play single games. |
| `slug` | String | URL-friendly lowercase identifier for the season type (e.g., "regular-season"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_water_polo_season_type-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_water_polo_season_type-example}

```python
espn_water_polo_season_type(league='mens-college-water-polo', season=2026, season_type=2)
```

## espn_water_polo_season_teams

Season teams.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/seasons/{season}/teams`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/seasons/2026/teams?limit=1000&page=1](https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/seasons/2026/teams?limit=1000&page=1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `mens-college-water-polo` (required; no default). `mens-college-water-polo` or `womens-college-water-polo`. |
| `season` | `season` |  | `Y` |  | season path parameter. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |
| `page` | `page` |  |  | `Y` | page query parameter. |

### Returns {#espn_water_polo_season_teams-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API season-team resource the row links to, i.e. one team's entry within the season (e.g., "http://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/seasons/2024/teams/1"). |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_water_polo_season_teams-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_water_polo_season_teams-example}

```python
espn_water_polo_season_teams(league='mens-college-water-polo', season=2026)
```

## espn_water_polo_season_team

Season team.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/seasons/{season}/teams/{team_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/seasons/2026/teams/26](https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/seasons/2026/teams/26)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `mens-college-water-polo` (required; no default). `mens-college-water-polo` or `womens-college-water-polo`. |
| `season` | `season` |  | `Y` |  | season path parameter. |
| `team_id` | `team_id` |  | `Y` |  | team_id path parameter. |

### Returns {#espn_water_polo_season_team-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API season-team resource for this team in the given season. |
| `id` | Int64 | ESPN numeric identifier for the team (e.g., 4). |
| `uid` | String | ESPN universal identifier string encoding sport, league and team (e.g., "s:40~l:46~t:4"). |
| `slug` | String | URL-friendly lowercase hyphenated team identifier (e.g., "chicago-bulls"). |
| `location` | String | Geographic location of the team, usually the city (e.g., "Chicago"). |
| `name` | String | Team nickname without the location (e.g., "Bulls"). |
| `nickname` | String | Nickname ESPN gives the team, often the same as its name. |
| `abbreviation` | String | Short abbreviation for the team, typically three letters (e.g., "CHI"). |
| `display_name` | String | Full team name combining location and nickname (e.g., "Chicago Bulls"). |
| `short_display_name` | String | Shortened display name of the team, usually the nickname (e.g., "Bulls"). |
| `color` | String | Primary brand color of the team as a hex RGB string without the leading hash (e.g., "ce1141"). |
| `is_active` | Boolean | Whether the team is currently active in the league. |
| `is_all_star` | Boolean | Whether the team is an All-Star exhibition team rather than a regular franchise team. |
| `logos` | String | JSON-encoded list of team logo image nodes, each with href, width, height, rel and last-updated timestamp. |
| `alternate_ids_sdr` | String | Id of the team or game in ESPN's older SDR system. |
| `record_$ref` | String | URL of the ESPN Core API resource with the team's win-loss record for the season. |
| `events_$ref` | String | URL of the ESPN Core API resource listing the team's events (games) in the season. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_water_polo_season_team-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_water_polo_season_team-example}

```python
espn_water_polo_season_team(league='mens-college-water-polo', season=2026, team_id='26')
```

## espn_water_polo_games

Events.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/events`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/events?limit=500](https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/events?limit=500)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `mens-college-water-polo` (required; no default). `mens-college-water-polo` or `womens-college-water-polo`. |
| `dates` | `dates` |  |  | `Y` | Date or date range filter (YYYYMMDD or YYYYMMDD-YYYYMMDD). |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_water_polo_games-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API event resource the row links to, e.g. "http://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/events/{event_id}". |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_water_polo_games-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_water_polo_games-example}

```python
espn_water_polo_games(league='mens-college-water-polo')
```

## espn_water_polo_game

Event.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/events/{event_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/events/401932700](https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/events/401932700)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `mens-college-water-polo` (required; no default). `mens-college-water-polo` or `womens-college-water-polo`. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |

### Returns {#espn_water_polo_game-returns}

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

### Raises {#espn_water_polo_game-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_water_polo_game-example}

```python
espn_water_polo_game(league='mens-college-water-polo', event_id='401932700')
```

## espn_water_polo_game_competition

Event competition.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/events/{event_id}/competitions/{cid}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/events/401932700/competitions/401932700](https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/events/401932700/competitions/401932700)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `mens-college-water-polo` (required; no default). `mens-college-water-polo` or `womens-college-water-polo`. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_water_polo_game_competition-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this competition (the event's competition record). |
| `id` | Int64 | ESPN numeric identifier of the competition, which matches the event id (e.g., 401584793). |
| `guid` | String | Globally unique identifier (UUID) ESPN assigns to the competition. |
| `uid` | String | ESPN universal identifier for the competition (e.g., "s:40~l:46~e:401584793~c:401584793"), encoding sport, league, event and competition. |
| `date` | String | Scheduled start date and time of the competition in UTC, ISO 8601 form (e.g., "2023-11-09T01:00Z"). |
| `last_updated` | String | Last change to the record as ESPN sends it (ISO 8601, UTC). |
| `attendance` | Int64 | Reported number of spectators at the game (e.g., 17341). |
| `necessary` | Boolean | ESPN flag indicating the competition is a necessary game. Its precise meaning is not documented. |
| `time_valid` | Boolean | Whether the scheduled start time is confirmed as valid. |
| `neutral_site` | Boolean | Whether the game is played at a neutral site rather than a team's home venue. |
| `preview_available` | Boolean | Whether a game preview is available for the competition. |
| `recap_available` | Boolean | Whether a game recap is available for the competition. |
| `boxscore_available` | Boolean | Whether a boxscore is available for the competition. |
| `lineup_available` | Boolean | Whether lineup information is available for the competition. |
| `gamecast_available` | Boolean | Whether the Gamecast live game tracker is available for the competition. |
| `play_by_play_available` | Boolean | Whether play-by-play data is available for the competition. |
| `conversation_available` | Boolean | Whether a fan conversation or chat feature is available for the competition. |
| `commentary_available` | Boolean | Whether text commentary is available for the competition. |
| `pickcenter_available` | Boolean | Whether betting odds and pick information (Pickcenter) are available for the competition. |
| `summary_available` | Boolean | Whether a game summary is available for the competition. |
| `live_available` | Boolean | Whether live coverage is available for the competition. |
| `tickets_available` | Boolean | Whether ticket information is available for the competition. |
| `shot_chart_available` | Boolean | Whether a shot chart is available for the competition. |
| `timeouts_available` | Boolean | Whether timeout tracking data is available for the competition. |
| `possession_arrow_available` | Boolean | Whether a possession arrow indicator is available for the competition. |
| `on_watch_espn` | Boolean | Whether the game is available to watch on ESPN platforms. |
| `recent` | Boolean | ESPN flag indicating whether the competition is considered recent. |
| `bracket_available` | Boolean | Whether a tournament bracket is available for the competition. |
| `wallclock_available` | Boolean | Whether wall-clock time data is available for the competition. |
| `highlights_available` | Boolean | Whether video highlights are available for the competition. |
| `marquee` | Boolean | ESPN's flag for a marquee game. |
| `competitors` | String | JSON-encoded list of the competing teams, each with its id, uid, home/away designation, order, winner flag, and $ref links to its team, score, linescores, leaders, record, roster and statistics resources. |
| `notes` | String | JSON-encoded list of notes attached to the competition, such as special event headlines. |
| `game_source_id` | Int64 | Numeric identifier of the data source for the game-level data. |
| `game_source_description` | String | Description of the data source for the game-level data (e.g., "basic/manual"). |
| `game_source_state` | String | Coverage level of the game data source (e.g., "basic"). |
| `linescore_source_id` | Int64 | Numeric identifier of the data source that supplies the linescores. |
| `linescore_source_description` | String | Description of the data source that supplies the linescores (e.g., "basic/manual"). |
| `linescore_source_state` | String | Coverage level of the linescore data source (e.g., "basic"). |
| `status_$ref` | String | URL of the ESPN Core API resource with the status (clock, period, completion state) of this competition. |
| `broadcasts_$ref` | String | URL of the ESPN Core API resource listing the broadcasts for this competition. |
| `format_regulation_periods` | Int64 | Number of periods in regulation (e.g., 4). |
| `format_regulation_display_name` | String | Display name for a regulation period unit (e.g., "Quarter"). |
| `format_regulation_slug` | String | Slug for the regulation period unit (e.g., "quarter"). |
| `format_regulation_clock` | Float64 | Length of a regulation period in seconds (e.g., 720.0). |
| `format_overtime_periods` | Int64 | Overtime periods the rules allow. |
| `format_overtime_display_name` | String | Display name for an overtime period unit (e.g., "Quarter"). |
| `format_overtime_slug` | String | Slug for the overtime period unit (e.g., "quarter"). |
| `format_overtime_clock` | Float64 | Length of an overtime period in seconds (e.g., 300.0). |
| `format_sudden_death_periods` | Int64 | Sudden-death periods the rules allow. |
| `format_sudden_death_clock` | Float64 | Length of a sudden-death period in seconds. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_water_polo_game_competition-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_water_polo_game_competition-example}

```python
espn_water_polo_game_competition(league='mens-college-water-polo', event_id='401932700')
```

## espn_water_polo_game_teams

Event competitors.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/events/{event_id}/competitions/{cid}/competitors`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/events/401932700/competitions/401932700/competitors](https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/events/401932700/competitions/401932700/competitors)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `mens-college-water-polo` (required; no default). `mens-college-water-polo` or `womens-college-water-polo`. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_water_polo_game_teams-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API event competitor resource for this team in the event's competition. |
| `id` | Int64 | ESPN team identifier for the competitor, the same id used in the team resource (e.g., 15). |
| `uid` | String | ESPN universal identifier for the competitor team, composed of sport, league and team ids (e.g., "s:40~l:46~t:15"). |
| `type` | String | Kind of competitor entity, e.g. "team". |
| `order` | Int64 | Zero-based display order of the competitor within the event; the home team is typically 0 and the away team 1. |
| `home_away` | String | Whether the competitor is the home or away side in this event ("home" or "away"). |
| `winner` | Boolean | Whether this competitor won the event (true for the winner, false for the loser). |
| `team_$ref` | String | URL of the ESPN Core API team resource for this competitor in the given season. |
| `score_$ref` | String | URL of the ESPN Core API resource holding this competitor's final score for the event. |
| `linescores_$ref` | String | URL of the ESPN Core API resource with this competitor's per-period line scores for the event. |
| `record_$ref` | String | URL of the ESPN Core API resource with this competitor's win-loss record in the event. |
| `curated_rank_current` | Int64 | Place in the poll; 99 means unranked. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_water_polo_game_teams-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_water_polo_game_teams-example}

```python
espn_water_polo_game_teams(league='mens-college-water-polo', event_id='401932700')
```

## espn_water_polo_game_team

Event competitor.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/events/{event_id}/competitions/{cid}/competitors/{team_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/events/401932700/competitions/401932700/competitors/26](https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/events/401932700/competitions/401932700/competitors/26)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `mens-college-water-polo` (required; no default). `mens-college-water-polo` or `womens-college-water-polo`. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `team_id` | `team_id` |  | `Y` |  | team_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_water_polo_game_team-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this event competitor (one team's entry in the game), which the row was loaded from. |
| `id` | Int64 | ESPN identifier of the competitor, which is the team's ID within the event. |
| `uid` | String | ESPN universal identifier string for the competitor, composed of sport, league, event and competitor segments. |
| `type` | String | Kind of competitor entity, e.g. "team" for team sports. |
| `order` | Int64 | Display order of the competitor within the event's competitors list, starting at 0. |
| `home_away` | String | Whether the competitor is the home or the away side in the event (e.g., "home"). |
| `winner` | Boolean | True if this competitor won the event, false otherwise. |
| `team_$ref` | String | URL of the ESPN Core API resource for the team this competitor represents. |
| `score_$ref` | String | URL of the ESPN Core API resource holding this competitor's score for the event. |
| `linescores_$ref` | String | URL of the ESPN Core API resource with this competitor's per-period linescores (points scored in each period) for the event. |
| `record_$ref` | String | URL of the ESPN Core API resource with this competitor's win-loss record entries. |
| `curated_rank_current` | Int64 | Place in the poll; 99 means unranked. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_water_polo_game_team-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_water_polo_game_team-example}

```python
espn_water_polo_game_team(league='mens-college-water-polo', event_id='401932700', team_id='26')
```

## espn_water_polo_game_team_linescores

Event competitor linescores.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/events/{event_id}/competitions/{cid}/competitors/{team_id}/linescores`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/events/401932700/competitions/401932700/competitors/26/linescores](https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/events/401932700/competitions/401932700/competitors/26/linescores)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `mens-college-water-polo` (required; no default). `mens-college-water-polo` or `womens-college-water-polo`. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `team_id` | `team_id` |  | `Y` |  | team_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_water_polo_game_team_linescores-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `period` | Int64 | Period number as ESPN numbers it (quarter, half, inning or period, depending on the sport; later numbers are overtime or extra periods). When ESPN omits it, the item's position in the list (1 = first). |
| `$ref` | String | Core v2 URL of this period's linescore resource. |
| `value` | Float64 | Score the competitor recorded in the period (points, runs or goals, depending on the sport). |
| `display_value` | String | The period's score as ESPN displays it (a string, e.g., "24"). |
| `source_id` | Int64 | ESPN id of the linescore's data source (e.g., 1). |
| `source_description` | String | ESPN's name for the linescore's data source (e.g., "Basic/Manual"). |
| `source_state` | String | How much detail ESPN's source sends ("full" or "basic"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_water_polo_game_team_linescores-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_water_polo_game_team_linescores-example}

```python
espn_water_polo_game_team_linescores(league='mens-college-water-polo', event_id='401932700', team_id='26')
```

## espn_water_polo_game_status

Event status.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/events/{event_id}/competitions/{cid}/status`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/events/401932700/competitions/401932700/status](https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/events/401932700/competitions/401932700/status)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `mens-college-water-polo` (required; no default). `mens-college-water-polo` or `womens-college-water-polo`. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_water_polo_game_status-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API event status resource for this event (the status of one game). |
| `clock` | Float64 | Seconds remaining on the game clock in the current period, as a number (e.g., 0.0 when a period has ended). |
| `display_clock` | String | Game clock formatted for display (e.g., "0.0"). |
| `period` | Int64 | Number of the period the game is in or ended in (e.g., 4 for the fourth quarter). |
| `type_completed` | Boolean | Whether the game has finished (true once the status is final). |
| `type_description` | String | Short description of the event status (e.g., "Final"). |
| `type_detail` | String | Detailed status text shown for the event (e.g., "Final"). |
| `type_id` | Int64 | ESPN numeric identifier of the status type (e.g., 3 for a final game). |
| `type_name` | String | ESPN constant name of the status type (e.g., "STATUS_FINAL"). |
| `type_short_detail` | String | Abbreviated status text for compact display (e.g., "Final"). |
| `type_state` | String | Coarse game state: "pre" for not started, "in" for in progress, "post" for finished (e.g., "post"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_water_polo_game_status-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_water_polo_game_status-example}

```python
espn_water_polo_game_status(league='mens-college-water-polo', event_id='401932700')
```

## espn_water_polo_game_broadcasts

Event broadcasts.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/events/{event_id}/competitions/{cid}/broadcasts`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/events/401932700/competitions/401932700/broadcasts](https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/events/401932700/competitions/401932700/broadcasts)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `mens-college-water-polo` (required; no default). `mens-college-water-polo` or `womens-college-water-polo`. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_water_polo_game_broadcasts-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `channel` | Int64 | ESPN numeric channel identifier for the broadcast outlet carrying the event (e.g., 846). |
| `station` | String | Station or network label the broadcast airs on (e.g., "FanDuel SN WI"). |
| `slug` | String | URL-style slug for this broadcast listing (e.g., "fanduel-sn-wi"). |
| `priority` | Int64 | Display priority of this broadcast among the event's listings; lower numbers rank first (e.g., 1). |
| `lang` | String | Language code of the broadcast (e.g., "en"). |
| `region` | String | Region code where the broadcast is available (e.g., "us"). |
| `type_id` | Int64 | ESPN identifier of the broadcast type (e.g., 1 for television). |
| `type_short_name` | String | Abbreviated name of the broadcast type (e.g., "TV"). |
| `type_long_name` | String | Full name of the broadcast type (e.g., "Television"). |
| `type_slug` | String | URL-style slug for the broadcast type (e.g., "tv"). |
| `market_id` | Int64 | ESPN identifier of the broadcast market (e.g., 2). |
| `market_type` | String | Market the broadcast serves, such as "Home" or "Away" (e.g., "Home"). |
| `media_$ref` | String | URL of the ESPN Core API media resource describing the broadcasting outlet. |
| `media_id` | Int64 | ESPN identifier of the media outlet (e.g., 846). |
| `media_call_letters` | String | Call letters or short station label of the media outlet (e.g., "FanDuel SN WI"). |
| `media_name` | String | Full name of the media outlet (e.g., "FanDuel Sports Network Wisconsin"). |
| `media_short_name` | String | Abbreviated name of the media outlet (e.g., "FanDuel SN WI"). |
| `media_slug` | String | URL-style slug for the media outlet (e.g., "fanduel-sports-network-wisconsin"). |
| `media_logos` | String | JSON-encoded list of logo image nodes for the media outlet, each with href, alt, width, height, rel and lastUpdated. |
| `media_group_id` | Int64 | ESPN id of the media group that owns the broadcaster. |
| `media_group_name` | String | Media group (e.g. "Disney"). |
| `media_group_slug` | String | URL slug of the media group. |
| `competition_$ref` | String | URL of the ESPN Core API competition resource for the event these broadcasts belong to. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_water_polo_game_broadcasts-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_water_polo_game_broadcasts-example}

```python
espn_water_polo_game_broadcasts(league='mens-college-water-polo', event_id='401932700')
```

## espn_water_polo_teams_core

Teams core.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/teams`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/teams?limit=1000&page=1](https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/teams?limit=1000&page=1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `mens-college-water-polo` (required; no default). `mens-college-water-polo` or `womens-college-water-polo`. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |
| `page` | `page` |  |  | `Y` | page query parameter. |

### Returns {#espn_water_polo_teams_core-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | Core v2 URL of one team in the league (.../teams/{team_id}); one row per team on the requested page. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_water_polo_teams_core-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_water_polo_teams_core-example}

```python
espn_water_polo_teams_core(league='mens-college-water-polo')
```

## espn_water_polo_team_core

Team core.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/teams/{team_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/teams/26](https://sports.core.api.espn.com/v2/sports/water-polo/leagues/mens-college-water-polo/teams/26)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `mens-college-water-polo` (required; no default). `mens-college-water-polo` or `womens-college-water-polo`. |
| `team_id` | `team_id` |  | `Y` |  | team_id path parameter. |

### Returns {#espn_water_polo_team_core-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this team in the given season (the team record itself). |
| `id` | Int64 | ESPN numeric team identifier (e.g., 4). |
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
| `alternate_ids_sdr` | String | Id of the team or game in ESPN's older SDR system. |
| `record_$ref` | String | URL of the ESPN Core API resource for the team's win-loss records for the season. |
| `events_$ref` | String | URL of the ESPN Core API resource listing the team's events (games) for the season. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_water_polo_team_core-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_water_polo_team_core-example}

```python
espn_water_polo_team_core(league='mens-college-water-polo', team_id='26')
```

### See Also {#espn_water_polo_team_core-see-also}

- [`espn_water_polo_team`](site.md#espn_water_polo_team) — the same team from Site v2.
