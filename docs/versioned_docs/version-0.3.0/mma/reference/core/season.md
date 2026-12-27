---
title: "MMA — ESPN core API (v2) — Season"
sidebar_label: "Season"
sidebar_position: 4
description: "MMA — ESPN core API (v2) — Season — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# MMA — ESPN core API (v2) — Season

## espn_mma_season_pointer

Season pointer.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/season`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/season](https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/season)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `ufc` (required; no default). `ufc` or `pfl`, or another promotion of https://sports.core.api.espn.com/v2/sports/mma/leagues (48 on 2026-12-22). |

### Returns {#espn_mma_season_pointer-returns}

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

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_mma_season_pointer-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_mma_season_pointer-example}

```python
espn_mma_season_pointer(league='ufc')
```

## espn_mma_season_info

Season info.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/seasons/{season}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/seasons/2026](https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/seasons/2026)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `ufc` (required; no default). `ufc` or `pfl`, or another promotion of https://sports.core.api.espn.com/v2/sports/mma/leagues (48 on 2026-12-22). |
| `season` | `season` |  | `Y` |  | Season (YYYY). |

### Returns {#espn_mma_season_info-returns}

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

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_mma_season_info-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_mma_season_info-example}

```python
espn_mma_season_info(league='ufc', season=2026)
```

## espn_mma_season_types

Season types.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/seasons/{season}/types`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/seasons/2026/types](https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/seasons/2026/types)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `ufc` (required; no default). `ufc` or `pfl`, or another promotion of https://sports.core.api.espn.com/v2/sports/mma/leagues (48 on 2026-12-22). |
| `season` | `season` |  | `Y` |  | Season (YYYY). |

### Returns {#espn_mma_season_types-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API season-type resource for the season (e.g., preseason, regular season, postseason), as listed in the collection's items array. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_mma_season_types-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_mma_season_types-example}

```python
espn_mma_season_types(league='ufc', season=2026)
```

## espn_mma_season_type

Season type.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/seasons/{season}/types/{season_type}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/seasons/2026/types/2](https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/seasons/2026/types/2)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `ufc` (required; no default). `ufc` or `pfl`, or another promotion of https://sports.core.api.espn.com/v2/sports/mma/leagues (48 on 2026-12-22). |
| `season` | `season` |  | `Y` |  | Season (YYYY). |
| `season_type` | `season_type` |  | `Y` |  | Season phase; MMA has one, 2. |

### Returns {#espn_mma_season_type-returns}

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

### Raises {#espn_mma_season_type-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_mma_season_type-example}

```python
espn_mma_season_type(league='ufc', season=2026, season_type=2)
```

## espn_mma_season_players

Season athletes.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/seasons/{season}/athletes`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/seasons/2026/athletes?limit=100&page=1](https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/seasons/2026/athletes?limit=100&page=1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `ufc` (required; no default). `ufc` or `pfl`, or another promotion of https://sports.core.api.espn.com/v2/sports/mma/leagues (48 on 2026-12-22). |
| `season` | `season` |  | `Y` |  | Season (YYYY). |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |
| `page` | `page` |  |  | `Y` | page query parameter. |

### Returns {#espn_mma_season_players-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API athlete resource for this season (e.g., an NBA athlete record under a given season), which links to that athlete's full season-scoped detail. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_mma_season_players-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_mma_season_players-example}

```python
espn_mma_season_players(league='ufc', season=2026)
```

## espn_mma_season_player_eventlog

The matches, bouts or races one athlete was entered in during one season.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/seasons/{season}/athletes/{athlete_id}/eventlog`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/seasons/2026/athletes/4049391/eventlog](https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/seasons/2026/athletes/4049391/eventlog)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `ufc` (required; no default). `ufc` or `pfl`, or another promotion of https://sports.core.api.espn.com/v2/sports/mma/leagues (48 on 2026-12-22). |
| `season` | `season` |  | `Y` |  | Season (YYYY). |
| `athlete_id` | `athlete_id` |  | `Y` |  | ESPN fighter id. |

### Returns {#espn_mma_season_player_eventlog-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season of the log, when the payload names it. |
| `event_id` | Int64 | ESPN event id of the card. |
| `competition_id` | Int64 | ESPN competition id of the bout; the wrappers' cid argument. |
| `team_id` | Int64 | Always null: MMA has no teams. |
| `played` | Boolean | True when ESPN records the fighter as having fought. |
| `event_ref` | String | URL of the ESPN Core API card. |
| `competition_ref` | String | URL of the ESPN Core API bout. |
| `statistics_ref` | String | URL of the ESPN Core API fighter's statistics in the bout. |
| `count` | Int64 | Rows ESPN holds for the request across every page, the same on every row. |
| `page_count` | Int64 | Pages the rows span at the requested limit, the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_mma_season_player_eventlog-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_mma_season_player_eventlog-example}

```python
espn_mma_season_player_eventlog(league='ufc', season=2026, athlete_id='4049391')
```
