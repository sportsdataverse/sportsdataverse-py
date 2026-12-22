---
title: "Tennis — ESPN core API (v2) — Season"
sidebar_label: "Season"
sidebar_position: 3
description: "Tennis — ESPN core API (v2) — Season — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Tennis — ESPN core API (v2) — Season

## espn_tennis_season_pointer

Season pointer.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/season`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/season](https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/season)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `atp` (required; no default). `atp` (men) or `wta` (women): the two https://sports.core.api.espn.com/v2/sports/tennis/leagues lists. A combined tournament returns both tours' draws under either. |

### Returns {#espn_tennis_season_pointer-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API season resource for this league season (e.g., the NBA 2027 season), which this pointer row links to. |
| `display_name` | String | Display label for the season, typically spanning two calendar years (e.g., "2026-27"). |
| `end_date` | String | ISO 8601 UTC timestamp for the end of the season, including the postseason (e.g., "2027-06-26T06:59Z"). |
| `start_date` | String | ISO 8601 UTC timestamp for the start of the season (e.g., "2026-09-30T07:00Z"). |
| `year` | Int64 | Year ESPN uses to label the season. For a season that crosses calendar years, basketball and hockey leagues use the year it ends (2027 for 2026-27); American football and soccer use the year it starts. |
| `athletes_$ref` | String | URL of the ESPN Core API resource listing the athletes for this season. |
| `coaches_$ref` | String | URL of the ESPN Core API resource listing the coaches for this season. |
| `futures_$ref` | String | URL of the ESPN Core API resource with the futures (betting futures markets) for this season. |
| `power_index_leaders_$ref` | String | URL of the ESPN Core API resource listing the power index leaders for this season. |
| `power_indexes_$ref` | String | URL of the ESPN Core API resource listing the power index entries for this season. |
| `rankings_$ref` | String | URL of the ESPN Core API resource listing the rankings for this season. |
| `type_$ref` | String | URL of the ESPN Core API season-type resource for the current season type (e.g., preseason, regular season). |
| `type_abbreviation` | String | Short abbreviation of the current season type (e.g., "pre"). |
| `type_corrections_$ref` | String | URL of the ESPN Core API resource with corrections for the current season type. |
| `type_end_date` | String | ISO 8601 UTC timestamp for the end of the current season type (e.g., "2026-10-20T06:59Z"). |
| `type_groups_$ref` | String | URL of the ESPN Core API resource listing the groups (e.g., conferences or divisions) for the current season type. |
| `type_has_groups` | Boolean | Whether the current season type is organized into groups such as conferences or divisions. |
| `type_has_legs` | Boolean | Whether the current season type is played in legs (e.g., two-leg ties). |
| `type_has_standings` | Boolean | Whether standings are tracked for the current season type. |
| `type_id` | Int64 | ESPN identifier of the current season type (e.g., 1 for preseason). |
| `type_name` | String | Full name of the current season type (e.g., "Preseason"). |
| `type_slug` | String | URL-friendly slug of the current season type (e.g., "preseason"). |
| `type_start_date` | String | ISO 8601 UTC timestamp for the start of the current season type (e.g., "2026-09-30T07:00Z"). |
| `type_type` | Int64 | Numeric code of the current season type (e.g., 1 for preseason). |
| `type_weeks_$ref` | String | URL of the ESPN Core API resource listing the weeks within the current season type. |
| `type_year` | Int64 | Season year the current season type belongs to (e.g., 2027). |
| `types_$ref` | String | URL of the ESPN Core API resource listing all season types for this season. |
| `types_count` | Int64 | Total number of season types available for the season (e.g., 5). |
| `types_items` | String | JSON-encoded list of season-type objects for the season, each with id, name, abbreviation, start and end dates, standings/groups flags, and links to weeks, groups and corrections. |
| `types_page_count` | Int64 | Total number of pages in the paginated season-types listing. |
| `types_page_index` | Int64 | Index of the current page in the paginated season-types listing, starting at 1. |
| `types_page_size` | Int64 | Maximum number of season types returned per page in the listing. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_tennis_season_pointer-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_tennis_season_pointer-example}

```python
espn_tennis_season_pointer(league='atp')
```

## espn_tennis_season_info

Season info.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/seasons/{season}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/seasons/2026](https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/seasons/2026)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `atp` (required; no default). `atp` (men) or `wta` (women): the two https://sports.core.api.espn.com/v2/sports/tennis/leagues lists. A combined tournament returns both tours' draws under either. |
| `season` | `season` |  | `Y` |  | season path parameter. |

### Returns {#espn_tennis_season_info-returns}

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
| `athletes_$ref` | String | URL of the ESPN Core API list of the season's players. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_tennis_season_info-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_tennis_season_info-example}

```python
espn_tennis_season_info(league='atp', season=2026)
```

## espn_tennis_season_types

Season types.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/seasons/{season}/types`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/seasons/2026/types](https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/seasons/2026/types)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `atp` (required; no default). `atp` (men) or `wta` (women): the two https://sports.core.api.espn.com/v2/sports/tennis/leagues lists. A combined tournament returns both tours' draws under either. |
| `season` | `season` |  | `Y` |  | season path parameter. |

### Returns {#espn_tennis_season_types-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API season-type resource for the season (e.g., preseason, regular season, postseason), as listed in the collection's items array. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_tennis_season_types-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_tennis_season_types-example}

```python
espn_tennis_season_types(league='atp', season=2026)
```

## espn_tennis_season_type

Season type.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/seasons/{season}/types/{season_type}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/seasons/2026/types/2](https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/seasons/2026/types/2)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `atp` (required; no default). `atp` (men) or `wta` (women): the two https://sports.core.api.espn.com/v2/sports/tennis/leagues lists. A combined tournament returns both tours' draws under either. |
| `season` | `season` |  | `Y` |  | season path parameter. |
| `season_type` | `season_type` |  | `Y` |  | season_type path parameter. |

### Returns {#espn_tennis_season_type-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API season-type resource this row describes (a season-type node under a league season, e.g., regular season or postseason). |
| `abbreviation` | String | Short label for the season type (e.g., "reg" for the regular season). |
| `end_date` | String | ISO 8601 timestamp for when the season type ends (e.g., "2025-01-06T07:59Z"). |
| `has_groups` | Boolean | Whether the season type is divided into groups such as conferences and divisions. |
| `has_legs` | Boolean | Whether the season type is played in multiple legs, as in two-leg ties; usually false for leagues that play single games. |
| `has_standings` | Boolean | Whether ESPN publishes standings for this season type. |
| `id` | Int64 | ESPN identifier of the season type, as a string-like integer (e.g., 2 for the regular season). |
| `name` | String | Full display name of the season type (e.g., "Regular Season"). |
| `slug` | String | URL-friendly lowercase identifier for the season type (e.g., "regular-season"). |
| `start_date` | String | ISO 8601 timestamp for when the season type begins (e.g., "2024-09-05T07:00Z"). |
| `type` | Int64 | Numeric code of the season type within the season (1 preseason, 2 regular season, 3 postseason, 4 offseason). |
| `year` | Int64 | Calendar year of the season that this season type belongs to (e.g., 2024). |
| `corrections_$ref` | String | URL of the ESPN Core API resource listing stat corrections for this season type. |
| `groups_$ref` | String | URL of the ESPN Core API resource listing the groups (conferences and divisions) for this season type. |
| `leaders_$ref` | String | URL of the ESPN Core API resource listing statistical leaders for this season type. |
| `weeks_$ref` | String | URL of the ESPN Core API resource listing the weeks that make up this season type. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_tennis_season_type-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_tennis_season_type-example}

```python
espn_tennis_season_type(league='atp', season=2026, season_type=2)
```

## espn_tennis_season_players

Season athletes.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/seasons/{season}/athletes`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/seasons/2026/athletes?limit=100&page=1](https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/seasons/2026/athletes?limit=100&page=1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `atp` (required; no default). `atp` (men) or `wta` (women): the two https://sports.core.api.espn.com/v2/sports/tennis/leagues lists. A combined tournament returns both tours' draws under either. |
| `season` | `season` |  | `Y` |  | season path parameter. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |
| `page` | `page` |  |  | `Y` | page query parameter. |

### Returns {#espn_tennis_season_players-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API athlete resource for this season (e.g., an NBA athlete record under a given season), which links to that athlete's full season-scoped detail. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_tennis_season_players-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_tennis_season_players-example}

```python
espn_tennis_season_players(league='atp', season=2026)
```

## espn_tennis_season_week_rankings

Season week rankings.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/seasons/{season}/types/{season_type}/weeks/{week}/rankings`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/seasons/2026/types/2/weeks/51/rankings](https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/seasons/2026/types/2/weeks/51/rankings)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `atp` (required; no default). `atp` (men) or `wta` (women): the two https://sports.core.api.espn.com/v2/sports/tennis/leagues lists. A combined tournament returns both tours' draws under either. |
| `season` | `season` |  | `Y` |  | season path parameter. |
| `season_type` | `season_type` |  | `Y` |  | season_type path parameter. |
| `week` | `week` |  | `Y` |  | week path parameter. |

### Returns {#espn_tennis_season_week_rankings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for a ranking poll in the season-week rankings collection (e.g., the AP Top 25 for that week), which the row links to. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_tennis_season_week_rankings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_tennis_season_week_rankings-example}

```python
espn_tennis_season_week_rankings(league='atp', season=2026, season_type=2, week=51)
```

## espn_tennis_season_week_ranking

The tour ranking of one season week, back to at least 2015.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/seasons/{season}/types/{season_type}/weeks/{week}/rankings/{ranking_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/seasons/2026/types/2/weeks/51/rankings/1](https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/seasons/2026/types/2/weeks/51/rankings/1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `atp` (required; no default). `atp` (men) or `wta` (women): the two https://sports.core.api.espn.com/v2/sports/tennis/leagues lists. A combined tournament returns both tours' draws under either. |
| `season` | `season` |  | `Y` |  | Season (YYYY). |
| `season_type` | `season_type` |  | `Y` |  | Season phase; tennis has one, 2. |
| `week` | `week` |  | `Y` |  | Week of the season, from 1. A week with no new list is a 404. |
| `ranking_id` | `ranking_id` |  | `Y` |  | ESPN ranking id: 1 for ``atp``, 2 for ``wta``. |

### Returns {#espn_tennis_season_week_ranking-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season of the ranking. |
| `week` | Int64 | Week of the season the ranking belongs to. |
| `ranking_id` | Int64 | ESPN ranking id: 1 for the ATP singles ranking, 2 for the WTA one. |
| `ranking_name` | String | Ranking name ("ATP" or "WTA"). |
| `last_updated` | String | When ESPN last updated the ranking as ESPN sends it (ISO 8601, UTC). |
| `rank` | Int64 | Place in the ranking, 1 the best. |
| `previous_rank` | Int64 | Place in the ranking before this update. |
| `points` | Float64 | Ranking points. |
| `trend` | String | Places gained or lost since the last update, as ESPN writes it (e.g. "+2"); "-" for no change. |
| `player_id` | Int64 | ESPN athlete id of the ranked player. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_tennis_season_week_ranking-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_tennis_season_week_ranking-example}

```python
espn_tennis_season_week_ranking(league='atp', season=2026, season_type=2, week=51, ranking_id=1)
```

## espn_tennis_season_player

Season athlete.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/seasons/{season}/athletes/{athlete_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/seasons/2026/athletes/9250](https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/seasons/2026/athletes/9250)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `atp` (required; no default). `atp` (men) or `wta` (women): the two https://sports.core.api.espn.com/v2/sports/tennis/leagues lists. A combined tournament returns both tours' draws under either. |
| `season` | `season` |  | `Y` |  | Season (YYYY). |
| `athlete_id` | `athlete_id` |  | `Y` |  | ESPN athlete id, e.g. from the rankings. |

### Returns {#espn_tennis_season_player-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this athlete (the athlete record in the league's athletes collection). |
| `id` | Int64 | ESPN numeric athlete identifier (e.g., 4239). |
| `uid` | String | ESPN universal identifier string encoding sport, league and athlete ids (e.g., "s:40~l:46~a:4239"). |
| `type` | String | Sport type of the athlete record (e.g., "basketball"). |
| `guid` | String | ESPN globally unique identifier (UUID string) for the athlete. |
| `first_name` | String | Athlete's given name (e.g., "Evan"). |
| `last_name` | String | Athlete's family name (e.g., "Turner"). |
| `full_name` | String | Athlete's complete name, first and last (e.g., "Evan Turner"). |
| `display_name` | String | Athlete's full name as shown on ESPN (e.g., "Evan Turner"). |
| `short_name` | String | Abbreviated athlete name, first initial plus last name (e.g., "E. Turner"). |
| `weight` | Float64 | Athlete's weight in pounds (e.g., 220.0). |
| `display_weight` | String | Weight formatted for display in pounds (e.g., "220 lbs"). |
| `height` | Float64 | Athlete's height in inches (e.g., 78.0). |
| `display_height` | String | Height formatted for display in feet and inches (e.g., 6' 6"). |
| `age` | Int64 | Athlete's age in years as of the payload's capture date. |
| `date_of_birth` | String | Athlete's birth date and time as an ISO 8601 UTC timestamp (e.g., "1988-10-27T07:00Z"). |
| `debut_year` | Int64 | Four-digit year of the athlete's professional debut season in the league (e.g., 2010). |
| `links` | String | JSON-encoded list of ESPN web link nodes for the athlete (e.g., the player card), each with href, rel, text, language and premium/external flags. |
| `slug` | String | URL-friendly lowercase hyphenated athlete name used in ESPN links (e.g., "evan-turner"). |
| `linked` | Boolean | Whether the athlete record is linked to related ESPN entities or pages (true/false). |
| `active` | Boolean | Whether the athlete is currently active on a roster (true) or not (false). |
| `birth_place_summary` | String | Place of birth, as city and country. |
| `citizenship_country_$ref` | String | URL of the ESPN Core API resource for the player's country. |
| `citizenship_country_id` | Int64 | ESPN id of the player's country. |
| `citizenship_country_slug` | String | ESPN slug of the player's country. |
| `citizenship_country_alternate_id` | Int64 | ESPN's alternate id for the player's country. |
| `citizenship_country_name` | String | Name of the player's country. |
| `citizenship_country_abbreviation` | String | Country code of the player's country (e.g. "USA"). |
| `citizenship_country_flag_href` | String | URL of the country's flag image. |
| `citizenship_country_flag_alt` | String | Alt text of the country's flag image. |
| `citizenship_country_flag_rel` | String | Relation tags of the country's flag image (list, stringified). |
| `citizenship_country_athletes_$ref` | String | URL of the ESPN Core API list of the country's players. |
| `hand_type` | String | Uppercase code for the athlete's dominant hand (e.g., "LEFT"). |
| `hand_abbreviation` | String | Abbreviation of the athlete's dominant hand (e.g., "L" or "R"). |
| `hand_display_value` | String | Display label for the athlete's dominant hand (e.g., "Left"). |
| `flag_href` | String | URL of the flag image ESPN shows for the player. |
| `flag_alt` | String | Alt text of the flag ESPN shows for the player. |
| `flag_rel` | String | Relation tags of the player's flag image (list, stringified). |
| `statistics_$ref` | String | URL of the ESPN Core API statistics resource for this athlete. |
| `experience_years` | Int64 | Number of professional seasons of experience the athlete has accumulated (e.g., 10). |
| `event_log_$ref` | String | URL of the ESPN Core API event log of the player (espn_tennis_season_player_eventlog). |
| `status_id` | Int64 | ESPN numeric identifier of the athlete's roster status (e.g., 2). |
| `status_name` | String | Name of the athlete's roster status (e.g., "Inactive"). |
| `status_type` | String | Lowercase code for the athlete's roster status type (e.g., "inactive"). |
| `status_abbreviation` | String | Short label for the athlete's roster status (e.g., "Inactive"). |
| `competitions_$ref` | String | URL of the ESPN Core API list of the player's matches. |
| `ranks_$ref` | String | URL of the ESPN Core API list of the player's rankings. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_tennis_season_player-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_tennis_season_player-example}

```python
espn_tennis_season_player(league='atp', season=2026, athlete_id='9250')
```

## espn_tennis_season_player_eventlog

The matches one player was entered in during one season.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/seasons/{season}/athletes/{athlete_id}/eventlog`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/seasons/2026/athletes/9250/eventlog](https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/seasons/2026/athletes/9250/eventlog)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `atp` (required; no default). `atp` (men) or `wta` (women): the two https://sports.core.api.espn.com/v2/sports/tennis/leagues lists. A combined tournament returns both tours' draws under either. |
| `season` | `season` |  | `Y` |  | Season (YYYY). |
| `athlete_id` | `athlete_id` |  | `Y` |  | ESPN athlete id, e.g. from the rankings. |

### Returns {#espn_tennis_season_player_eventlog-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season of the log, read from the payload's link. |
| `event_id` | String | ESPN event id, the tournament in one season, as text: "<tournament id>-<season>" (e.g. "189-2026"). |
| `tournament_id` | Int64 | ESPN tournament id, the same every season (e.g. 189, the US Open); the number event_id starts with. |
| `match_id` | Int64 | ESPN competition id of the match; the wrappers' cid argument. |
| `competitor_id` | String | ESPN competitor id as text, the wrappers' team_id argument: the player's id, or both ids joined for a doubles pair ("1627-2695"). |
| `player_id` | Int64 | ESPN athlete id of the player the log belongs to. |
| `partner_id` | Int64 | ESPN athlete id of the doubles partner; null for a singles match. |
| `played` | Boolean | True when ESPN records the player as having played the match. |
| `count` | Int64 | Matches in the log across every page, the same on every row; ESPN sends 25 a page. |
| `page_count` | Int64 | Pages the log spans, the same on every row; above 1 means rows are missing from this frame (pass params={'page': 2}). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_tennis_season_player_eventlog-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_tennis_season_player_eventlog-example}

```python
espn_tennis_season_player_eventlog(league='atp', season=2026, athlete_id='9250')
```

## espn_tennis_season_player_statistics

One player's season totals (singles won and lost, titles, prize money).

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/seasons/{season}/types/{season_type}/athletes/{athlete_id}/statistics`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/seasons/2026/types/2/athletes/9250/statistics](https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/seasons/2026/types/2/athletes/9250/statistics)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `atp` (required; no default). `atp` (men) or `wta` (women): the two https://sports.core.api.espn.com/v2/sports/tennis/leagues lists. A combined tournament returns both tours' draws under either. |
| `season` | `season` |  | `Y` |  | Season (YYYY). |
| `season_type` | `season_type` |  | `Y` |  | Season phase; tennis has one, 2. |
| `athlete_id` | `athlete_id` |  | `Y` |  | ESPN athlete id, e.g. from the rankings. |

### Returns {#espn_tennis_season_player_statistics-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `athlete_id` | Int64 | ESPN athlete id, read from the payload's athlete link; the same on every row. |
| `split_name` | String | Name of the stat split (Core v2 answers one, "All Splits"). |
| `category_name` | String | ESPN stat category of the row (e.g., "defensive", "general", "offensive"). |
| `stat_name` | String | ESPN stat key in camelCase (e.g., "blocks", "defensiveRebounds"). |
| `stat_abbreviation` | String | Short label of the stat (e.g., "BLK"). |
| `stat_value` | Float64 | Numeric value of the athlete's stat; without a stat_type, a career total (or per-game rate, for the per-game stats). Null where ESPN sends no number (NHL rpi comes as value null with displayValue "0"), and for any non-number value. |
| `stat_display_value` | String | The value as ESPN displays it (a string, e.g., "249"). |
| `stat_description` | String | ESPN's one-sentence definition of the stat. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_tennis_season_player_statistics-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_tennis_season_player_statistics-example}

```python
espn_tennis_season_player_statistics(league='atp', season=2026, season_type=2, athlete_id='9250')
```
