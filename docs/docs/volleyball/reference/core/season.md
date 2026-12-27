---
title: "Volleyball — ESPN core API (v2) — Season"
sidebar_label: "Season"
sidebar_position: 2
description: "Volleyball — ESPN core API (v2) — Season — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Volleyball — ESPN core API (v2) — Season

## espn_volleyball_season_pointer

Season pointer.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/season`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/season](https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/season)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `womens-college-volleyball` (required; no default). `womens-college-volleyball` or `mens-college-volleyball`. https://sports.core.api.espn.com/v2/sports/volleyball/leagues also lists four leagues outside college. |

### Returns {#espn_volleyball_season_pointer-returns}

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
| `type_groups_$ref` | String | URL of the ESPN Core API resource listing the groups (e.g., conferences or divisions) for the current season type. |
| `type_weeks_$ref` | String | URL of the ESPN Core API resource listing the weeks within the current season type. |
| `type_slug` | String | URL-friendly slug of the current season type (e.g., "preseason"). |
| `types_$ref` | String | URL of the ESPN Core API resource listing all season types for this season. |
| `types_count` | Int64 | Total number of season types available for the season (e.g., 5). |
| `types_page_index` | Int64 | Index of the current page in the paginated season-types listing, starting at 1. |
| `types_page_size` | Int64 | Maximum number of season types returned per page in the listing. |
| `types_page_count` | Int64 | Total number of pages in the paginated season-types listing. |
| `types_items` | String | JSON-encoded list of season-type objects for the season, each with id, name, abbreviation, start and end dates, standings/groups flags, and links to weeks, groups and corrections. |
| `rankings_$ref` | String | URL of the ESPN Core API resource listing the rankings for this season. |
| `type_week_$ref` | String | URL of the ESPN Core API current week. |
| `type_week_number` | Int64 | Number of the current week or round. |
| `type_week_start_date` | String | Start of the week as ESPN sends it (ISO 8601, UTC). |
| `type_week_end_date` | String | End of the week as ESPN sends it (ISO 8601, UTC). |
| `type_week_text` | String | Name of the week (e.g. "Week 1", "Grand Final"). |
| `type_week_rankings_$ref` | String | URL of the ESPN Core API week's rankings. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_volleyball_season_pointer-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_volleyball_season_pointer-example}

```python
espn_volleyball_season_pointer(league='womens-college-volleyball')
```

## espn_volleyball_season_info

Season info.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/seasons/{season}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/seasons/2026](https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/seasons/2026)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `womens-college-volleyball` (required; no default). `womens-college-volleyball` or `mens-college-volleyball`. https://sports.core.api.espn.com/v2/sports/volleyball/leagues also lists four leagues outside college. |
| `season` | `season` |  | `Y` |  | season path parameter. |

### Returns {#espn_volleyball_season_info-returns}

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
| `type_groups_$ref` | String | URL of the ESPN Core API resource listing the groups (e.g., conferences) for the current season type. |
| `type_weeks_$ref` | String | URL of the ESPN Core API resource listing the weeks of the current season type. |
| `type_slug` | String | URL-friendly slug for the current season type (e.g., "regular-season"). |
| `types_$ref` | String | URL of the ESPN Core API resource listing all season types (preseason, regular season, etc.) for this season. |
| `types_count` | Int64 | Total number of season types available for this season (e.g., 5). |
| `types_page_index` | Int64 | One-based index of the current page in the season types listing. |
| `types_page_size` | Int64 | Maximum number of season types returned per page. |
| `types_page_count` | Int64 | Total number of pages in the paginated season types listing. |
| `types_items` | String | JSON-encoded list of the season types for this season, each with id, name, abbreviation, start and end dates, and links to its related resources. |
| `rankings_$ref` | String | URL of the ESPN Core API resource with rankings for this season. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_volleyball_season_info-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_volleyball_season_info-example}

```python
espn_volleyball_season_info(league='womens-college-volleyball', season=2026)
```

## espn_volleyball_season_types

Season types.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/seasons/{season}/types`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/seasons/2026/types](https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/seasons/2026/types)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `womens-college-volleyball` (required; no default). `womens-college-volleyball` or `mens-college-volleyball`. https://sports.core.api.espn.com/v2/sports/volleyball/leagues also lists four leagues outside college. |
| `season` | `season` |  | `Y` |  | season path parameter. |

### Returns {#espn_volleyball_season_types-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API season-type resource for the season (e.g., preseason, regular season, postseason), as listed in the collection's items array. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_volleyball_season_types-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_volleyball_season_types-example}

```python
espn_volleyball_season_types(league='womens-college-volleyball', season=2026)
```

## espn_volleyball_season_type

Season type.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/seasons/{season}/types/{season_type}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/seasons/2026/types/2](https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/seasons/2026/types/2)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `womens-college-volleyball` (required; no default). `womens-college-volleyball` or `mens-college-volleyball`. https://sports.core.api.espn.com/v2/sports/volleyball/leagues also lists four leagues outside college. |
| `season` | `season` |  | `Y` |  | season path parameter. |
| `season_type` | `season_type` |  | `Y` |  | season_type path parameter. |

### Returns {#espn_volleyball_season_type-returns}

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
| `groups_$ref` | String | URL of the ESPN Core API resource listing the groups (conferences and divisions) for this season type. |
| `weeks_$ref` | String | URL of the ESPN Core API resource listing the weeks that make up this season type. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_volleyball_season_type-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_volleyball_season_type-example}

```python
espn_volleyball_season_type(league='womens-college-volleyball', season=2026, season_type=2)
```

## espn_volleyball_season_group

Season group.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/seasons/{season}/types/{season_type}/groups/{group_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/seasons/2026/types/2/groups/90](https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/seasons/2026/types/2/groups/90)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `womens-college-volleyball` (required; no default). `womens-college-volleyball` or `mens-college-volleyball`. https://sports.core.api.espn.com/v2/sports/volleyball/leagues also lists four leagues outside college. |
| `season` | `season` |  | `Y` |  | season path parameter. |
| `season_type` | `season_type` |  | `Y` |  | season_type path parameter. |
| `group_id` | `group_id` |  | `Y` |  | group_id path parameter. |

### Returns {#espn_volleyball_season_group-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API season group resource for this group (e.g., the college football FBS group) within a season. |
| `uid` | String | ESPN universal identifier of the group, composed of sport, league, and group parts (e.g., "s:20~l:23~g:80"). |
| `id` | Int64 | ESPN numeric identifier of the season group (e.g., 80 for FBS). |
| `name` | String | Full display name of the season group (e.g., "FBS"). |
| `abbreviation` | String | Group abbreviation. |
| `short_name` | String | Abbreviated display name of the season group (e.g., "FBS"). |
| `midsize_name` | String | Mid-length display name of the group (e.g., "FBS"). |
| `is_conference` | Boolean | Whether the group is a conference (true) or a higher-level grouping such as a division or subdivision (false). |
| `slug` | String | URL-friendly lowercase identifier of the group (e.g., "fbs"). |
| `season_$ref` | String | URL of the ESPN Core API season resource this group belongs to. |
| `children_$ref` | String | URL of the ESPN Core API resource listing the child groups (such as conferences) nested under this season group. |
| `parent_$ref` | String | URL of the ESPN Core API resource for the parent group that contains this season group. |
| `standings_$ref` | String | URL of the ESPN Core API standings resource for this season group. |
| `teams_$ref` | String | URL of the ESPN Core API resource listing the teams in this season group. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_volleyball_season_group-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_volleyball_season_group-example}

```python
espn_volleyball_season_group(league='womens-college-volleyball', season=2026, season_type=2, group_id=90)
```

## espn_volleyball_season_groups

Season groups.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/seasons/{season}/types/{season_type}/groups`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/seasons/2026/types/2/groups](https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/seasons/2026/types/2/groups)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `womens-college-volleyball` (required; no default). `womens-college-volleyball` or `mens-college-volleyball`. https://sports.core.api.espn.com/v2/sports/volleyball/leagues also lists four leagues outside college. |
| `season` | `season` |  | `Y` |  | season path parameter. |
| `season_type` | `season_type` |  | `Y` |  | season_type path parameter. |

### Returns {#espn_volleyball_season_groups-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for a season group (e.g., a conference or division) within the season, as listed in the collection's items. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_volleyball_season_groups-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_volleyball_season_groups-example}

```python
espn_volleyball_season_groups(league='womens-college-volleyball', season=2026, season_type=2)
```

## espn_volleyball_season_group_teams

Season group teams.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/seasons/{season}/types/{season_type}/groups/{group_id}/teams`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/seasons/2026/types/2/groups/90/teams?limit=500](https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/seasons/2026/types/2/groups/90/teams?limit=500)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `womens-college-volleyball` (required; no default). `womens-college-volleyball` or `mens-college-volleyball`. https://sports.core.api.espn.com/v2/sports/volleyball/leagues also lists four leagues outside college. |
| `season` | `season` |  | `Y` |  | season path parameter. |
| `season_type` | `season_type` |  | `Y` |  | season_type path parameter. |
| `group_id` | `group_id` |  | `Y` |  | group_id path parameter. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_volleyball_season_group_teams-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API team resource for each team in the season group, which can be fetched for the full team record. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_volleyball_season_group_teams-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_volleyball_season_group_teams-example}

```python
espn_volleyball_season_group_teams(league='womens-college-volleyball', season=2026, season_type=2, group_id=90)
```

## espn_volleyball_season_group_children

Season group children.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/seasons/{season}/types/{season_type}/groups/{group_id}/children`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/seasons/2026/types/2/groups/90/children?limit=500](https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/seasons/2026/types/2/groups/90/children?limit=500)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `womens-college-volleyball` (required; no default). `womens-college-volleyball` or `mens-college-volleyball`. https://sports.core.api.espn.com/v2/sports/volleyball/leagues also lists four leagues outside college. |
| `season` | `season` |  | `Y` |  | season path parameter. |
| `season_type` | `season_type` |  | `Y` |  | season_type path parameter. |
| `group_id` | `group_id` |  | `Y` |  | group_id path parameter. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_volleyball_season_group_children-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API season group resource (a child group of the parent season group, such as a conference or division within a season) that this row links to. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_volleyball_season_group_children-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_volleyball_season_group_children-example}

```python
espn_volleyball_season_group_children(league='womens-college-volleyball', season=2026, season_type=2, group_id=90)
```

## espn_volleyball_season_weeks

Season weeks.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/seasons/{season}/types/{season_type}/weeks`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/seasons/2026/types/2/weeks](https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/seasons/2026/types/2/weeks)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `womens-college-volleyball` (required; no default). `womens-college-volleyball` or `mens-college-volleyball`. https://sports.core.api.espn.com/v2/sports/volleyball/leagues also lists four leagues outside college. |
| `season` | `season` |  | `Y` |  | season path parameter. |
| `season_type` | `season_type` |  | `Y` |  | season_type path parameter. |

### Returns {#espn_volleyball_season_weeks-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API season-week resource for this row, i.e. one week (or phase window) within a season, e.g. "http://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/seasons/2024/types/2/weeks/1". |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_volleyball_season_weeks-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_volleyball_season_weeks-example}

```python
espn_volleyball_season_weeks(league='womens-college-volleyball', season=2026, season_type=2)
```

## espn_volleyball_season_week

Season week.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/seasons/{season}/types/{season_type}/weeks/{week}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/seasons/2026/types/2/weeks/12](https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/seasons/2026/types/2/weeks/12)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `womens-college-volleyball` (required; no default). `womens-college-volleyball` or `mens-college-volleyball`. https://sports.core.api.espn.com/v2/sports/volleyball/leagues also lists four leagues outside college. |
| `season` | `season` |  | `Y` |  | season path parameter. |
| `season_type` | `season_type` |  | `Y` |  | season_type path parameter. |
| `week` | `week` |  | `Y` |  | week path parameter. |

### Returns {#espn_volleyball_season_week-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this season week (a week within a season type of the league). |
| `end_date` | String | End date and time of the week as an ISO 8601 UTC timestamp (e.g., "2024-09-11T06:59Z"). |
| `number` | Int64 | Week number within the season type, starting at 1 (e.g., 1). |
| `start_date` | String | Start date and time of the week as an ISO 8601 UTC timestamp (e.g., "2024-09-04T07:00Z"). |
| `text` | String | Display label for the week (e.g., "Week 1"). |
| `rankings_$ref` | String | URL of the ESPN Core API rankings resource for this season week. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_volleyball_season_week-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_volleyball_season_week-example}

```python
espn_volleyball_season_week(league='womens-college-volleyball', season=2026, season_type=2, week=12)
```

## espn_volleyball_season_teams

Season teams.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/seasons/{season}/teams`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/seasons/2026/teams?limit=1000&page=1](https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/seasons/2026/teams?limit=1000&page=1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `womens-college-volleyball` (required; no default). `womens-college-volleyball` or `mens-college-volleyball`. https://sports.core.api.espn.com/v2/sports/volleyball/leagues also lists four leagues outside college. |
| `season` | `season` |  | `Y` |  | season path parameter. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |
| `page` | `page` |  |  | `Y` | page query parameter. |

### Returns {#espn_volleyball_season_teams-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API season-team resource the row links to, i.e. one team's entry within the season (e.g., "http://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/seasons/2024/teams/1"). |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_volleyball_season_teams-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_volleyball_season_teams-example}

```python
espn_volleyball_season_teams(league='womens-college-volleyball', season=2026)
```

## espn_volleyball_season_team

Season team.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/seasons/{season}/teams/{team_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/seasons/2026/teams/221](https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/seasons/2026/teams/221)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `womens-college-volleyball` (required; no default). `womens-college-volleyball` or `mens-college-volleyball`. https://sports.core.api.espn.com/v2/sports/volleyball/leagues also lists four leagues outside college. |
| `season` | `season` |  | `Y` |  | season path parameter. |
| `team_id` | `team_id` |  | `Y` |  | team_id path parameter. |

### Returns {#espn_volleyball_season_team-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API season-team resource for this team in the given season. |
| `id` | Int64 | ESPN numeric identifier for the team (e.g., 4). |
| `guid` | String | ESPN globally unique identifier (UUID) for the team. |
| `uid` | String | ESPN universal identifier string encoding sport, league and team (e.g., "s:40~l:46~t:4"). |
| `slug` | String | URL-friendly lowercase hyphenated team identifier (e.g., "chicago-bulls"). |
| `location` | String | Geographic location of the team, usually the city (e.g., "Chicago"). |
| `name` | String | Team nickname without the location (e.g., "Bulls"). |
| `nickname` | String | Nickname ESPN gives the team, often the same as its name. |
| `abbreviation` | String | Short abbreviation for the team, typically three letters (e.g., "CHI"). |
| `display_name` | String | Full team name combining location and nickname (e.g., "Chicago Bulls"). |
| `short_display_name` | String | Shortened display name of the team, usually the nickname (e.g., "Bulls"). |
| `color` | String | Primary brand color of the team as a hex RGB string without the leading hash (e.g., "ce1141"). |
| `alternate_color` | String | Secondary brand color of the team as a hex RGB string without the leading hash (e.g., "000000"). |
| `is_active` | Boolean | Whether the team is currently active in the league. |
| `is_all_star` | Boolean | Whether the team is an All-Star exhibition team rather than a regular franchise team. |
| `logos` | String | JSON-encoded list of team logo image nodes, each with href, width, height, rel and last-updated timestamp. |
| `links` | String | JSON-encoded list of ESPN web link nodes for the team (e.g., clubhouse page), each with href, text, language, rel and premium/external flags. |
| `alternate_ids_sdr` | String | Id of the team or game in ESPN's older SDR system. |
| `athletes_$ref` | String | URL of the ESPN Core API team's players in the season. |
| `venue_$ref` | String | URL of the ESPN Core API venue resource for the team's home arena. |
| `venue_id` | Int64 | ESPN numeric identifier for the home venue (e.g., 1847). |
| `venue_full_name` | String | Full name of the team's home venue (e.g., "United Center"). |
| `venue_address_city` | String | City where the team's home venue is located (e.g., "Chicago"). |
| `venue_address_state` | String | State abbreviation where the home venue is located (e.g., "IL"). |
| `venue_grass` | Boolean | Whether the home venue has a natural grass playing surface. |
| `venue_indoor` | Boolean | Whether the home venue is an indoor facility. |
| `venue_images` | String | JSON-encoded list of image nodes for the home venue, each with href, width, height and rel. |
| `groups_$ref` | String | URL of the ESPN Core API resource for the team's group (conference/division) in the season. |
| `ranks_$ref` | String | URL of the ESPN Core API resource with the team's rankings for the season. |
| `notes_$ref` | String | URL of the ESPN Core API resource listing notes attached to the team. |
| `franchise_$ref` | String | URL of the ESPN Core API franchise resource the team belongs to. |
| `venue_guid` | String | ESPN globally unique identifier (UUID) for the home venue. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_volleyball_season_team-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_volleyball_season_team-example}

```python
espn_volleyball_season_team(league='womens-college-volleyball', season=2026, team_id='221')
```

## espn_volleyball_season_week_rankings

Season week rankings.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/seasons/{season}/types/{season_type}/weeks/{week}/rankings`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/seasons/2026/types/2/weeks/12/rankings](https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/seasons/2026/types/2/weeks/12/rankings)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `womens-college-volleyball` (required; no default). `womens-college-volleyball` or `mens-college-volleyball`. https://sports.core.api.espn.com/v2/sports/volleyball/leagues also lists four leagues outside college. |
| `season` | `season` |  | `Y` |  | season path parameter. |
| `season_type` | `season_type` |  | `Y` |  | season_type path parameter. |
| `week` | `week` |  | `Y` |  | week path parameter. |

### Returns {#espn_volleyball_season_week_rankings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for a ranking poll in the season-week rankings collection (e.g., the AP Top 25 for that week), which the row links to. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_volleyball_season_week_rankings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_volleyball_season_week_rankings-example}

```python
espn_volleyball_season_week_rankings(league='womens-college-volleyball', season=2026, season_type=2, week=12)
```
