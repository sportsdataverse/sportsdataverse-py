---
title: "Women's college basketball — ESPN core API (v2) — Season: pointer–powerindex"
sidebar_label: "Season: pointer–powerindex"
sidebar_position: 4
description: "Women's college basketball — ESPN core API (v2) — Season: pointer–powerindex — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Women's college basketball — ESPN core API (v2) — Season: pointer–powerindex

## espn_wbb_season_pointer

Season pointer.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/season`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/season](https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/season)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#espn_wbb_season_pointer-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API season resource for this league season (e.g., the NBA 2027 season), which this pointer row links to. |
| `display_name` | String | Display label for the season, typically spanning two calendar years (e.g., "2026-27"). |
| `end_date` | String | ISO 8601 UTC timestamp for the end of the season, including the postseason (e.g., "2027-06-26T06:59Z"). |
| `start_date` | String | ISO 8601 UTC timestamp for the start of the season (e.g., "2026-09-30T07:00Z"). |
| `year` | Int64 | Season year as an integer; for seasons spanning two calendar years this is the year in which the season ends (e.g., 2027 for 2026-27). |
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

### Raises {#espn_wbb_season_pointer-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_wbb_season_pointer-example}

```python
espn_wbb_season_pointer()
```

## espn_wbb_season_info

Season info.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/{season}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2024](https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2024)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | season path parameter. |

### Returns {#espn_wbb_season_info-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API season resource for this league season (e.g., the NBA 2024 season). |
| `display_name` | String | Display label for the season (e.g., "2023-24"). |
| `end_date` | String | UTC timestamp when the season ends, in ISO 8601 form (e.g., "2024-06-21T06:59Z"). |
| `start_date` | String | UTC timestamp when the season starts, in ISO 8601 form (e.g., "2023-10-05T07:00Z"). |
| `year` | Int64 | Season year, which for a season spanning two calendar years is the year it ends in (e.g., 2024). |
| `awards_$ref` | String | URL of the ESPN Core API resource listing the awards for this season. |
| `futures_$ref` | String | URL of the ESPN Core API resource with futures (betting) markets for this season. |
| `leaders_$ref` | String | URL of the ESPN Core API resource with statistical leaders for this season. |
| `power_index_leaders_$ref` | String | URL of the ESPN Core API resource with power index leaders for this season. |
| `power_indexes_$ref` | String | URL of the ESPN Core API resource listing the power indexes for this season. |
| `rankings_$ref` | String | URL of the ESPN Core API resource with rankings for this season. |
| `type_$ref` | String | URL of the ESPN Core API season type resource for the current season type (e.g., regular season). |
| `type_abbreviation` | String | Short code for the current season type (e.g., "reg"). |
| `type_corrections_$ref` | String | URL of the ESPN Core API resource listing corrections for the current season type. |
| `type_end_date` | String | UTC timestamp when the current season type ends, in ISO 8601 form (e.g., "2024-04-15T06:59Z"). |
| `type_groups_$ref` | String | URL of the ESPN Core API resource listing the groups (e.g., conferences) for the current season type. |
| `type_has_groups` | Boolean | Whether the current season type is organized into groups such as conferences or divisions. |
| `type_has_legs` | Boolean | Whether the current season type is played in legs, i.e. multi-game rounds. |
| `type_has_standings` | Boolean | Whether standings are kept for the current season type. |
| `type_id` | Int64 | ESPN identifier for the current season type (e.g., 2 for regular season). |
| `type_leaders_$ref` | String | URL of the ESPN Core API resource with statistical leaders for the current season type. |
| `type_name` | String | Full name of the current season type (e.g., "Regular Season"). |
| `type_slug` | String | URL-friendly slug for the current season type (e.g., "regular-season"). |
| `type_start_date` | String | UTC timestamp when the current season type starts, in ISO 8601 form (e.g., "2023-10-24T07:00Z"). |
| `type_type` | Int64 | Numeric code for the season type (e.g., 2 for regular season). |
| `type_weeks_$ref` | String | URL of the ESPN Core API resource listing the weeks of the current season type. |
| `type_year` | Int64 | Season year the current season type belongs to (e.g., 2024). |
| `types_$ref` | String | URL of the ESPN Core API resource listing all season types (preseason, regular season, etc.) for this season. |
| `types_count` | Int64 | Total number of season types available for this season (e.g., 5). |
| `types_items` | String | JSON-encoded list of the season types for this season, each with id, name, abbreviation, start and end dates, and links to its related resources. |
| `types_page_count` | Int64 | Total number of pages in the paginated season types listing. |
| `types_page_index` | Int64 | One-based index of the current page in the season types listing. |
| `types_page_size` | Int64 | Maximum number of season types returned per page. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_wbb_season_info-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_wbb_season_info-example}

```python
espn_wbb_season_info(season=2024)
```

## espn_wbb_season_types

Season types.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/{season}/types`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2024/types](https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2024/types)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | season path parameter. |

### Returns {#espn_wbb_season_types-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API season-type resource for the season (e.g., preseason, regular season, postseason), as listed in the collection's items array. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_wbb_season_types-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_wbb_season_types-example}

```python
espn_wbb_season_types(season=2024)
```

## espn_wbb_season_type

Season type.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/{season}/types/{season_type}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2024/types/2](https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2024/types/2)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | season path parameter. |
| `season_type` | `season_type` |  | `Y` |  | season_type path parameter. |

### Returns {#espn_wbb_season_type-returns}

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

### Raises {#espn_wbb_season_type-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_wbb_season_type-example}

```python
espn_wbb_season_type(season=2024, season_type=2)
```

## espn_wbb_season_group

Season group.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/{season}/types/{season_type}/groups/{group_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2024/types/2/groups/80](https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2024/types/2/groups/80)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | season path parameter. |
| `season_type` | `season_type` |  | `Y` |  | season_type path parameter. |
| `group_id` | `group_id` |  | `Y` |  | group_id path parameter. |

### Returns {#espn_wbb_season_group-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API season group resource for this group (e.g., the college football FBS group) within a season. |
| `id` | Int64 | ESPN numeric identifier of the season group (e.g., 80 for FBS). |
| `is_conference` | Boolean | Whether the group is a conference (true) or a higher-level grouping such as a division or subdivision (false). |
| `links` | String | JSON-encoded list of ESPN web link nodes for the group, such as its standings page, each with href, rel, text, and language fields. |
| `midsize_name` | String | Mid-length display name of the group (e.g., "FBS"). |
| `name` | String | Full display name of the season group (e.g., "FBS"). |
| `short_name` | String | Abbreviated display name of the season group (e.g., "FBS"). |
| `slug` | String | URL-friendly lowercase identifier of the group (e.g., "fbs"). |
| `uid` | String | ESPN universal identifier of the group, composed of sport, league, and group parts (e.g., "s:20~l:23~g:80"). |
| `children_$ref` | String | URL of the ESPN Core API resource listing the child groups (such as conferences) nested under this season group. |
| `parent_$ref` | String | URL of the ESPN Core API resource for the parent group that contains this season group. |
| `season_$ref` | String | URL of the ESPN Core API season resource this group belongs to. |
| `standings_$ref` | String | URL of the ESPN Core API standings resource for this season group. |
| `teams_$ref` | String | URL of the ESPN Core API resource listing the teams in this season group. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_wbb_season_group-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_wbb_season_group-example}

```python
espn_wbb_season_group(season=2024, season_type=2, group_id=80)
```

## espn_wbb_season_groups

Season groups.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/{season}/types/{season_type}/groups`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2024/types/2/groups](https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2024/types/2/groups)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | season path parameter. |
| `season_type` | `season_type` |  | `Y` |  | season_type path parameter. |

### Returns {#espn_wbb_season_groups-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for a season group (e.g., a conference or division) within the season, as listed in the collection's items. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_wbb_season_groups-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_wbb_season_groups-example}

```python
espn_wbb_season_groups(season=2024, season_type=2)
```

## espn_wbb_season_group_teams

Season group teams.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/{season}/types/{season_type}/groups/{group_id}/teams`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2024/types/2/groups/80/teams?limit=500](https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2024/types/2/groups/80/teams?limit=500)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | season path parameter. |
| `season_type` | `season_type` |  | `Y` |  | season_type path parameter. |
| `group_id` | `group_id` |  | `Y` |  | group_id path parameter. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_wbb_season_group_teams-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API team resource for each team in the season group, which can be fetched for the full team record. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_wbb_season_group_teams-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_wbb_season_group_teams-example}

```python
espn_wbb_season_group_teams(season=2024, season_type=2, group_id=80)
```

## espn_wbb_season_group_children

Season group children.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/{season}/types/{season_type}/groups/{group_id}/children`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2024/types/2/groups/80/children?limit=500](https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2024/types/2/groups/80/children?limit=500)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | season path parameter. |
| `season_type` | `season_type` |  | `Y` |  | season_type path parameter. |
| `group_id` | `group_id` |  | `Y` |  | group_id path parameter. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_wbb_season_group_children-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API season group resource (a child group of the parent season group, such as a conference or division within a season) that this row links to. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_wbb_season_group_children-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_wbb_season_group_children-example}

```python
espn_wbb_season_group_children(season=2024, season_type=2, group_id=80)
```

## espn_wbb_season_type_leaders

Season type leaders.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/{season}/types/{season_type}/leaders`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2024/types/2/leaders](https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2024/types/2/leaders)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | season path parameter. |
| `season_type` | `season_type` |  | `Y` |  | season_type path parameter. |

### Returns {#espn_wbb_season_type_leaders-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season of the leaderboard, read from the payload's $ref (/seasons/<year>/). |
| `season_type` | Int64 | Season type of the leaderboard (e.g., 2 regular season, 3 postseason; soccer uses 1), read from the payload's $ref (/types/<type>/). |
| `category_name` | String | ESPN stat key of the leaderboard (e.g., "pointsPerGame", "passingYards", "goalsLeaders"). |
| `category_display_name` | String | Full name of the leaderboard (e.g., "Points Per Game"). |
| `category_short_display_name` | String | Short name of the leaderboard (e.g., "PPG"). |
| `category_abbreviation` | String | Abbreviation of the leaderboard's stat (e.g., "PTS"). |
| `sort_order` | Int64 | Place of the leader in the category's list, from 1 (25 a category); a position, not a rank, so tied values still count up. |
| `athlete_id` | Int64 | ESPN athlete id, read from the leader's athlete link. |
| `team_id` | Int64 | ESPN team id, read from the leader's team link; null where ESPN gives no team link, as on every row of an individual sport such as PGA golf and for some MLB leaders. |
| `value` | Float64 | The leader's value of the category's stat. |
| `display_value` | String | The value as ESPN displays it; soccer gives a summary here instead (e.g., "Matches: 35, Goals: 27"). |
| `short_display_value` | String | Short form of the soccer summary (e.g., "M: 35, G: 27: A: 8"); soccer only, null elsewhere. |
| `athlete_ref` | String | Core v2 URL of the athlete for that season. |
| `team_ref` | String | Core v2 URL of the athlete's team for that season. |
| `statistics_ref` | String | Core v2 URL of the athlete's full statistics for that season and season type. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_wbb_season_type_leaders-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_wbb_season_type_leaders-example}

```python
espn_wbb_season_type_leaders(season=2024, season_type=2)
```

### See Also {#espn_wbb_season_type_leaders-see-also}

- [`espn_wbb_leaders`](../web.md#espn_wbb_leaders) — the same leaderboard as a table, for a chosen season and season type (Web v3; empty for soccer and lacrosse, HTTP 404 for cricket).

## espn_wbb_season_type_corrections

Season type corrections.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/{season}/types/{season_type}/corrections`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2024/types/2/corrections](https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2024/types/2/corrections)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | season path parameter. |
| `season_type` | `season_type` |  | `Y` |  | season_type path parameter. |

### Returns {#espn_wbb_season_type_corrections-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `athlete_$ref` | String | URL of the ESPN Core API athlete resource (for the season in question) whose statistics were corrected in this row. |
| `competition_$ref` | String | URL of the ESPN Core API competition resource (the specific game) to which the stat correction applies. |
| `split_stats_abbreviation` | String | Short label for the split type, which is "Stat Correction" for rows in this table. |
| `split_stats_categories` | String | JSON-encoded list of stat categories (e.g., defensive) holding the corrected statistics, each with its name, abbreviation, and a list of stats with name, description, displayValue, and numeric value. |
| `split_stats_id` | Int64 | Identifier of the split type, as an integer (e.g., 0 for stat corrections). |
| `split_stats_name` | String | Machine name of the split type (e.g., "statCorrection"). |
| `team_$ref` | String | URL of the ESPN Core API team resource (for the season in question) for the team of the athlete whose stats were corrected. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_wbb_season_type_corrections-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_wbb_season_type_corrections-example}

```python
espn_wbb_season_type_corrections(season=2024, season_type=2)
```

## espn_wbb_season_weeks

Season weeks.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/{season}/types/{season_type}/weeks`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2024/types/2/weeks](https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2024/types/2/weeks)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | season path parameter. |
| `season_type` | `season_type` |  | `Y` |  | season_type path parameter. |

### Returns {#espn_wbb_season_weeks-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API season-week resource for this row, i.e. one week (or phase window) within a season, e.g. "http://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/seasons/2024/types/2/weeks/1". |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_wbb_season_weeks-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_wbb_season_weeks-example}

```python
espn_wbb_season_weeks(season=2024, season_type=2)
```

## espn_wbb_season_week

Season week.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/{season}/types/{season_type}/weeks/{week}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2024/types/2/weeks/1](https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2024/types/2/weeks/1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | season path parameter. |
| `season_type` | `season_type` |  | `Y` |  | season_type path parameter. |
| `week` | `week` |  | `Y` |  | week path parameter. |

### Returns {#espn_wbb_season_week-returns}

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

### Raises {#espn_wbb_season_week-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_wbb_season_week-example}

```python
espn_wbb_season_week(season=2024, season_type=2, week=1)
```

## espn_wbb_season_week_powerindex

Season week power index.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/{season}/types/{season_type}/weeks/{week}/powerindex`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2024/types/2/weeks/8/powerindex](https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2024/types/2/weeks/8/powerindex)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | season path parameter. |
| `season_type` | `season_type` |  | `Y` |  | season_type path parameter. |
| `week` | `week` |  | `Y` |  | week path parameter. |
| `limit` | `limit` |  |  | `Y` | Page size for this weekly power-index table; pass a limit large enough to avoid paging (table size varies by sport/league -- CFB's FBS table alone is ~134 rows). |

### Returns {#espn_wbb_season_week_powerindex-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `team_id` | Int64 | ESPN numeric team identifier, parsed from the team's Core API reference URL (e.g., 12). |
| `season` | Int64 | Season year the power index ratings apply to (e.g., 2024). |
| `last_updated` | String | UTC timestamp of the last update to the team's power index entry, as an ISO 8601 string (e.g., "2024-10-29T17:42Z"). |
| `run_date_time_key` | Int64 | Numeric key for the model run that produced the ratings, formatted yyyymmddhhmmss (e.g., 20241029134240). |
| `fpi` | Float64 | Football Power Index, a measure of the team's true strength on a net-points scale (e.g., 7.6). Higher is stronger. |
| `fpirank` | Float64 | The team's league rank by Football Power Index, where 1 is the strongest. |
| `projectedw` | Float64 | Projected number of regular-season wins for the team, from the power index model. |
| `projectedl` | Float64 | Projected number of regular-season losses for the team, from the power index model. |
| `projectedt` | Float64 | Projected number of regular-season ties for the team, from the power index model. |
| `record` | Float64 | Record string (e.g. '12-4'). |
| `probwinout` | Float64 | Model probability that the team wins all of its remaining regular-season games. |
| `probwinconf` | String | Model probability that the team wins its conference, stored as text. |
| `sosremainingrank` | Float64 | The team's league rank for strength of its remaining schedule. |
| `accomplishment` | String | Power index measure of the team's accomplishments to date, such as results weighed against schedule difficulty, stored as text. |
| `accomplishmentrank` | Float64 | The team's league rank on the accomplishment measure. |
| `adjwins` | String | Adjusted win total from the power index model, stored as text. |
| `adjlosses` | String | Adjusted loss total from the power index model, stored as text. |
| `adjwinpctrank` | Float64 | The team's league rank by adjusted win percentage. |
| `gamecontrol` | String | Power index measure of how much of its games the team has controlled, stored as text. |
| `gamecontrolrank` | Float64 | The team's league rank on the game control measure. |
| `adjavgingamewp` | String | Adjusted average in-game win probability for the team across its games, stored as text. |
| `adjavgingamewprank` | Float64 | The team's league rank by adjusted average in-game win probability. |
| `avgingamewp` | Float64 | The team's average in-game win probability across its games played. |
| `avgingamewprank` | Float64 | The team's league rank by average in-game win probability. |
| `avgsosrank` | Float64 | The team's league rank for average strength of schedule across its games. |
| `epaoffense` | Float64 | Expected points added contributed by the team's offense, from the power index model. |
| `epadefense` | Float64 | Expected points added contributed by the team's defense, from the power index model. |
| `epaspecialteams` | Float64 | Expected points added contributed by the team's special teams, from the power index model. |
| `probwindiv` | Float64 | Model probability that the team wins its division. |
| `offefficiency` | Float64 | Offensive efficiency on a 0-100 scale, based on the offense's contribution to scoring (e.g., 73.2). |
| `offefficiencyrank` | Float64 | The team's league rank in offensive efficiency, where 1 is best. |
| `defefficiency` | Float64 | Defensive efficiency on a 0-100 scale, based on the defense's contribution to scoring. |
| `defefficiencyrank` | Float64 | The team's league rank in defensive efficiency, where 1 is best. |
| `stefficiency` | Float64 | Special teams efficiency on a 0-100 scale, based on special teams' contribution to scoring. |
| `stefficiencyrank` | Float64 | The team's league rank in special teams efficiency, where 1 is best. |
| `totefficiency` | Float64 | Overall team efficiency on a 0-100 scale, combining offense, defense and special teams. |
| `totefficiencyrank` | Float64 | The team's league rank in overall efficiency, where 1 is best. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_wbb_season_week_powerindex-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_wbb_season_week_powerindex-example}

```python
espn_wbb_season_week_powerindex(season=2024, season_type=2, week=8)
```

## espn_wbb_season_week_games

Season week events.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/{season}/types/{season_type}/weeks/{week}/events`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2024/types/2/weeks/1/events?limit=500](https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2024/types/2/weeks/1/events?limit=500)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | season path parameter. |
| `season_type` | `season_type` |  | `Y` |  | season_type path parameter. |
| `week` | `week` |  | `Y` |  | week path parameter. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_wbb_season_week_games-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API event resource for a game in the requested season week (e.g., "http://sports.core.api.espn.com/v2/sports/football/leagues/nfl/events/401671789"). |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_wbb_season_week_games-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_wbb_season_week_games-example}

```python
espn_wbb_season_week_games(season=2024, season_type=2, week=1)
```

## espn_wbb_season_teams

Season teams.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/{season}/teams`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2024/teams?limit=1000&page=1](https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2024/teams?limit=1000&page=1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | season path parameter. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |
| `page` | `page` |  |  | `Y` | page query parameter. |

### Returns {#espn_wbb_season_teams-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API season-team resource the row links to, i.e. one team's entry within the season (e.g., "http://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/seasons/2024/teams/1"). |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_wbb_season_teams-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_wbb_season_teams-example}

```python
espn_wbb_season_teams(season=2024)
```

## espn_wbb_season_team

Season team.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/{season}/teams/{team_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2024/teams/4](https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2024/teams/4)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | season path parameter. |
| `team_id` | `team_id` |  | `Y` |  | team_id path parameter. |

### Returns {#espn_wbb_season_team-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API season-team resource for this team in the given season. |
| `abbreviation` | String | Short abbreviation for the team, typically three letters (e.g., "CHI"). |
| `alternate_color` | String | Secondary brand color of the team as a hex RGB string without the leading hash (e.g., "000000"). |
| `color` | String | Primary brand color of the team as a hex RGB string without the leading hash (e.g., "ce1141"). |
| `display_name` | String | Full team name combining location and nickname (e.g., "Chicago Bulls"). |
| `guid` | String | ESPN globally unique identifier (UUID) for the team. |
| `id` | Int64 | ESPN numeric identifier for the team (e.g., 4). |
| `is_active` | Boolean | Whether the team is currently active in the league. |
| `is_all_star` | Boolean | Whether the team is an All-Star exhibition team rather than a regular franchise team. |
| `links` | String | JSON-encoded list of ESPN web link nodes for the team (e.g., clubhouse page), each with href, text, language, rel and premium/external flags. |
| `location` | String | Geographic location of the team, usually the city (e.g., "Chicago"). |
| `logos` | String | JSON-encoded list of team logo image nodes, each with href, width, height, rel and last-updated timestamp. |
| `name` | String | Team nickname without the location (e.g., "Bulls"). |
| `short_display_name` | String | Shortened display name of the team, usually the nickname (e.g., "Bulls"). |
| `slug` | String | URL-friendly lowercase hyphenated team identifier (e.g., "chicago-bulls"). |
| `uid` | String | ESPN universal identifier string encoding sport, league and team (e.g., "s:40~l:46~t:4"). |
| `against_the_spread_records_$ref` | String | URL of the ESPN Core API resource listing the team's against-the-spread betting records for the season. |
| `awards_$ref` | String | URL of the ESPN Core API resource listing awards for the team in the season. |
| `coaches_$ref` | String | URL of the ESPN Core API resource listing the team's coaches for the season. |
| `depth_charts_$ref` | String | URL of the ESPN Core API resource for the team's depth charts in the season. |
| `events_$ref` | String | URL of the ESPN Core API resource listing the team's events (games) in the season. |
| `franchise_$ref` | String | URL of the ESPN Core API franchise resource the team belongs to. |
| `groups_$ref` | String | URL of the ESPN Core API resource for the team's group (conference/division) in the season. |
| `injuries_$ref` | String | URL of the ESPN Core API resource listing the team's current injuries. |
| `leaders_$ref` | String | URL of the ESPN Core API resource with the team's statistical leaders for the season. |
| `notes_$ref` | String | URL of the ESPN Core API resource listing notes attached to the team. |
| `ranks_$ref` | String | URL of the ESPN Core API resource with the team's rankings for the season. |
| `record_$ref` | String | URL of the ESPN Core API resource with the team's win-loss record for the season. |
| `statistics_$ref` | String | URL of the ESPN Core API resource with the team's season statistics. |
| `transactions_$ref` | String | URL of the ESPN Core API resource listing the team's transactions in the season. |
| `venue_$ref` | String | URL of the ESPN Core API venue resource for the team's home arena. |
| `venue_address_city` | String | City where the team's home venue is located (e.g., "Chicago"). |
| `venue_address_state` | String | State abbreviation where the home venue is located (e.g., "IL"). |
| `venue_full_name` | String | Full name of the team's home venue (e.g., "United Center"). |
| `venue_grass` | Boolean | Whether the home venue has a natural grass playing surface. |
| `venue_guid` | String | ESPN globally unique identifier (UUID) for the home venue. |
| `venue_id` | Int64 | ESPN numeric identifier for the home venue (e.g., 1847). |
| `venue_images` | String | JSON-encoded list of image nodes for the home venue, each with href, width, height and rel. |
| `venue_indoor` | Boolean | Whether the home venue is an indoor facility. |
| `venue_short_name` | String | Short name of the team's home venue (e.g., "United Center"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_wbb_season_team-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_wbb_season_team-example}

```python
espn_wbb_season_team(season=2024, team_id='4')
```

## espn_wbb_season_players

Season athletes.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/{season}/athletes`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2024/athletes?limit=100&page=1](https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2024/athletes?limit=100&page=1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | season path parameter. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |
| `page` | `page` |  |  | `Y` | page query parameter. |

### Returns {#espn_wbb_season_players-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API athlete resource for this season (e.g., an NBA athlete record under a given season), which links to that athlete's full season-scoped detail. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_wbb_season_players-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_wbb_season_players-example}

```python
espn_wbb_season_players(season=2024)
```

## espn_wbb_season_coaches

Season coaches.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/{season}/coaches`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2024/coaches?limit=500](https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2024/coaches?limit=500)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | season path parameter. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_wbb_season_coaches-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API coach resource for a head coach in the given season, nested under the season's coaches listing (e.g., .../leagues/nba/seasons/2024/coaches/...). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_wbb_season_coaches-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_wbb_season_coaches-example}

```python
espn_wbb_season_coaches(season=2024)
```

## espn_wbb_season_draft

Season draft.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/{season}/draft`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2024/draft](https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2024/draft)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | season path parameter. |

### Returns {#espn_wbb_season_draft-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | Core v2 URL of this draft resource. |
| `display_name` | String | Full name of the draft (e.g., "2024 National Basketball Association Draft"). |
| `links` | String | JSON-encoded list of ESPN web links for the draft (href, rel, text). |
| `number_of_rounds` | Int64 | Number of rounds in the draft. |
| `positions` | String | JSON-encoded list of the position resources the draft uses (Core v2 $ref links with abbreviations). |
| `short_display_name` | String | Short name of the draft (e.g., "2024 NBA Draft"). |
| `uid` | String | ESPN universal id of the draft (e.g., "s:40~l:46~e:draft~y:2024"). |
| `year` | Int64 | Year the draft was held (e.g., 2024), the season in its Core v2 path. |
| `athletes_$ref` | String | Core v2 URL of the draft's athlete (prospect) collection. |
| `rounds_$ref` | String | Core v2 URL of the draft's rounds, which hold the picks. |
| `status_$ref` | String | Core v2 URL of the draft's status resource. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_wbb_season_draft-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_wbb_season_draft-example}

```python
espn_wbb_season_draft(season=2024)
```

## espn_wbb_season_draft_round_picks

Season draft round picks.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/{season}/draft/rounds/{round_num}/picks`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2024/draft/rounds/1/picks](https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2024/draft/rounds/1/picks)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | season path parameter. |
| `round_num` | `round_num` |  | `Y` |  | round_num path parameter. |

### Returns {#espn_wbb_season_draft_round_picks-returns}

**`return_parsed=True`** (default) — the output of `parse_items`; pass `return_as_pandas=True` for a `pandas.DataFrame`.

No returns table is published for this endpoint: no capture: 404 in nba, nfl, mlb, nhl, wnba, cfb, mbb, wbb with the documented example arguments (2026-10-07).

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_wbb_season_draft_round_picks-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_wbb_season_draft_round_picks-example}

```python
espn_wbb_season_draft_round_picks(season=2024, round_num='1')
```

## espn_wbb_season_futures

Season futures.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/{season}/futures`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2024/futures](https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2024/futures)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | season path parameter. |

### Returns {#espn_wbb_season_futures-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this season futures market (e.g., the league championship winner market for a given season). |
| `display_name` | String | Human-readable label for the futures market (e.g., "NBA Championship Winner"). |
| `futures` | String | JSON-encoded list of futures entries for the market, each with the odds provider (id, name, priority, active flag) and the sportsbook lines pairing a team reference with its odds value (e.g., "+440"). |
| `id` | Int64 | Numeric ESPN identifier for the futures market (e.g., 2564). |
| `name` | String | Short name of the futures market (e.g., "NBA - Winner"). |
| `type` | String | Machine-readable key for the kind of futures market (e.g., "winLeague"). |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_wbb_season_futures-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_wbb_season_futures-example}

```python
espn_wbb_season_futures(season=2024)
```

## espn_wbb_season_freeagents

Season free agents.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/{season}/freeagents`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2024/freeagents](https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2024/freeagents)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | season path parameter. |

### Returns {#espn_wbb_season_freeagents-returns}

**`return_parsed=True`** (default) — the output of `parse_items`; pass `return_as_pandas=True` for a `pandas.DataFrame`.

No returns table is published for this endpoint: no capture: the page holds zero items (count 0) in nfl, mlb, nhl, cfb; 400 in nba, wnba, mbb, wbb with the documented example arguments (2026-10-07).

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_wbb_season_freeagents-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_wbb_season_freeagents-example}

```python
espn_wbb_season_freeagents(season=2024)
```

## espn_wbb_season_powerindex

Season power index.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/{season}/powerindex[/{team_id}]`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2024/powerindex](https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2024/powerindex)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | season path parameter. |
| `team_id` | `team_id` |  |  | `Y` | team_id path parameter. |

### Returns {#espn_wbb_season_powerindex-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `last_updated` | String | Last-updated timestamp. |
| `max_game_date` | String |  |
| `run_cutoff_date` | String |  |
| `run_date_time_key` | Int64 |  |
| `season` | Int64 | Season identifier (4-digit year or 'YYYY-YY' string). |
| `season_type` | Int64 | Season type (1=pre-season, 2=regular season, 3=postseason, 4=off-season for ESPN; or string label for WNBA Stats). |
| `stats` | String | Stats. |
| `league_$ref` | String |  |
| `team_$ref` | String | URL of the ESPN Core API team resource for the team holding this power-index leader entry. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_wbb_season_powerindex-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_wbb_season_powerindex-example}

```python
espn_wbb_season_powerindex(season=2024)
```

## espn_wbb_season_powerindex_leaders

Season power index leaders.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/{season}/powerindex/leaders`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2024/powerindex/leaders](https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/2024/powerindex/leaders)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | season path parameter. |

### Returns {#espn_wbb_season_powerindex_leaders-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `display_name` | String | Human-readable label for the power-index category the leaders are ranked on (e.g., "BPI Leader"). |
| `leaders` | String | JSON-encoded list of the top teams for this power-index category, each with a display value, short display value (such as a win-loss record), numeric value, and a team reference link. |
| `name` | String | Short machine-readable identifier of the power-index category (e.g., "bpi"). |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_wbb_season_powerindex_leaders-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_wbb_season_powerindex_leaders-example}

```python
espn_wbb_season_powerindex_leaders(season=2024)
```
