---
title: "College football — ESPN core API (v2) — Season: qbr"
sidebar_label: "Season: qbr"
sidebar_position: 6
description: "College football — ESPN core API (v2) — Season: qbr — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# College football — ESPN core API (v2) — Season: qbr

## espn_cfb_season_qbr

Season QBR.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/football/leagues/college-football/seasons/{season}/types/{season_type}[/groups/{group_id}]/qbr/{split}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/football/leagues/college-football/seasons/2025/types/2/groups/80/qbr/0?limit=500](https://sports.core.api.espn.com/v2/sports/football/leagues/college-football/seasons/2025/types/2/groups/80/qbr/0?limit=500)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | season path parameter. |
| `season_type` | `season_type` |  |  | `Y` | season_type path parameter. |
| `group_id` | `group_id` |  |  | `Y` | ESPN group id: the season route needs one (without it nfl and cfb answer HTTP 404). nfl 9 is the league, 7 / 8 a conference; cfb 80 is FBS. |
| `split` | `split` |  |  | `Y` | split path parameter. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_cfb_season_qbr-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `athlete_id` | Int64 | ESPN athlete id of the passer, read from the item's athlete link. |
| `team_id` | Int64 | ESPN team id of the passer's team, read from the item's team link. |
| `split_name` | String | Name of the QBR split ("TOTAL" for the season). |
| `category_name` | String | ESPN stat category of the row ("general"). |
| `stat_name` | String | ESPN QBR stat key (e.g., "qbr", "schedAdjQBR", "qbpaa", "cwepaPassesCondensed"). |
| `stat_abbreviation` | String | Short label of the stat. |
| `stat_value` | Float64 | Numeric value of the stat; null where ESPN sends no number. |
| `stat_display_value` | String | The value as ESPN displays it (a string). |
| `stat_description` | String | ESPN's one-sentence definition of the stat. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cfb_season_qbr-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cfb_season_qbr-example}

```python
espn_cfb_season_qbr(season=2025)
```

## espn_cfb_season_qbr_week

Season QBR week.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/football/leagues/college-football/seasons/{season}/types/{season_type}/weeks/{week}/qbr/{split}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/football/leagues/college-football/seasons/2024/types/2/weeks/1/qbr/0](https://sports.core.api.espn.com/v2/sports/football/leagues/college-football/seasons/2024/types/2/weeks/1/qbr/0)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | season path parameter. |
| `week` | `week` |  | `Y` |  | week path parameter. |
| `season_type` | `season_type` |  |  | `Y` | season_type path parameter. |
| `split` | `split` |  |  | `Y` | split path parameter. |

### Returns {#espn_cfb_season_qbr_week-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `athlete_$ref` | String | URL of the ESPN Core API athlete resource for the quarterback this weekly QBR row belongs to. |
| `season_$ref` | String | URL of the ESPN Core API season resource (e.g., the 2024 NFL season) the QBR row applies to. |
| `splits_abbreviation` | String | Short label of the split the QBR stats cover (e.g., "Any" for all situations). |
| `splits_categories` | String | JSON-encoded list of QBR stat categories for the split (e.g., General), each holding its stats with name, abbreviation, display name, description, value and display value. |
| `splits_id` | Int64 | Identifier of the QBR split, as an integer (e.g., 0 for the overall total). |
| `splits_name` | String | Name of the QBR split the stats cover (e.g., "TOTAL" for the overall figures). |
| `team_$ref` | String | URL of the ESPN Core API team resource for the quarterback's team in that season. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cfb_season_qbr_week-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cfb_season_qbr_week-example}

```python
espn_cfb_season_qbr_week(season=2024, week=1)
```
