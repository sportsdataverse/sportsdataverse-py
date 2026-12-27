---
title: "NFL — ESPN core API (v2) — Season: powerindex–qbr"
sidebar_label: "Season: powerindex–qbr"
sidebar_position: 6
description: "NFL — ESPN core API (v2) — Season: powerindex–qbr — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NFL — ESPN core API (v2) — Season: powerindex–qbr

## espn_nfl_season_powerindex

Season power index.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/football/leagues/nfl/seasons/{season}/powerindex[/{team_id}]`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/football/leagues/nfl/seasons/2024/powerindex](https://sports.core.api.espn.com/v2/sports/football/leagues/nfl/seasons/2024/powerindex)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | season path parameter. |
| `team_id` | `team_id` |  |  | `Y` | team_id path parameter. |

### Returns {#espn_nfl_season_powerindex-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `last_updated` | String | Timestamp when ESPN last updated this power-index row, as an ISO-8601 UTC string (e.g., 2024-06-22T02:31Z). |
| `max_game_date` | String | Timestamp of the latest game included in this power-index run, as an ISO-8601 UTC string (e.g., "2024-06-18T05:51Z"). |
| `run_cutoff_date` | String | Cutoff timestamp for the data feeding this power-index model run, as an ISO-8601 UTC string (e.g., "2024-06-21T10:00Z"). |
| `run_date_time_key` | Int64 | Numeric key identifying the model run, formatted as YYYYMMDDHHMMSS digits (e.g., 20240621222237). |
| `season` | Int64 | Season the power-index row belongs to, as a four-digit year such as 2024. |
| `season_type` | Int64 | ESPN numeric code for the part of the season the power-index row covers: 2 is regular season, 3 is postseason and 5 is the play-in. |
| `stats` | String | Stringified list of the team's power-index statistics, each entry a dictionary with fields such as `abbreviation` and `description`. |
| `league_$ref` | String | URL of the ESPN Core API league resource for the league this power-index row belongs to. |
| `team_$ref` | String | URL of the ESPN Core API team resource for the team this power-index row describes. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_nfl_season_powerindex-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_nfl_season_powerindex-example}

```python
espn_nfl_season_powerindex(season=2024)
```

## espn_nfl_season_powerindex_leaders

Season power index leaders.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/football/leagues/nfl/seasons/{season}/powerindex/leaders`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/football/leagues/nfl/seasons/2024/powerindex/leaders](https://sports.core.api.espn.com/v2/sports/football/leagues/nfl/seasons/2024/powerindex/leaders)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | season path parameter. |

### Returns {#espn_nfl_season_powerindex_leaders-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `display_name` | String | Human-readable label for the power-index category the leaders are ranked on (e.g., "BPI Leader"). |
| `leaders` | String | JSON-encoded list of the top teams for this power-index category, each with a display value, short display value (such as a win-loss record), numeric value, and a team reference link. |
| `name` | String | Short machine-readable identifier of the power-index category (e.g., "bpi"). |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_nfl_season_powerindex_leaders-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_nfl_season_powerindex_leaders-example}

```python
espn_nfl_season_powerindex_leaders(season=2024)
```

## espn_nfl_season_awards

Season awards.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/football/leagues/nfl/seasons/{season}/awards`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/football/leagues/nfl/seasons/2024/awards?limit=200](https://sports.core.api.espn.com/v2/sports/football/leagues/nfl/seasons/2024/awards?limit=200)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | season path parameter. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_nfl_season_awards-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API season award resource (e.g., the NBA MVP) for the season that this row links to. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_nfl_season_awards-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_nfl_season_awards-example}

```python
espn_nfl_season_awards(season=2024)
```

## espn_nfl_season_qbr

Season QBR.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/football/leagues/nfl/seasons/{season}/types/{season_type}[/groups/{group_id}]/qbr/{split}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/football/leagues/nfl/seasons/2025/types/2/groups/9/qbr/0?limit=500](https://sports.core.api.espn.com/v2/sports/football/leagues/nfl/seasons/2025/types/2/groups/9/qbr/0?limit=500)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | season path parameter. |
| `season_type` | `season_type` |  |  | `Y` | season_type path parameter. |
| `group_id` | `group_id` |  |  | `Y` | ESPN group id: the season route needs one (without it nfl and cfb answer HTTP 404). nfl 9 is the league, 7 / 8 a conference; cfb 80 is FBS. |
| `split` | `split` |  |  | `Y` | split path parameter. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_nfl_season_qbr-returns}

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

### Raises {#espn_nfl_season_qbr-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_nfl_season_qbr-example}

```python
espn_nfl_season_qbr(season=2025)
```

## espn_nfl_season_qbr_week

Season QBR week.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/football/leagues/nfl/seasons/{season}/types/{season_type}/weeks/{week}/qbr/{split}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/football/leagues/nfl/seasons/2024/types/2/weeks/1/qbr/0?limit=500](https://sports.core.api.espn.com/v2/sports/football/leagues/nfl/seasons/2024/types/2/weeks/1/qbr/0?limit=500)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | season path parameter. |
| `week` | `week` |  | `Y` |  | week path parameter. |
| `season_type` | `season_type` |  |  | `Y` | season_type path parameter. |
| `split` | `split` |  |  | `Y` | split path parameter. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_nfl_season_qbr_week-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `athlete_id` | Int64 | ESPN athlete id of the quarterback, read from the item's athlete link. |
| `team_id` | Int64 | ESPN team id of the quarterback's team, read from the item's team link. |
| `split_name` | String | Name of the QBR split ("TOTAL" for the week's figures). |
| `category_name` | String | ESPN stat category of the row ("general"). |
| `stat_name` | String | ESPN QBR stat key (e.g., "qbr", "schedAdjQBR", "qbpaa", "cwepaPassesCondensed"). |
| `stat_abbreviation` | String | Short label of the stat. |
| `stat_value` | Float64 | Numeric value of the stat; null where ESPN sends no number. |
| `stat_display_value` | String | The value as ESPN displays it (a string). |
| `stat_description` | String | ESPN's one-sentence definition of the stat. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_nfl_season_qbr_week-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_nfl_season_qbr_week-example}

```python
espn_nfl_season_qbr_week(season=2024, week=1)
```
