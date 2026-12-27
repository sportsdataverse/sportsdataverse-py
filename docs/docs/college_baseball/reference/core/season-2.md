---
title: "College baseball — ESPN core API (v2) — Season: freeagents–week"
sidebar_label: "Season: freeagents–week"
sidebar_position: 7
description: "College baseball — ESPN core API (v2) — Season: freeagents–week — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# College baseball — ESPN core API (v2) — Season: freeagents–week

## espn_college_baseball_season_freeagents

Deprecated, removed in 0.4.0; use `espn_college_baseball_transactions` instead. ESPN answers this season route with no free agents.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/seasons/{season}/freeagents`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/seasons/2024/freeagents](https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/seasons/2024/freeagents)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | season path parameter. |

### Returns {#espn_college_baseball_season_freeagents-returns}

**`return_parsed=True`** (default) — the output of `parse_items`; pass `return_as_pandas=True` for a `pandas.DataFrame`.

No returns table is published for this endpoint: deprecated: zero items in nfl, cfb, mlb, nhl (seasons 2025-2027) and HTTP 400 FreeAgent not supported in nba, wnba, mbb, wbb (2026-12-15); no rows to capture.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_college_baseball_season_freeagents-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_college_baseball_season_freeagents-example}

```python
espn_college_baseball_season_freeagents(season=2024)
```

### See Also {#espn_college_baseball_season_freeagents-see-also}

- [`espn_college_baseball_transactions`](../site/other.md#espn_college_baseball_transactions) — its replacement; this wrapper is deprecated.

## espn_college_baseball_season_powerindex

Season power index.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/seasons/{season}/powerindex[/{team_id}]`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/seasons/2024/powerindex](https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/seasons/2024/powerindex)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | season path parameter. |
| `team_id` | `team_id` |  |  | `Y` | team_id path parameter. |

### Returns {#espn_college_baseball_season_powerindex-returns}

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

### Raises {#espn_college_baseball_season_powerindex-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_college_baseball_season_powerindex-example}

```python
espn_college_baseball_season_powerindex(season=2024)
```

## espn_college_baseball_season_powerindex_leaders

Season power index leaders.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/seasons/{season}/powerindex/leaders`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/seasons/2024/powerindex/leaders](https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/seasons/2024/powerindex/leaders)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | season path parameter. |

### Returns {#espn_college_baseball_season_powerindex_leaders-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `display_name` | String | Human-readable label for the power-index category the leaders are ranked on (e.g., "BPI Leader"). |
| `leaders` | String | JSON-encoded list of the top teams for this power-index category, each with a display value, short display value (such as a win-loss record), numeric value, and a team reference link. |
| `name` | String | Short machine-readable identifier of the power-index category (e.g., "bpi"). |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_college_baseball_season_powerindex_leaders-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_college_baseball_season_powerindex_leaders-example}

```python
espn_college_baseball_season_powerindex_leaders(season=2024)
```

## espn_college_baseball_season_awards

Season awards.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/seasons/{season}/awards`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/seasons/2024/awards?limit=200](https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/seasons/2024/awards?limit=200)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | season path parameter. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_college_baseball_season_awards-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API season award resource (e.g., the NBA MVP) for the season that this row links to. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_college_baseball_season_awards-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_college_baseball_season_awards-example}

```python
espn_college_baseball_season_awards(season=2024)
```

## espn_college_baseball_season_recruits

Season recruits.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/seasons/{season}/recruits`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/seasons/2024/recruits?limit=1000&page=1](https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/seasons/2024/recruits?limit=1000&page=1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | season path parameter. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |
| `page` | `page` |  |  | `Y` | page query parameter. |

### Returns {#espn_college_baseball_season_recruits-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API recruit resource for this row's recruit in the season recruiting class, which can be fetched for the full recruit record. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_college_baseball_season_recruits-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_college_baseball_season_recruits-example}

```python
espn_college_baseball_season_recruits(season=2024)
```

## espn_college_baseball_season_week_rankings

Season week rankings.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/seasons/{season}/types/{season_type}/weeks/{week}/rankings`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/seasons/2024/types/2/weeks/1/rankings](https://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/seasons/2024/types/2/weeks/1/rankings)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | season path parameter. |
| `season_type` | `season_type` |  | `Y` |  | season_type path parameter. |
| `week` | `week` |  | `Y` |  | week path parameter. |

### Returns {#espn_college_baseball_season_week_rankings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for a ranking poll in the season-week rankings collection (e.g., the AP Top 25 for that week), which the row links to. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_college_baseball_season_week_rankings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_college_baseball_season_week_rankings-example}

```python
espn_college_baseball_season_week_rankings(season=2024, season_type=2, week=1)
```
