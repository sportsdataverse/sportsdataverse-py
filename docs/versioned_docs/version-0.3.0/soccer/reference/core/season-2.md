---
title: "Soccer (all) — ESPN core API (v2) — Season: draft–awards"
sidebar_label: "Season: draft–awards"
sidebar_position: 6
description: "Soccer (all) — ESPN core API (v2) — Season: draft–awards — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Soccer (all) — ESPN core API (v2) — Season: draft–awards

## espn_soccer_season_draft_round_picks

Deprecated, removed in 0.4.0; use `espn_soccer_season_draft_rounds` instead. ESPN answers this draft route with HTTP 404.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/soccer/leagues/eng.1/seasons/{season}/draft/rounds/{round_num}/picks`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/soccer/leagues/eng.1/seasons/2024/draft/rounds/1/picks](https://sports.core.api.espn.com/v2/sports/soccer/leagues/eng.1/seasons/2024/draft/rounds/1/picks)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `eng.1` (required; no default). ESPN lists every slug (`eng.1`, `esp.1`, `uefa.champions`, ...) at https://sports.core.api.espn.com/v2/sports/soccer/leagues?limit=1000 (the default page holds 25): the slug is the path segment after `/leagues/` in each item's `$ref`. |
| `season` | `season` |  | `Y` |  | season path parameter. |
| `round_num` | `round_num` |  | `Y` |  | round_num path parameter. |

### Returns {#espn_soccer_season_draft_round_picks-returns}

**`return_parsed=True`** (default) — the output of `parse_items`; pass `return_as_pandas=True` for a `pandas.DataFrame`.

No returns table is published for this endpoint: deprecated (replaced by season_draft_rounds): draft/rounds/1/picks answers HTTP 404 for the latest draft in nba, wnba, mbb, wbb, nfl, cfb, mlb and nhl (2026-12-15).

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_soccer_season_draft_round_picks-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_soccer_season_draft_round_picks-example}

```python
espn_soccer_season_draft_round_picks(league='eng.1', season=2024, round_num='1')
```

### See Also {#espn_soccer_season_draft_round_picks-see-also}

- [`espn_soccer_season_draft_rounds`](season.md#espn_soccer_season_draft_rounds) — its replacement; this wrapper is deprecated.

## espn_soccer_season_futures

Season futures.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/soccer/leagues/eng.1/seasons/{season}/futures`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/soccer/leagues/eng.1/seasons/2024/futures](https://sports.core.api.espn.com/v2/sports/soccer/leagues/eng.1/seasons/2024/futures)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `eng.1` (required; no default). ESPN lists every slug (`eng.1`, `esp.1`, `uefa.champions`, ...) at https://sports.core.api.espn.com/v2/sports/soccer/leagues?limit=1000 (the default page holds 25): the slug is the path segment after `/leagues/` in each item's `$ref`. |
| `season` | `season` |  | `Y` |  | season path parameter. |

### Returns {#espn_soccer_season_futures-returns}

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

### Raises {#espn_soccer_season_futures-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_soccer_season_futures-example}

```python
espn_soccer_season_futures(league='eng.1', season=2024)
```

## espn_soccer_season_freeagents

Deprecated, removed in 0.4.0; use `espn_soccer_transactions` instead. ESPN answers this season route with no free agents.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/soccer/leagues/eng.1/seasons/{season}/freeagents`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/soccer/leagues/eng.1/seasons/2024/freeagents](https://sports.core.api.espn.com/v2/sports/soccer/leagues/eng.1/seasons/2024/freeagents)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `eng.1` (required; no default). ESPN lists every slug (`eng.1`, `esp.1`, `uefa.champions`, ...) at https://sports.core.api.espn.com/v2/sports/soccer/leagues?limit=1000 (the default page holds 25): the slug is the path segment after `/leagues/` in each item's `$ref`. |
| `season` | `season` |  | `Y` |  | season path parameter. |

### Returns {#espn_soccer_season_freeagents-returns}

**`return_parsed=True`** (default) — the output of `parse_items`; pass `return_as_pandas=True` for a `pandas.DataFrame`.

No returns table is published for this endpoint: deprecated: zero items in nfl, cfb, mlb, nhl (seasons 2025-2027) and HTTP 400 FreeAgent not supported in nba, wnba, mbb, wbb (2026-12-15); no rows to capture.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_soccer_season_freeagents-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_soccer_season_freeagents-example}

```python
espn_soccer_season_freeagents(league='eng.1', season=2024)
```

### See Also {#espn_soccer_season_freeagents-see-also}

- [`espn_soccer_transactions`](../site/other.md#espn_soccer_transactions) — its replacement; this wrapper is deprecated.

## espn_soccer_season_powerindex

Season power index.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/soccer/leagues/eng.1/seasons/{season}/powerindex[/{team_id}]`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/soccer/leagues/eng.1/seasons/2024/powerindex](https://sports.core.api.espn.com/v2/sports/soccer/leagues/eng.1/seasons/2024/powerindex)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `eng.1` (required; no default). ESPN lists every slug (`eng.1`, `esp.1`, `uefa.champions`, ...) at https://sports.core.api.espn.com/v2/sports/soccer/leagues?limit=1000 (the default page holds 25): the slug is the path segment after `/leagues/` in each item's `$ref`. |
| `season` | `season` |  | `Y` |  | season path parameter. |
| `team_id` | `team_id` |  |  | `Y` | team_id path parameter. |

### Returns {#espn_soccer_season_powerindex-returns}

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

### Raises {#espn_soccer_season_powerindex-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_soccer_season_powerindex-example}

```python
espn_soccer_season_powerindex(league='eng.1', season=2024)
```

## espn_soccer_season_powerindex_leaders

Season power index leaders.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/soccer/leagues/eng.1/seasons/{season}/powerindex/leaders`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/soccer/leagues/eng.1/seasons/2024/powerindex/leaders](https://sports.core.api.espn.com/v2/sports/soccer/leagues/eng.1/seasons/2024/powerindex/leaders)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `eng.1` (required; no default). ESPN lists every slug (`eng.1`, `esp.1`, `uefa.champions`, ...) at https://sports.core.api.espn.com/v2/sports/soccer/leagues?limit=1000 (the default page holds 25): the slug is the path segment after `/leagues/` in each item's `$ref`. |
| `season` | `season` |  | `Y` |  | season path parameter. |

### Returns {#espn_soccer_season_powerindex_leaders-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `display_name` | String | Human-readable label for the power-index category the leaders are ranked on (e.g., "BPI Leader"). |
| `leaders` | String | JSON-encoded list of the top teams for this power-index category, each with a display value, short display value (such as a win-loss record), numeric value, and a team reference link. |
| `name` | String | Short machine-readable identifier of the power-index category (e.g., "bpi"). |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_soccer_season_powerindex_leaders-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_soccer_season_powerindex_leaders-example}

```python
espn_soccer_season_powerindex_leaders(league='eng.1', season=2024)
```

## espn_soccer_season_awards

Season awards.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/soccer/leagues/eng.1/seasons/{season}/awards`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/soccer/leagues/eng.1/seasons/2024/awards?limit=200](https://sports.core.api.espn.com/v2/sports/soccer/leagues/eng.1/seasons/2024/awards?limit=200)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `eng.1` (required; no default). ESPN lists every slug (`eng.1`, `esp.1`, `uefa.champions`, ...) at https://sports.core.api.espn.com/v2/sports/soccer/leagues?limit=1000 (the default page holds 25): the slug is the path segment after `/leagues/` in each item's `$ref`. |
| `season` | `season` |  | `Y` |  | season path parameter. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_soccer_season_awards-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API season award resource (e.g., the NBA MVP) for the season that this row links to. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_soccer_season_awards-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_soccer_season_awards-example}

```python
espn_soccer_season_awards(league='eng.1', season=2024)
```
