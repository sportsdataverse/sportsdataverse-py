---
title: "Golf — ESPN core API (v2) — Player"
sidebar_label: "Player"
sidebar_position: 2
description: "Golf — ESPN core API (v2) — Player — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Golf — ESPN core API (v2) — Player

## espn_golf_players_index

Athletes index.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/athletes`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/athletes?active=true&limit=100&page=1](https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/athletes?active=true&limit=100&page=1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `pga` (required; no default). One of `pga`, `lpga`, `liv`, `eur`, `champions-tour`, `ntw` (Korn Ferry), `tgl`, `wtgl`, `mens-olympics-golf` or `womens-olympics-golf`: the ten https://sports.core.api.espn.com/v2/sports/golf/leagues lists. |
| `active` | `active` |  |  | `Y` | True for active athletes only, False for inactive ones, None to send no filter (every athlete). The NBA, NFL, MLB, NHL, men's and women's college basketball and hockey, college football and golf take it and default to True. Soccer, the CFL, UFL, XFL, the WNBA, the G League, the NBL, FIBA, Olympic and summer-league basketball, and college baseball and softball answer HTTP 400 for it, so they default to None. Core v2 serves no cricket at all (those wrappers are deprecated). |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |
| `page` | `page` |  |  | `Y` | page query parameter. |

### Returns {#espn_golf_players_index-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String |  |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_golf_players_index-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_golf_players_index-example}

```python
espn_golf_players_index(league='pga')
```

## espn_golf_player_core

Athlete core.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/athletes/{athlete_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/athletes/4239](https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/athletes/4239)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `pga` (required; no default). One of `pga`, `lpga`, `liv`, `eur`, `champions-tour`, `ntw` (Korn Ferry), `tgl`, `wtgl`, `mens-olympics-golf` or `womens-olympics-golf`: the ten https://sports.core.api.espn.com/v2/sports/golf/leagues lists. |
| `athlete_id` | `athlete_id` |  | `Y` |  | athlete_id path parameter. |

### Returns {#espn_golf_player_core-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String |  |
| `active` | Boolean |  |
| `age` | Int64 |  |
| `date_of_birth` | String |  |
| `debut_year` | Int64 |  |
| `display_height` | String |  |
| `display_name` | String |  |
| `display_weight` | String |  |
| `first_name` | String |  |
| `full_name` | String |  |
| `guid` | String |  |
| `height` | Float64 |  |
| `id` | Int64 |  |
| `jersey` | String |  |
| `last_name` | String |  |
| `linked` | Boolean |  |
| `links` | String |  |
| `short_name` | String |  |
| `slug` | String |  |
| `type` | String |  |
| `uid` | String |  |
| `weight` | Float64 |  |
| `alternate_ids_sdr` | String |  |
| `birth_place_city` | String |  |
| `birth_place_state` | String |  |
| `college_$ref` | String |  |
| `college_athlete_$ref` | String |  |
| `contracts_$ref` | String |  |
| `draft_display_text` | String |  |
| `draft_pick_$ref` | String |  |
| `draft_round` | Int64 |  |
| `draft_selection` | Int64 |  |
| `draft_team_$ref` | String |  |
| `draft_year` | Int64 |  |
| `experience_years` | Int64 |  |
| `hand_abbreviation` | String |  |
| `hand_display_value` | String |  |
| `hand_type` | String |  |
| `headshot_alt` | String |  |
| `headshot_href` | String |  |
| `position_$ref` | String |  |
| `position_abbreviation` | String |  |
| `position_display_name` | String |  |
| `position_id` | Int64 |  |
| `position_leaf` | Boolean |  |
| `position_name` | String |  |
| `seasons_$ref` | String |  |
| `statistics_$ref` | String |  |
| `statisticslog_$ref` | String |  |
| `status_abbreviation` | String |  |
| `status_id` | Int64 |  |
| `status_name` | String |  |
| `status_type` | String |  |
| `team_$ref` | String |  |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_golf_player_core-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_golf_player_core-example}

```python
espn_golf_player_core(league='pga', athlete_id='4239')
```

## espn_golf_player_statisticslog

Athlete statistics log.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/athletes/{athlete_id}/statisticslog`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/athletes/4239/statisticslog](https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/athletes/4239/statisticslog)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `pga` (required; no default). One of `pga`, `lpga`, `liv`, `eur`, `champions-tour`, `ntw` (Korn Ferry), `tgl`, `wtgl`, `mens-olympics-golf` or `womens-olympics-golf`: the ten https://sports.core.api.espn.com/v2/sports/golf/leagues lists. |
| `athlete_id` | `athlete_id` |  | `Y` |  | athlete_id path parameter. |

### Returns {#espn_golf_player_statisticslog-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `statistics` | String |  |
| `season_$ref` | String |  |
| `count` | Int64 | Always null, since the statisticslog payload ships its rows under entries with no page envelope. |
| `page_count` | Int64 | Always null, since the statisticslog payload ships its rows under entries with no page envelope. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_golf_player_statisticslog-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_golf_player_statisticslog-example}

```python
espn_golf_player_statisticslog(league='pga', athlete_id='4239')
```

## espn_golf_player_seasons

Athlete seasons.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/athletes/{athlete_id}/seasons`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/athletes/4239/seasons](https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/athletes/4239/seasons)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `pga` (required; no default). One of `pga`, `lpga`, `liv`, `eur`, `champions-tour`, `ntw` (Korn Ferry), `tgl`, `wtgl`, `mens-olympics-golf` or `womens-olympics-golf`: the ten https://sports.core.api.espn.com/v2/sports/golf/leagues lists. |
| `athlete_id` | `athlete_id` |  | `Y` |  | athlete_id path parameter. |

### Returns {#espn_golf_player_seasons-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String |  |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_golf_player_seasons-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_golf_player_seasons-example}

```python
espn_golf_player_seasons(league='pga', athlete_id='4239')
```
