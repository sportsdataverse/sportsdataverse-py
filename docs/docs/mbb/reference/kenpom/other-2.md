---
title: "Men's college basketball — KenPom (kenpom.com, subscription) — Other: home_court–game_attributes"
sidebar_label: "Other: home_court–game_attributes"
sidebar_position: 3
description: "Men's college basketball — KenPom (kenpom.com, subscription) — Other: home_court–game_attributes — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Men's college basketball — KenPom (kenpom.com, subscription) — Other: home_court–game_attributes

**See also** (this API family):

- [hoopR](https://hoopR.sportsdataverse.org) — R sister package; this is the port of its kp_* family
- [KenPom](https://kenpom.com) — data origin (subscription required)

## kenpom_home_court_advantage

GET /hca.php - per-team home-court advantage estimates. Port of hoopR kp_hca().

**Endpoint URL:** `GET https://kenpom.com/hca.php`

**Valid URL:** [https://kenpom.com/hca.php](https://kenpom.com/hca.php)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#kenpom_home_court_advantage-returns}

**`return_parsed=True`** (default) — A `dict` of polars DataFrames, one per HTML table on the page, keyed by the table's HTML id (a KenPom page often carries several -- `team.php` alone holds the schedule, roster, depth chart and lineup tables) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**ratings_table**

| col_name | type | description |
|---|---|---|
| `team` | String | Team-side label or team identifier. |
| `conf` | String | character. |
| `hca` | String | Hca. |
| `hca_rk` | String | Hca rk. |
| `model_inputs_based_on_last_60_home_and_road_conf_games_values_are_per_game_differences_between_home_and_road_margin_pf` | String |  |
| `model_inputs_based_on_last_60_home_and_road_conf_games_values_are_per_game_differences_between_home_and_road_margin_pf_rk` | String |  |
| `model_inputs_based_on_last_60_home_and_road_conf_games_values_are_per_game_differences_between_home_and_road_margin_pts` | String |  |
| `model_inputs_based_on_last_60_home_and_road_conf_games_values_are_per_game_differences_between_home_and_road_margin_pts_rk` | String |  |
| `model_inputs_based_on_last_60_home_and_road_conf_games_values_are_per_game_differences_between_home_and_road_margin_nst` | String |  |
| `model_inputs_based_on_last_60_home_and_road_conf_games_values_are_per_game_differences_between_home_and_road_margin_nst_rk` | String |  |
| `model_inputs_based_on_last_60_home_and_road_conf_games_values_are_per_game_differences_between_home_and_road_margin_blk` | String |  |
| `model_inputs_based_on_last_60_home_and_road_conf_games_values_are_per_game_differences_between_home_and_road_margin_blk_rk` | String |  |
| `model_inputs_based_on_last_60_home_and_road_conf_games_values_are_per_game_differences_between_home_and_road_margin_elev` | String |  |
| `model_inputs_based_on_last_60_home_and_road_conf_games_values_are_per_game_differences_between_home_and_road_margin_elev_rk` | String |  |
| `ncaa_seed` | Int64 | Ncaa seed. |

**`return_parsed=False`** — the raw page HTML (`str`).

### Raises {#kenpom_home_court_advantage-raises}

| Exception | Description |
|---|---|
| `RuntimeError` | No KenPom credentials could be resolved (pass `email=`/`password=`, or set `KENPOM_EMAIL`/`KENPOM_PW`), or kenpom.com rejected them. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Also kenpom.com's login page (the session expired or another login replaced it; the cached session is dropped, so the next call logs in again), or its subscribers-only notice (the account is logged in but its subscription has lapsed; the session is kept, so renew the subscription or use another account). |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#kenpom_home_court_advantage-example}

```python
kenpom_home_court_advantage()
```

## kenpom_arenas

GET /arenas.php - arena reference (name, capacity, average attendance) by team. Port of hoopR kp_arenas().

**Endpoint URL:** `GET https://kenpom.com/arenas.php`

**Valid URL:** [https://kenpom.com/arenas.php?y=2025](https://kenpom.com/arenas.php?y=2025)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `y` | `year` |  | `Y` |  | Season as a 4-digit ENDING year. |

### Returns {#kenpom_arenas-returns}

**`return_parsed=True`** (default) — A `dict` of polars DataFrames, one per HTML table on the page, keyed by the table's HTML id (a KenPom page often carries several -- `team.php` alone holds the schedule, roster, depth chart and lineup tables) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**ratings_table**

| col_name | type | description |
|---|---|---|
| `column_0` | Int64 |  |
| `team` | String | Team-side label or team identifier. |
| `conf` | String | character. |
| `arena` | String | Arena. |
| `alternate` | Float64 | Alternate. |
| `ncaa_seed` | Int64 | Ncaa seed. |

**`return_parsed=False`** — the raw page HTML (`str`).

### Raises {#kenpom_arenas-raises}

| Exception | Description |
|---|---|
| `RuntimeError` | No KenPom credentials could be resolved (pass `email=`/`password=`, or set `KENPOM_EMAIL`/`KENPOM_PW`), or kenpom.com rejected them. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Also kenpom.com's login page (the session expired or another login replaced it; the cached session is dropped, so the next call logs in again), or its subscribers-only notice (the account is logged in but its subscription has lapsed; the session is kept, so renew the subscription or use another account). |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#kenpom_arenas-example}

```python
kenpom_arenas(year=2025)
```

## kenpom_officials

GET /officials.php - referee ratings for one season. Port of hoopR kp_officials().

**Endpoint URL:** `GET https://kenpom.com/officials.php`

**Valid URL:** [https://kenpom.com/officials.php?y=2025](https://kenpom.com/officials.php?y=2025)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `y` | `year` |  | `Y` |  | Season as a 4-digit ENDING year. |

### Returns {#kenpom_officials-returns}

**`return_parsed=True`** (default) — A `dict` of polars DataFrames, one per HTML table on the page, keyed by the table's HTML id (a KenPom page often carries several -- `team.php` alone holds the schedule, roster, depth chart and lineup tables) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**ratings_table**

| col_name | type | description |
|---|---|---|
| `column_0` | Int64 |  |
| `name_faa` | String |  |
| `rating` | Float64 | Simple Rating System (SRS) value. |
| `gms` | Int64 | Gms. |
| `last_game` | String | Last game date or score string. |
| `last_game_rk` | String |  |
| `last_game_rk_rk` | String |  |

**`return_parsed=False`** — the raw page HTML (`str`).

### Raises {#kenpom_officials-raises}

| Exception | Description |
|---|---|
| `RuntimeError` | No KenPom credentials could be resolved (pass `email=`/`password=`, or set `KENPOM_EMAIL`/`KENPOM_PW`), or kenpom.com rejected them. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Also kenpom.com's login page (the session expired or another login replaced it; the cached session is dropped, so the next call logs in again), or its subscribers-only notice (the account is logged in but its subscription has lapsed; the session is kept, so renew the subscription or use another account). |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#kenpom_officials-example}

```python
kenpom_officials(year=2025)
```

## kenpom_referee

GET /referee.php - one referee's game log and splits for a season. Port of hoopR kp_referee().

**Endpoint URL:** `GET https://kenpom.com/referee.php`

**Valid URL:** [https://kenpom.com/referee.php?r=714294&y=2025](https://kenpom.com/referee.php?r=714294&y=2025)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `r` | `referee` |  | `Y` |  | KenPom referee id - the `r=` value on an officials-table link. |
| `y` | `year` |  | `Y` |  | Season as a 4-digit ENDING year. |

### Returns {#kenpom_referee-returns}

**`return_parsed=True`** (default) — A `dict` of polars DataFrames, one per HTML table on the page, keyed by the table's HTML id (a KenPom page often carries several -- `team.php` alone holds the schedule, roster, depth chart and lineup tables) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**ratings_table**

| col_name | type | description |
|---|---|---|
| `column_0` | Int64 |  |
| `date` | String | Date in YYYY-MM-DD format. |
| `time_et` | String | Time et. |
| `game` | String | Game. |
| `location` | String | Location. |
| `venue` | String | Venue name. |
| `venue_rk` | String |  |
| `thrill_score` | Float64 | Thrill score. |

**`return_parsed=False`** — the raw page HTML (`str`).

### Raises {#kenpom_referee-raises}

| Exception | Description |
|---|---|
| `RuntimeError` | No KenPom credentials could be resolved (pass `email=`/`password=`, or set `KENPOM_EMAIL`/`KENPOM_PW`), or kenpom.com rejected them. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Also kenpom.com's login page (the session expired or another login replaced it; the cached session is dropped, so the next call logs in again), or its subscribers-only notice (the account is logged in but its subscription has lapsed; the session is kept, so renew the subscription or use another account). |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#kenpom_referee-example}

```python
kenpom_referee(referee=714294, year=2025)
```

## kenpom_game_attributes

GET /game_attrs.php - season game leaderboards by attribute (excitement, comebacks, upsets, ...). Port of hoopR kp_game_attrs().

**Endpoint URL:** `GET https://kenpom.com/game_attrs.php`

**Valid URL:** [https://kenpom.com/game_attrs.php?y=2025&s=Excitement](https://kenpom.com/game_attrs.php?y=2025&s=Excitement)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `y` | `year` |  | `Y` |  | Season as a 4-digit ENDING year. |
| `s` | `attribute` |  |  | `Y` | Attribute slug, one of Excitement, Tension, Dominance, Comeback, MinWP, FanMatch, Upsets, Busts or Window (the page's own links, 2026-12-15); KenPom answers any other slug with the current season's Excitement list. |

### Returns {#kenpom_game_attributes-returns}

**`return_parsed=True`** (default) — A `dict` of polars DataFrames, one per HTML table on the page, keyed by the table's HTML id (a KenPom page often carries several -- `team.php` alone holds the schedule, roster, depth chart and lineup tables) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**ratings_table**

| col_name | type | description |
|---|---|---|
| `column_0` | Int64 |  |
| `date` | String | Date in YYYY-MM-DD format. |
| `game` | String | Game. |
| `game_rk` | String |  |
| `location` | String | Location. |
| `location_rk` | String |  |
| `value` | Float64 | Numeric or string value field. |

**`return_parsed=False`** — the raw page HTML (`str`).

### Raises {#kenpom_game_attributes-raises}

| Exception | Description |
|---|---|
| `RuntimeError` | No KenPom credentials could be resolved (pass `email=`/`password=`, or set `KENPOM_EMAIL`/`KENPOM_PW`), or kenpom.com rejected them. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Also kenpom.com's login page (the session expired or another login replaced it; the cached session is dropped, so the next call logs in again), or its subscribers-only notice (the account is logged in but its subscription has lapsed; the session is kept, so renew the subscription or use another account). |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#kenpom_game_attributes-example}

```python
kenpom_game_attributes(year=2025, attribute='Excitement')
```
