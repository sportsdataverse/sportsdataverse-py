---
title: Champion Data (netball, rugby league) — Champion Data match centres (mc.championdata.com; runtime only, no key)
sidebar_label: Champion Data match centres (mc.championdata.com; runtime only, no key)
description: "Champion Data (netball, rugby league) — Champion Data match centres (mc.championdata.com; runtime only, no key) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 10
toc_max_heading_level: 2
---
# Champion Data (netball, rugby league) — Champion Data match centres (mc.championdata.com; runtime only, no key)

`sportsdataverse.providers.champion_data` — 4 endpoints.

> **Note:** Runtime only: each call sends one GET to the files behind Champion Data's embedded match centres. They are undocumented, so sdv-py publishes no data from them and ships no bulk tooling. Requests from one process are spaced at least half a second apart. No key.

> **Note:** A `competition_id` is one league and season: Super Netball and international netball, the NRL and the NRLW. Start at `champion_data_competitions`.

**See also** (this API family):

- [Champion Data](https://www.championdata.com/) — the statistics company behind these match centres

## champion_data_competitions

Every netball and rugby league competition with its id and season.

**Endpoint URL:** `GET https://mc.championdata.com/data/competitions.json`

**Valid URL:** [https://mc.championdata.com/data/competitions.json](https://mc.championdata.com/data/competitions.json)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#champion_data_competitions-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `competition_id` | Int64 | Champion Data competition id (one league and season). |
| `competition_name` | String | Name of the competition. |
| `season` | Int64 | Season year, such as 2026. |
| `rounds` | Int64 | Rounds in the competition. |
| `regulation_periods` | Int64 | Periods in regulation time. |
| `regulation_period_seconds` | Int64 | Length of a regulation period in seconds. |
| `extra_time_period_seconds` | Int64 | Length of an extra-time period in seconds. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#champion_data_competitions-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such competition or match. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#champion_data_competitions-example}

```python
champion_data_competitions()
```

## champion_data_fixture

A competition's matches with scores, venue and status.

**Endpoint URL:** `GET https://mc.championdata.com/data/{competition_id}/fixture.json`

**Valid URL:** [https://mc.championdata.com/data/12949/fixture.json](https://mc.championdata.com/data/12949/fixture.json)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `competition_id` | `competition_id` |  | `Y` |  | Competition id (one league and season), from ``champion_data_competitions``. |

### Returns {#champion_data_fixture-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `match_id` | Int64 | Champion Data match id. |
| `round` | Int64 | Round number of the match. |
| `match_number` | Int64 | Order of the match in the round. |
| `match_type` | String | H for a home-and-away match, F for a final. |
| `final_code` | String | Code of the final; null outside the finals. |
| `status` | String | State of the match, such as scheduled or complete. |
| `start_time` | Datetime | Start of the match, UTC. |
| `periods_completed` | Int64 | Periods played so far. |
| `home_squad_id` | Int64 | Champion Data id of the home team. |
| `home_squad_name` | String | Name of the home team. |
| `home_squad_code` | String | Three-letter code of the home team. |
| `home_score` | Int64 | Points scored by the home team. |
| `away_squad_id` | Int64 | Champion Data id of the away team. |
| `away_squad_name` | String | Name of the away team. |
| `away_squad_code` | String | Three-letter code of the away team. |
| `away_score` | Int64 | Points scored by the away team. |
| `venue_id` | Int64 | Champion Data venue id. |
| `venue_name` | String | Name of the venue. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#champion_data_fixture-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such competition or match. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#champion_data_fixture-example}

```python
champion_data_fixture(competition_id=12949)
```

## champion_data_player_stats

A match's player statistics, for the match and by period, one row per statistic.

**Endpoint URL:** `GET https://mc.championdata.com/data/{competition_id}/{match_id}.json`

**Valid URL:** [https://mc.championdata.com/data/12949/129490101.json](https://mc.championdata.com/data/12949/129490101.json)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `competition_id` | `competition_id` |  | `Y` |  | Competition id (one league and season), from ``champion_data_competitions``. |
| `match_id` | `match_id` |  | `Y` |  | Match id, from ``champion_data_fixture``. |

### Returns {#champion_data_player_stats-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `match_id` | Int64 | Champion Data match id. |
| `squad_id` | Int64 | Champion Data team id. |
| `squad_name` | String | Name of the team. |
| `player_id` | Int64 | Champion Data player id. |
| `player_name` | String | Player's name as the feed displays it. |
| `jersey` | Int64 | Jersey number; null in netball. |
| `position` | String | Position the player started in; null for the bench. |
| `period` | Int64 | Period number; null for the whole match. |
| `stat` | String | Name of the statistic. |
| `value` | Float64 | Value of the statistic. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#champion_data_player_stats-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such competition or match. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#champion_data_player_stats-example}

```python
champion_data_player_stats(competition_id=12949, match_id=129490101)
```

## champion_data_score_flow

A match's scores in order, with period, time and scorer.

**Endpoint URL:** `GET https://mc.championdata.com/data/{competition_id}/{match_id}.json`

**Valid URL:** [https://mc.championdata.com/data/12949/129490101.json](https://mc.championdata.com/data/12949/129490101.json)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `competition_id` | `competition_id` |  | `Y` |  | Competition id (one league and season), from ``champion_data_competitions``. |
| `match_id` | `match_id` |  | `Y` |  | Match id, from ``champion_data_fixture``. |

### Returns {#champion_data_score_flow-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `match_id` | Int64 | Champion Data match id. |
| `score_number` | Int64 | Order of the score in the match, from 1. |
| `period` | Int64 | Period the score came in. |
| `period_seconds` | Int64 | Seconds into the period. |
| `squad_id` | Int64 | Champion Data team id. |
| `player_id` | Int64 | Champion Data player id. |
| `score_type` | String | Kind of score, such as goal, miss or 2pt Goal. |
| `points` | Int64 | Points scored; 0 for a miss. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#champion_data_score_flow-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such competition or match. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#champion_data_score_flow-example}

```python
champion_data_score_flow(competition_id=12949, match_id=129490101)
```
