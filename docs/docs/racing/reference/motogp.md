---
title: Racing (F1, IndyCar, NASCAR) — MotoGP results API (api.motogp.pulselive.com; runtime only, no key)
sidebar_label: MotoGP results API (api.motogp.pulselive.com; runtime only, no key)
description: "Racing (F1, IndyCar, NASCAR) — MotoGP results API (api.motogp.pulselive.com; runtime only, no key) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 12
toc_max_heading_level: 2
---
# Racing (F1, IndyCar, NASCAR) — MotoGP results API (api.motogp.pulselive.com; runtime only, no key)

`sportsdataverse.racing` — 9 endpoints.

> **Note:** Runtime only: each call sends one GET to the API behind motogp.com's results pages. It is undocumented and the site's terms do not allow bulk collection, so sdv-py publishes no data from it and ships no bulk tooling. Requests from one process are spaced at least half a second apart. No key.

> **Note:** Ids are UUID strings and change every season. The path is `motogp_seasons`, then `motogp_categories` (MotoGP, Moto2, Moto3) and `motogp_events`, then `motogp_sessions`, then `motogp_session_results`.

**See also** (this API family):

- [MotoGP results](https://www.motogp.com/en/gp-results) — the championship's results pages

## motogp_seasons

Every championship season since 1949 with the season_id the other functions take.

**Endpoint URL:** `GET https://api.motogp.pulselive.com/motogp/v1/results/seasons`

**Valid URL:** [https://api.motogp.pulselive.com/motogp/v1/results/seasons](https://api.motogp.pulselive.com/motogp/v1/results/seasons)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#motogp_seasons-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season_id` | String | Season id (UUID), the key of the season functions. |
| `season` | Int64 | Season year, such as 2026. |
| `current` | Boolean | True for the season being raced. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#motogp_seasons-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such season, event, class or session. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#motogp_seasons-example}

```python
motogp_seasons()
```

## motogp_categories

A season's classes (MotoGP, Moto2, Moto3 and their predecessors) with their ids.

**Endpoint URL:** `GET https://api.motogp.pulselive.com/motogp/v1/results/categories`

**Valid URL:** [https://api.motogp.pulselive.com/motogp/v1/results/categories?seasonUuid=e88b4e43-2209-47aa-8e83-0e0b1cedde6e](https://api.motogp.pulselive.com/motogp/v1/results/categories?seasonUuid=e88b4e43-2209-47aa-8e83-0e0b1cedde6e)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `seasonUuid` | `season_id` |  | `Y` |  | Season id, from ``motogp_seasons``. |

### Returns {#motogp_categories-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `category_id` | String | Class id (UUID); it changes every season. |
| `category_name` | String | Class name, such as MotoGP, Moto2 or Moto3. |
| `legacy_id` | Int64 | Older numeric id of the class. |
| `season_id` | String | Season id (UUID), the key of the season functions. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#motogp_categories-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such season, event, class or session. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#motogp_categories-example}

```python
motogp_categories(season_id='e88b4e43-2209-47aa-8e83-0e0b1cedde6e')
```

## motogp_events

A season's events (Grands Prix and tests): circuit, country and dates.

**Endpoint URL:** `GET https://api.motogp.pulselive.com/motogp/v1/results/events`

**Valid URL:** [https://api.motogp.pulselive.com/motogp/v1/results/events?seasonUuid=e88b4e43-2209-47aa-8e83-0e0b1cedde6e&isFinished=True](https://api.motogp.pulselive.com/motogp/v1/results/events?seasonUuid=e88b4e43-2209-47aa-8e83-0e0b1cedde6e&isFinished=True)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `seasonUuid` | `season_id` |  | `Y` |  | Season id, from ``motogp_seasons``. |
| `isFinished` | `is_finished` |  |  | `Y` | True for finished events, False for the ones to come. |

### Returns {#motogp_events-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `event_id` | String | Event id (UUID), the key of motogp_sessions and motogp_grid. |
| `season` | Int64 | Season year, such as 2026. |
| `season_id` | String | Season id (UUID), the key of the season functions. |
| `event_name` | String | Name of the event. |
| `short_name` | String | Three-letter code of the event. |
| `sponsored_name` | String | Event name with its title sponsor. |
| `date_start` | Date | First day of the event. |
| `date_end` | Date | Last day of the event. |
| `status` | String | State of the event or session, such as FINISHED. |
| `test` | Boolean | True for a test rather than a Grand Prix. |
| `circuit_id` | String | Circuit id (UUID). |
| `circuit_name` | String | Name of the circuit. |
| `circuit_place` | String | Town the circuit is in. |
| `country` | String | Country, two-letter code. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#motogp_events-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such season, event, class or session. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#motogp_events-example}

```python
motogp_events(season_id='e88b4e43-2209-47aa-8e83-0e0b1cedde6e')
```

## motogp_sessions

An event's sessions in one class, with weather and track conditions.

**Endpoint URL:** `GET https://api.motogp.pulselive.com/motogp/v1/results/sessions`

**Valid URL:** [https://api.motogp.pulselive.com/motogp/v1/results/sessions?eventUuid=f3fd8ba7-2966-46bd-8687-b92047f5e733&categoryUuid=e8c110ad-64aa-4e8e-8a86-f2f152f6a942](https://api.motogp.pulselive.com/motogp/v1/results/sessions?eventUuid=f3fd8ba7-2966-46bd-8687-b92047f5e733&categoryUuid=e8c110ad-64aa-4e8e-8a86-f2f152f6a942)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `eventUuid` | `event_id` |  | `Y` |  | Event id, from ``motogp_events``. |
| `categoryUuid` | `category_id` |  | `Y` |  | Class id, from ``motogp_categories``. |

### Returns {#motogp_sessions-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `session_id` | String | Session id (UUID), the key of motogp_session_results. |
| `event_id` | String | Event id (UUID), the key of motogp_sessions and motogp_grid. |
| `category_id` | String | Class id (UUID); it changes every season. |
| `category_name` | String | Class name, such as MotoGP, Moto2 or Moto3. |
| `session_type` | String | FP free practice, PR practice, Q qualifying, SPR sprint, WUP warm-up, RAC race. |
| `session_number` | Int64 | Number within the session type, as in Q1 and Q2; null when there is one. |
| `session_start` | Datetime | Start of the session, UTC. |
| `status` | String | State of the event or session, such as FINISHED. |
| `circuit` | String | Name of the circuit. |
| `track_condition` | String | Track condition, such as Dry or Wet. |
| `weather` | String | Weather during the session. |
| `air_temperature` | String | Air temperature in Celsius, as published with its sign. |
| `ground_temperature` | String | Track temperature in Celsius, as published with its sign. |
| `humidity` | String | Relative humidity, as published with its percent sign. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#motogp_sessions-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such season, event, class or session. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#motogp_sessions-example}

```python
motogp_sessions(category_id='e8c110ad-64aa-4e8e-8a86-f2f152f6a942', event_id='f3fd8ba7-2966-46bd-8687-b92047f5e733')
```

## motogp_session_results

A session's classification: position, rider, team, constructor, time, gap, speed and points.

**Endpoint URL:** `GET https://api.motogp.pulselive.com/motogp/v1/results/session/{session_id}/classification`

**Valid URL:** [https://api.motogp.pulselive.com/motogp/v1/results/session/656efa33-5c39-4d93-b8ef-8b669fdbec05/classification?test=False](https://api.motogp.pulselive.com/motogp/v1/results/session/656efa33-5c39-4d93-b8ef-8b669fdbec05/classification?test=False)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `session_id` | `session_id` |  | `Y` |  | Session id, from ``motogp_sessions``. |
| `test` | `test` |  |  | `Y` | True for a session of a test event. |

### Returns {#motogp_session_results-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `session_id` | String | Session id (UUID), the key of motogp_session_results. |
| `position` | Int64 | Position in the session; null for an unclassified rider. |
| `rider_id` | String | Rider id (UUID). |
| `rider_legacy_id` | Int64 | Older numeric rider id; the only one live timing carries. |
| `rider_name` | String | Rider's full name. |
| `rider_country` | String | Rider's country, two-letter code. |
| `rider_number` | Int64 | Number on the rider's bike. |
| `team_id` | String | Team id (UUID). |
| `team_name` | String | Name of the team. |
| `constructor_id` | String | Constructor id (UUID). |
| `constructor_name` | String | Constructor, such as Ducati or KTM. |
| `total_laps` | Int64 | Laps the rider completed. |
| `time` | String | Race time as MM:SS.fff; null outside races. |
| `gap_first` | String | Gap to the leader in seconds, as text. |
| `gap_previous` | String | Gap to the rider ahead in seconds, as text. |
| `laps_behind` | Int64 | Laps behind the winner. |
| `average_speed` | Float64 | Average speed in km/h. |
| `best_lap_time` | String | Rider's best lap as MM:SS.fff; practice and qualifying. |
| `best_lap_number` | Int64 | Lap on which the best lap was set. |
| `top_speed` | Float64 | Top speed in km/h; practice and qualifying. |
| `points` | Int64 | Championship points scored in the session. |
| `status` | String | INSTND for a classified rider, OUTSTND for one who was not. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#motogp_session_results-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such season, event, class or session. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#motogp_session_results-example}

```python
motogp_session_results(session_id='656efa33-5c39-4d93-b8ef-8b669fdbec05')
```

## motogp_grid

A race's starting grid with each rider's qualifying time.

**Endpoint URL:** `GET https://api.motogp.pulselive.com/motogp/v1/results/event/{event_id}/category/{category_id}/grid`

**Valid URL:** [https://api.motogp.pulselive.com/motogp/v1/results/event/f3fd8ba7-2966-46bd-8687-b92047f5e733/category/e8c110ad-64aa-4e8e-8a86-f2f152f6a942/grid](https://api.motogp.pulselive.com/motogp/v1/results/event/f3fd8ba7-2966-46bd-8687-b92047f5e733/category/e8c110ad-64aa-4e8e-8a86-f2f152f6a942/grid)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `event_id` | `event_id` |  | `Y` |  | Event id, from ``motogp_events``. |
| `category_id` | `category_id` |  | `Y` |  | Class id, from ``motogp_categories``. |

### Returns {#motogp_grid-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `event_id` | String | Event id (UUID), the key of motogp_sessions and motogp_grid. |
| `category_id` | String | Class id (UUID); it changes every season. |
| `position` | Int64 | Position on the starting grid. |
| `rider_id` | String | Rider id (UUID). |
| `rider_legacy_id` | Int64 | Older numeric rider id; the only one live timing carries. |
| `rider_name` | String | Rider's full name. |
| `rider_country` | String | Rider's country, two-letter code. |
| `team_name` | String | Name of the team. |
| `qualifying_time` | String | Qualifying lap that set the grid place. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#motogp_grid-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such season, event, class or session. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#motogp_grid-example}

```python
motogp_grid(category_id='e8c110ad-64aa-4e8e-8a86-f2f152f6a942', event_id='f3fd8ba7-2966-46bd-8687-b92047f5e733')
```

## motogp_standings

World championship standings of a season for riders, constructors or teams.

**Endpoint URL:** `GET https://api.motogp.pulselive.com/motogp/v2/results/world-standings`

**Valid URL:** [https://api.motogp.pulselive.com/motogp/v2/results/world-standings?season=e88b4e43-2209-47aa-8e83-0e0b1cedde6e&category=e8c110ad-64aa-4e8e-8a86-f2f152f6a942&type=rider](https://api.motogp.pulselive.com/motogp/v2/results/world-standings?season=e88b4e43-2209-47aa-8e83-0e0b1cedde6e&category=e8c110ad-64aa-4e8e-8a86-f2f152f6a942&type=rider)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season_id` |  | `Y` |  | Season id, from ``motogp_seasons``. |
| `category` | `category_id` |  | `Y` |  | Class id, from ``motogp_categories``. |
| `type` | `standings_type` |  |  | `Y` | Which championship: rider, constructor or team. |

### Returns {#motogp_standings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season_id` | String | Season id (UUID), the key of the season functions. |
| `category_id` | String | Class id (UUID); it changes every season. |
| `type` | String | Which championship the row belongs to: rider, constructor or team. |
| `position` | Int64 | Position in the championship. |
| `rider_id` | String | Rider id (UUID). |
| `rider_legacy_id` | Int64 | Older numeric rider id; the only one live timing carries. |
| `rider_name` | String | Rider's full name. |
| `rider_country` | String | Rider's country, two-letter code. |
| `constructor_id` | String | Constructor id (UUID). |
| `constructor_name` | String | Constructor, such as Ducati or KTM. |
| `team_name` | String | Name of the team. |
| `points` | Int64 | Championship points for the season. |
| `points_behind_first` | Int64 | Points behind the championship leader. |
| `points_behind_previous` | Int64 | Points behind the next position up. |
| `race_wins` | Int64 | Grands Prix won this season. |
| `podiums` | Int64 | Podium finishes in Grands Prix this season. |
| `sprint_wins` | Int64 | Sprints won this season. |
| `sprint_podiums` | Int64 | Podium finishes in sprints this season. |
| `position_change` | Int64 | Places gained since the previous round; negative when lost. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#motogp_standings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such season, event, class or session. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#motogp_standings-example}

```python
motogp_standings(category_id='e8c110ad-64aa-4e8e-8a86-f2f152f6a942', season_id='e88b4e43-2209-47aa-8e83-0e0b1cedde6e')
```

## motogp_riders

The current riders of every class with team, number, nationality and birth date.

**Endpoint URL:** `GET https://api.motogp.pulselive.com/motogp/v1/riders`

**Valid URL:** [https://api.motogp.pulselive.com/motogp/v1/riders](https://api.motogp.pulselive.com/motogp/v1/riders)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#motogp_riders-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `rider_id` | String | Rider id (UUID). |
| `rider_legacy_id` | Int64 | Older numeric rider id; the only one live timing carries. |
| `first_name` | String | Rider's first name. |
| `last_name` | String | Rider's last name. |
| `nickname` | String | Rider's nickname or short code. |
| `birth_date` | Date | Rider's date of birth. |
| `birth_city` | String | Town the rider was born in. |
| `country` | String | Country, two-letter code. |
| `rider_number` | Int64 | Number on the rider's bike. |
| `category_name` | String | Class name, such as MotoGP, Moto2 or Moto3. |
| `team_name` | String | Name of the team. |
| `constructor_name` | String | Constructor, such as Ducati or KTM. |
| `contract_type` | String | Official, Substitute, Wildcard or Test. |
| `in_grid` | Boolean | True for a rider on the permanent grid. |
| `start_year` | Int64 | Year of the rider's first championship start. |
| `retired` | Boolean | True for a retired rider. |
| `retired_year` | Int64 | Year the rider retired; null while active. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#motogp_riders-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such season, event, class or session. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#motogp_riders-example}

```python
motogp_riders()
```

## motogp_live_timing

The current or last session's timing board, one row per rider.

**Endpoint URL:** `GET https://api.motogp.pulselive.com/motogp/v1/timing-gateway/livetiming-lite`

**Valid URL:** [https://api.motogp.pulselive.com/motogp/v1/timing-gateway/livetiming-lite](https://api.motogp.pulselive.com/motogp/v1/timing-gateway/livetiming-lite)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#motogp_live_timing-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `category` | String | Class on the timing board. |
| `event_name` | String | Name of the event. |
| `circuit_name` | String | Name of the circuit. |
| `session_name` | String | Name of the session on the timing board. |
| `session_status` | String | Session state code; F is finished. |
| `position` | Int64 | Position on the timing board. |
| `rider_legacy_id` | Int64 | Older numeric rider id; the only one live timing carries. |
| `first_name` | String | Rider's first name. |
| `last_name` | String | Rider's last name. |
| `rider_number` | Int64 | Number on the rider's bike. |
| `rider_nation` | String | Rider's nation, three-letter code. |
| `team_name` | String | Name of the team. |
| `constructor_name` | String | Constructor, such as Ducati or KTM. |
| `best_lap_time` | String | Rider's best lap as MM:SS.fff; practice and qualifying. |
| `best_lap_number` | Int64 | Lap on which the best lap was set. |
| `last_lap_time` | String | Rider's last lap as M'SS.fff. |
| `last_lap_number` | Int64 | Number of the rider's last lap. |
| `gap_first` | String | Gap to the leader in seconds, as text. |
| `gap_previous` | String | Gap to the rider ahead in seconds, as text. |
| `on_pit` | Boolean | True when the rider is in the pits. |
| `status` | String | CL for a classified rider, NC for one who is not. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#motogp_live_timing-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such season, event, class or session. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#motogp_live_timing-example}

```python
motogp_live_timing()
```
