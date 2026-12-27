---
title: Racing (F1, IndyCar, NASCAR) — IndyCar results (www.indycar.com/api/results; runtime only, no key)
sidebar_label: IndyCar results (www.indycar.com/api/results; runtime only, no key)
description: "Racing (F1, IndyCar, NASCAR) — IndyCar results (www.indycar.com/api/results; runtime only, no key) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 11
toc_max_heading_level: 2
---
# Racing (F1, IndyCar, NASCAR) — IndyCar results (www.indycar.com/api/results; runtime only, no key)

`sportsdataverse.racing` — 6 endpoints.

> **Note:** Runtime only: each call sends one GET to the JSON routes behind indycar.com's Results and Standings pages. The routes are undocumented and the site's terms do not allow bulk collection, so sdv-py publishes no data from them and ships no bulk tooling. Requests from one process are spaced at least half a second apart. No key.

> **Note:** Start at `indycar_sessions`: its `session_id` is what `indycar_session_results` takes. Seasons start in 1996; `indycar_race_winners` goes back further.

**See also** (this API family):

- [IndyCar results](https://www.indycar.com/results) — the league's results and standings pages
- [espn_racing_scoreboard](https://py.sportsdataverse.org/docs/racing/) — ESPN's racing scoreboards (league irl)

## indycar_sessions

Every practice, qualifying and race session since 1996 with its event and the session_id the results function takes.

**Endpoint URL:** `GET https://www.indycar.com/api/results/SeasonDropDown`

**Valid URL:** [https://www.indycar.com/api/results/SeasonDropDown?id=b856a4f1-e85c-4fac-8c36-fd58d962227a](https://www.indycar.com/api/results/SeasonDropDown?id=b856a4f1-e85c-4fac-8c36-fd58d962227a)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `id` | `series_id` |  |  | `Y` | Series id; the default is the NTT IndyCar Series. |

### Returns {#indycar_sessions-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `event_id` | Int64 | IndyCar event (race weekend) id. |
| `event_name` | String | Name of the event. |
| `session_id` | Int64 | IndyCar session id, the key of indycar_session_results. |
| `session_name` | String | Name of the session, such as Race or Final Practice. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#indycar_sessions-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#indycar_sessions-example}

```python
indycar_sessions()
```

## indycar_session_results

One session's classification: one row per car with laps, speeds, laps led, pit stops, status and points.

**Endpoint URL:** `GET https://www.indycar.com/api/results/EventsSessionDetails`

**Valid URL:** [https://www.indycar.com/api/results/EventsSessionDetails?id=6732](https://www.indycar.com/api/results/EventsSessionDetails?id=6732)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `id` | `session_id` |  | `Y` |  | Session id, from ``indycar_sessions``. |

### Returns {#indycar_session_results-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `session_id` | Int64 | IndyCar session id, the key of indycar_session_results. |
| `event_name` | String | Name of the event. |
| `session_name` | String | Name of the session, such as Race or Final Practice. |
| `session_type` | String | R race, Q qualifying, P practice. |
| `session_date` | Date | Date of the session. |
| `track_type` | String | S street course, R road course, O oval, I Indianapolis Motor Speedway. |
| `position` | Int64 | Finishing position in the session. |
| `start_position` | Int64 | Starting position in the race. |
| `driver_id` | Int64 | IndyCar id of the driver. |
| `driver_name` | String | Driver's full name. |
| `car_number` | String | Car number as text. |
| `team_name` | String | Name of the racing team. |
| `laps_completed` | Int64 | Laps the car completed. |
| `laps_down` | Int64 | Laps behind the winner. |
| `elapsed_time` | String | Total time as HH:MM:SS.ffff. |
| `difference` | String | Gap to the leader in seconds, or in laps, as published. |
| `best_lap_time` | String | Best lap as MM:SS.ffff. |
| `best_speed` | Float64 | Speed of the best lap in mph. |
| `best_lap_number` | Int64 | Lap on which the best lap was set; practice and qualifying only. |
| `average_speed` | Float64 | Average speed in mph. |
| `qualifying_lap_1` | Float64 | Speed of qualifying lap 1 in mph; Indianapolis-style qualifying only. |
| `qualifying_lap_2` | Float64 | Speed of qualifying lap 2 in mph; Indianapolis-style qualifying only. |
| `qualifying_lap_3` | Float64 | Speed of qualifying lap 3 in mph; Indianapolis-style qualifying only. |
| `qualifying_lap_4` | Float64 | Speed of qualifying lap 4 in mph; Indianapolis-style qualifying only. |
| `times_led` | Int64 | Separate times the driver took the lead. |
| `laps_led` | Int64 | Laps the driver led. |
| `pit_stops` | Int64 | Pit stops made in the race. |
| `status` | String | Running at the end, or why the car stopped. |
| `points_earned` | Int64 | Championship points earned in the session. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#indycar_session_results-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#indycar_session_results-example}

```python
indycar_session_results(session_id=6732)
```

## indycar_drivers

A season's drivers with wins, poles, top fives, best finish and points position.

**Endpoint URL:** `GET https://www.indycar.com/api/results/DriversByYear`

**Valid URL:** [https://www.indycar.com/api/results/DriversByYear?year=2026&id=b856a4f1-e85c-4fac-8c36-fd58d962227a](https://www.indycar.com/api/results/DriversByYear?year=2026&id=b856a4f1-e85c-4fac-8c36-fd58d962227a)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `year` | `season` |  | `Y` |  | Season (YYYY). |
| `id` | `series_id` |  |  | `Y` | Series id; the default is the NTT IndyCar Series. |

### Returns {#indycar_drivers-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `position` | Int64 | Position in the points standings. |
| `driver_id` | Int64 | IndyCar id of the driver. |
| `first_name` | String | Driver's first name. |
| `last_name` | String | Driver's last name. |
| `wins` | Int64 | Races won this season. |
| `poles` | Int64 | Poles won this season. |
| `top_5` | Int64 | Top-five finishes this season. |
| `best_finish` | Int64 | Best finish of the season. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#indycar_drivers-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#indycar_drivers-example}

```python
indycar_drivers(season=2026)
```

## indycar_standings

A season's points standings: one row per driver.

**Endpoint URL:** `GET https://www.indycar.com/api/results/YearPointSummary`

**Valid URL:** [https://www.indycar.com/api/results/YearPointSummary?year=2026&id=b856a4f1-e85c-4fac-8c36-fd58d962227a](https://www.indycar.com/api/results/YearPointSummary?year=2026&id=b856a4f1-e85c-4fac-8c36-fd58d962227a)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `year` | `season` |  | `Y` |  | Season (YYYY). |
| `id` | `series_id` |  |  | `Y` | Series id; the default is the NTT IndyCar Series. |

### Returns {#indycar_standings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `position` | Int64 | Position in the points standings. |
| `driver_name` | String | Driver's full name. |
| `points` | Int64 | Championship points for the season. |
| `oval_points` | Int64 | Points scored on ovals. |
| `road_points` | Int64 | Points scored on road and street courses. |
| `wins` | Int64 | Races won this season. |
| `poles` | Int64 | Poles won this season. |
| `top_5` | Int64 | Top-five finishes this season. |
| `best_finish` | Int64 | Best finish of the season. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#indycar_standings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#indycar_standings-example}

```python
indycar_standings(season=2026)
```

## indycar_race_points

The points each driver scored in each race of a season.

**Endpoint URL:** `GET https://www.indycar.com/api/results/YearPointSummary`

**Valid URL:** [https://www.indycar.com/api/results/YearPointSummary?year=2026&id=b856a4f1-e85c-4fac-8c36-fd58d962227a](https://www.indycar.com/api/results/YearPointSummary?year=2026&id=b856a4f1-e85c-4fac-8c36-fd58d962227a)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `year` | `season` |  | `Y` |  | Season (YYYY). |
| `id` | `series_id` |  |  | `Y` | Series id; the default is the NTT IndyCar Series. |

### Returns {#indycar_race_points-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `position` | Int64 | Finishing position in the race. |
| `driver_name` | String | Driver's full name. |
| `race_number` | Int64 | Order of the race in the season, from 1. |
| `session_id` | Int64 | IndyCar session id, the key of indycar_session_results. |
| `track_abbreviation` | String | Three-letter code of the race's track. |
| `track_type` | String | S street course, R road course, O oval, I Indianapolis Motor Speedway. |
| `points` | Int64 | Championship points scored in the race. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#indycar_race_points-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#indycar_race_points-example}

```python
indycar_race_points(season=2026)
```

## indycar_race_winners

Every race winner of a season: date, track, driver, team, start position and average speed.

**Endpoint URL:** `GET https://www.indycar.com/api/results/AllTimeWinnersByYearSeries`

**Valid URL:** [https://www.indycar.com/api/results/AllTimeWinnersByYearSeries?year=2026&series=55](https://www.indycar.com/api/results/AllTimeWinnersByYearSeries?year=2026&series=55)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `year` | `season` |  | `Y` |  | Season (YYYY). |
| `series` | `series_number` |  |  | `Y` | Numeric series number, not the series id; 55 is the NTT IndyCar Series. |

### Returns {#indycar_race_winners-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `race_date` | Date | Date of the race. |
| `track_name` | String | Name of the track. |
| `track_type` | String | S street course, R road course, O oval, I Indianapolis Motor Speedway. |
| `driver_id` | Int64 | IndyCar id of the driver. |
| `driver_name` | String | Driver's full name. |
| `team_name` | String | Name of the racing team. |
| `car` | String | Chassis and engine, such as Dallara/Honda. |
| `car_number` | String | Car number as text. |
| `start_position` | Int64 | Starting position in the race. |
| `average_speed` | Float64 | Average speed in mph. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#indycar_race_winners-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#indycar_race_winners-example}

```python
indycar_race_winners(season=2026)
```
