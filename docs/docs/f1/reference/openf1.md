---
title: Formula 1 — OpenF1 API (api.openf1.org; since 2023, CC BY-NC-SA 4.0, no key for sessions that are over)
sidebar_label: OpenF1 API (api.openf1.org; since 2023, CC BY-NC-SA 4.0, no key for sessions that are over)
description: "Formula 1 — OpenF1 API (api.openf1.org; since 2023, CC BY-NC-SA 4.0, no key for sessions that are over) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 11
toc_max_heading_level: 2
---
# Formula 1 — OpenF1 API (api.openf1.org; since 2023, CC BY-NC-SA 4.0, no key for sessions that are over)

`sportsdataverse.f1` — 18 endpoints.

> **Note:** Data from OpenF1 (https://openf1.org), an open-source project not connected to Formula 1, under CC BY-NC-SA 4.0: name OpenF1, make no commercial use, and share adaptations alike.

> **Note:** Sessions since 2023, free and without a key once they are over. A session under way needs OpenF1's paid plan, which these functions do not take.

> **Note:** OpenF1 answers a question that matches no row with HTTP 404, so that is a `NoDataError`, not an empty frame.

**See also** (this API family):

- [OpenF1](https://openf1.org/docs/) — the source, with every field documented
- [f1_schedule](https://py.sportsdataverse.org/docs/f1/) — Jolpica's Formula 1 results and standings since 1950

## openf1_meetings

Formula 1 race weekends and tests, with circuit, country and dates.

**Endpoint URL:** `GET https://api.openf1.org/v1/meetings`

**Valid URL:** [https://api.openf1.org/v1/meetings?year=2025](https://api.openf1.org/v1/meetings?year=2025)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `year` | `season` |  |  | `Y` | Season (YYYY), 2023 on. |
| `meeting_key` | `meeting_key` |  |  | `Y` | OpenF1 race weekend id from ``openf1_meetings()``, or ``latest``. |
| `country_name` | `country_name` |  |  | `Y` | Country in English, such as Singapore. |

### Returns {#openf1_meetings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `meeting_key` | Int64 | OpenF1 id of the race weekend or test. |
| `season` | Int64 | Season year, such as 2025. |
| `meeting_name` | String | Name of the race weekend. |
| `official_name` | String | Official name of the race weekend, with its sponsor. |
| `location` | String | City or place of the race weekend. |
| `country_key` | Int64 | OpenF1 id of the country. |
| `country_code` | String | Three-letter code of the country. |
| `country_name` | String | Name of the country in English. |
| `circuit_key` | Int64 | OpenF1 id of the circuit. |
| `circuit_short_name` | String | Short name of the circuit. |
| `circuit_type` | String | Kind of circuit: Permanent, Temporary - Street or Temporary - Road. |
| `date_start` | Datetime | Start of the weekend, UTC. |
| `date_end` | Datetime | End of the weekend, UTC. |
| `gmt_offset` | String | Local time at the circuit minus UTC, as hours, minutes and seconds. |
| `is_cancelled` | Boolean | True when it was cancelled. |
| `circuit_info_url` | String | Address of MultiViewer's file with the circuit's corners and outline. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#openf1_meetings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No row matches the arguments, such as a session OpenF1 has not, or a championship asked of a session that is not a race. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument OpenF1 rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a session under way, a rate limit, a server error, or an answer that is not JSON. |

### Example {#openf1_meetings-example}

```python
openf1_meetings(season=2025)
```

## openf1_sessions

Formula 1 practice, qualifying, sprint and race sessions, with circuit and times.

**Endpoint URL:** `GET https://api.openf1.org/v1/sessions`

**Valid URL:** [https://api.openf1.org/v1/sessions?year=2025&session_name=Race](https://api.openf1.org/v1/sessions?year=2025&session_name=Race)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `year` | `season` |  |  | `Y` | Season (YYYY), 2023 on. |
| `meeting_key` | `meeting_key` |  |  | `Y` | OpenF1 race weekend id from ``openf1_meetings()``, or ``latest``. |
| `session_key` | `session_key` |  |  | `Y` | OpenF1 session id from ``openf1_sessions()``, or ``latest``. |
| `session_name` | `session_name` |  |  | `Y` | Name of the session, such as ``Practice 1``, ``Qualifying``, ``Sprint`` or ``Race``. |
| `country_name` | `country_name` |  |  | `Y` | Country in English, such as Singapore. |

### Returns {#openf1_sessions-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `session_key` | Int64 | OpenF1 id of the session. |
| `meeting_key` | Int64 | OpenF1 id of the race weekend or test. |
| `season` | Int64 | Season year, such as 2025. |
| `session_type` | String | Kind of session: Practice, Qualifying or Race. |
| `session_name` | String | Name of the session, such as Practice 1, Sprint or Race. |
| `date_start` | Datetime | Start of the session, UTC. |
| `date_end` | Datetime | End of the session, UTC. |
| `gmt_offset` | String | Local time at the circuit minus UTC, as hours, minutes and seconds. |
| `location` | String | City or place of the race weekend. |
| `country_key` | Int64 | OpenF1 id of the country. |
| `country_code` | String | Three-letter code of the country. |
| `country_name` | String | Name of the country in English. |
| `circuit_key` | Int64 | OpenF1 id of the circuit. |
| `circuit_short_name` | String | Short name of the circuit. |
| `is_cancelled` | Boolean | True when it was cancelled. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#openf1_sessions-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No row matches the arguments, such as a session OpenF1 has not, or a championship asked of a session that is not a race. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument OpenF1 rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a session under way, a rate limit, a server error, or an answer that is not JSON. |

### Example {#openf1_sessions-example}

```python
openf1_sessions(season=2025, session_name='Race')
```

## openf1_drivers

The drivers in a session, with number, code, team and team color.

**Endpoint URL:** `GET https://api.openf1.org/v1/drivers`

**Valid URL:** [https://api.openf1.org/v1/drivers?session_key=9839](https://api.openf1.org/v1/drivers?session_key=9839)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `session_key` | `session_key` |  | `Y` |  | OpenF1 session id from ``openf1_sessions()``, or ``latest``. |
| `driver_number` | `driver_number` |  |  | `Y` | Car number of the driver. |

### Returns {#openf1_drivers-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `session_key` | Int64 | OpenF1 id of the session. |
| `meeting_key` | Int64 | OpenF1 id of the race weekend or test. |
| `driver_number` | Int64 | Car number of the driver. |
| `full_name` | String | Full name of the driver, family name in capitals. |
| `first_name` | String | First name of the driver. |
| `last_name` | String | Family name of the driver. |
| `broadcast_name` | String | Name of the driver as shown on television. |
| `acronym` | String | Three-letter code of the driver. |
| `team_name` | String | Name of the driver's team. |
| `team_color` | String | Color of the team as six hexadecimal digits, without the number sign. |
| `headshot_url` | String | Address of the driver's photo. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#openf1_drivers-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No row matches the arguments, such as a session OpenF1 has not, or a championship asked of a session that is not a race. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument OpenF1 rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a session under way, a rate limit, a server error, or an answer that is not JSON. |

### Example {#openf1_drivers-example}

```python
openf1_drivers(session_key=9839)
```

## openf1_session_result

A session's classification: position, laps, points, time and gap, and each part of qualifying.

**Endpoint URL:** `GET https://api.openf1.org/v1/session_result`

**Valid URL:** [https://api.openf1.org/v1/session_result?session_key=9839](https://api.openf1.org/v1/session_result?session_key=9839)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `session_key` | `session_key` |  | `Y` |  | OpenF1 session id from ``openf1_sessions()``, or ``latest``. |
| `driver_number` | `driver_number` |  |  | `Y` | Car number of the driver. |

### Returns {#openf1_session_result-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `session_key` | Int64 | OpenF1 id of the session. |
| `meeting_key` | Int64 | OpenF1 id of the race weekend or test. |
| `position` | Int64 | Final position in the session; null for a driver who is not classified. |
| `driver_number` | Int64 | Car number of the driver. |
| `laps` | Int64 | Laps the driver completed. |
| `points` | Float64 | Championship points scored in the session; null in practice and qualifying. |
| `duration` | Float64 | Best lap in practice, or total time in a race, in seconds; null in qualifying and for a lapped car. |
| `gap_to_leader` | Float64 | Gap to the first car in seconds; null in qualifying and for a lapped car. |
| `laps_behind` | Int64 | Laps behind the winner; null for a car on the lead lap. |
| `q1_duration` | Float64 | Best lap of the first part of qualifying, in seconds. |
| `q2_duration` | Float64 | Best lap of the second part of qualifying, in seconds; null for a driver who was out. |
| `q3_duration` | Float64 | Best lap of the third part of qualifying, in seconds; null for a driver who was out. |
| `q1_gap` | Float64 | Gap to the best lap of the first part of qualifying, in seconds. |
| `q2_gap` | Float64 | Gap to the best lap of the second part of qualifying, in seconds. |
| `q3_gap` | Float64 | Gap to the best lap of the third part of qualifying, in seconds. |
| `did_not_finish` | Boolean | True for a driver who did not finish. |
| `did_not_start` | Boolean | True for a driver who did not start. |
| `disqualified` | Boolean | True for a driver who was disqualified. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#openf1_session_result-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No row matches the arguments, such as a session OpenF1 has not, or a championship asked of a session that is not a race. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument OpenF1 rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a session under way, a rate limit, a server error, or an answer that is not JSON. |

### Example {#openf1_session_result-example}

```python
openf1_session_result(session_key=9839)
```

## openf1_starting_grid

The starting grid of a race, filed under the qualifying session that set it.

**Endpoint URL:** `GET https://api.openf1.org/v1/starting_grid`

**Valid URL:** [https://api.openf1.org/v1/starting_grid?session_key=9835](https://api.openf1.org/v1/starting_grid?session_key=9835)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `session_key` | `session_key` |  | `Y` |  | OpenF1 id of the qualifying session, not of the race. |
| `driver_number` | `driver_number` |  |  | `Y` | Car number of the driver. |

### Returns {#openf1_starting_grid-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `session_key` | Int64 | OpenF1 id of the session. |
| `meeting_key` | Int64 | OpenF1 id of the race weekend or test. |
| `position` | Int64 | Place on the grid, from 1. |
| `driver_number` | Int64 | Car number of the driver. |
| `lap_duration` | Float64 | Qualifying lap that set the place, in seconds. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#openf1_starting_grid-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No row matches the arguments, such as a session OpenF1 has not, or a championship asked of a session that is not a race. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument OpenF1 rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a session under way, a rate limit, a server error, or an answer that is not JSON. |

### Example {#openf1_starting_grid-example}

```python
openf1_starting_grid(session_key=9835)
```

## openf1_laps

Lap and sector times, speeds and mini-sectors of each driver.

**Endpoint URL:** `GET https://api.openf1.org/v1/laps`

**Valid URL:** [https://api.openf1.org/v1/laps?session_key=9839&driver_number=4](https://api.openf1.org/v1/laps?session_key=9839&driver_number=4)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `session_key` | `session_key` |  | `Y` |  | OpenF1 session id from ``openf1_sessions()``, or ``latest``. |
| `driver_number` | `driver_number` |  |  | `Y` | Car number of the driver. |
| `lap_number` | `lap_number` |  |  | `Y` | Only this lap. |

### Returns {#openf1_laps-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `session_key` | Int64 | OpenF1 id of the session. |
| `meeting_key` | Int64 | OpenF1 id of the race weekend or test. |
| `driver_number` | Int64 | Car number of the driver. |
| `lap_number` | Int64 | Number of the lap, from 1. |
| `date_start` | Datetime | Start of the lap, UTC; approximate, and null where it is not known. |
| `lap_duration` | Float64 | Time of the lap in seconds; null where it was not timed. |
| `duration_sector_1` | Float64 | Time of the first sector in seconds. |
| `duration_sector_2` | Float64 | Time of the second sector in seconds. |
| `duration_sector_3` | Float64 | Time of the third sector in seconds. |
| `i1_speed` | Int64 | Speed at the first timing point, in km/h. |
| `i2_speed` | Int64 | Speed at the second timing point, in km/h. |
| `speed_trap` | Int64 | Speed at the speed trap, in km/h. |
| `is_pit_out_lap` | Boolean | True for a lap that began in the pit lane. |
| `segments_sector_1` | List | Codes of the mini-sectors of the first sector: 0 none, 2048 yellow, 2049 green, 2051 purple, 2064 pit lane. |
| `segments_sector_2` | List | Codes of the mini-sectors of the second sector, as in segments_sector_1. |
| `segments_sector_3` | List | Codes of the mini-sectors of the third sector, as in segments_sector_1. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#openf1_laps-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No row matches the arguments, such as a session OpenF1 has not, or a championship asked of a session that is not a race. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument OpenF1 rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a session under way, a rate limit, a server error, or an answer that is not JSON. |

### Example {#openf1_laps-example}

```python
openf1_laps(driver_number=4, session_key=9839)
```

## openf1_stints

Tyre stints: compound, first and last lap, and age of the tyres.

**Endpoint URL:** `GET https://api.openf1.org/v1/stints`

**Valid URL:** [https://api.openf1.org/v1/stints?session_key=9839](https://api.openf1.org/v1/stints?session_key=9839)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `session_key` | `session_key` |  | `Y` |  | OpenF1 session id from ``openf1_sessions()``, or ``latest``. |
| `driver_number` | `driver_number` |  |  | `Y` | Car number of the driver. |

### Returns {#openf1_stints-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `session_key` | Int64 | OpenF1 id of the session. |
| `meeting_key` | Int64 | OpenF1 id of the race weekend or test. |
| `driver_number` | Int64 | Car number of the driver. |
| `stint_number` | Int64 | Number of the stint, from 1. |
| `lap_start` | Int64 | First lap of the stint. |
| `lap_end` | Int64 | Last lap of the stint. |
| `compound` | String | Tyre compound: SOFT, MEDIUM, HARD, INTERMEDIATE or WET. |
| `tyre_age_at_start` | Int64 | Laps the tyres had done before the stint. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#openf1_stints-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No row matches the arguments, such as a session OpenF1 has not, or a championship asked of a session that is not a race. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument OpenF1 rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a session under way, a rate limit, a server error, or an answer that is not JSON. |

### Example {#openf1_stints-example}

```python
openf1_stints(session_key=9839)
```

## openf1_pit_stops

Visits to the pit lane, with the time in the lane and the time stopped.

**Endpoint URL:** `GET https://api.openf1.org/v1/pit`

**Valid URL:** [https://api.openf1.org/v1/pit?session_key=9839](https://api.openf1.org/v1/pit?session_key=9839)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `session_key` | `session_key` |  | `Y` |  | OpenF1 session id from ``openf1_sessions()``, or ``latest``. |
| `driver_number` | `driver_number` |  |  | `Y` | Car number of the driver. |

### Returns {#openf1_pit_stops-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `session_key` | Int64 | OpenF1 id of the session. |
| `meeting_key` | Int64 | OpenF1 id of the race weekend or test. |
| `driver_number` | Int64 | Car number of the driver. |
| `lap_number` | Int64 | Lap the car came into the pit lane on. |
| `date` | Datetime | Time of the row, UTC. |
| `lane_duration` | Float64 | Time in the pit lane, in seconds. |
| `stop_duration` | Float64 | Time standing still in the pit, in seconds; null before the 2024 United States Grand Prix. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#openf1_pit_stops-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No row matches the arguments, such as a session OpenF1 has not, or a championship asked of a session that is not a race. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument OpenF1 rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a session under way, a rate limit, a server error, or an answer that is not JSON. |

### Example {#openf1_pit_stops-example}

```python
openf1_pit_stops(session_key=9839)
```

## openf1_positions

Every change of a driver's position in a session.

**Endpoint URL:** `GET https://api.openf1.org/v1/position`

**Valid URL:** [https://api.openf1.org/v1/position?session_key=9839](https://api.openf1.org/v1/position?session_key=9839)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `session_key` | `session_key` |  | `Y` |  | OpenF1 session id from ``openf1_sessions()``, or ``latest``. |
| `driver_number` | `driver_number` |  |  | `Y` | Car number of the driver. |

### Returns {#openf1_positions-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `session_key` | Int64 | OpenF1 id of the session. |
| `meeting_key` | Int64 | OpenF1 id of the race weekend or test. |
| `date` | Datetime | Time of the row, UTC. |
| `driver_number` | Int64 | Car number of the driver. |
| `position` | Int64 | Position of the driver, from 1. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#openf1_positions-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No row matches the arguments, such as a session OpenF1 has not, or a championship asked of a session that is not a race. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument OpenF1 rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a session under way, a rate limit, a server error, or an answer that is not JSON. |

### Example {#openf1_positions-example}

```python
openf1_positions(session_key=9839)
```

## openf1_intervals

Gaps to the leader and to the car ahead, about every four seconds of a race.

**Endpoint URL:** `GET https://api.openf1.org/v1/intervals`

**Valid URL:** [https://api.openf1.org/v1/intervals?session_key=9839&driver_number=4](https://api.openf1.org/v1/intervals?session_key=9839&driver_number=4)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `session_key` | `session_key` |  | `Y` |  | OpenF1 session id from ``openf1_sessions()``, or ``latest``. |
| `driver_number` | `driver_number` |  |  | `Y` | Car number of the driver. |
| `date>` | `start` |  |  | `Y` | Only rows from this time on, ISO 8601 in UTC. |
| `date<` | `end` |  |  | `Y` | Only rows up to this time, ISO 8601 in UTC. |

### Returns {#openf1_intervals-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `session_key` | Int64 | OpenF1 id of the session. |
| `meeting_key` | Int64 | OpenF1 id of the race weekend or test. |
| `date` | Datetime | Time of the row, UTC. |
| `driver_number` | Int64 | Car number of the driver. |
| `gap_to_leader` | Float64 | Gap to the leader in seconds, 0 for the leader; null for a lapped car. |
| `laps_behind_leader` | Int64 | Laps behind the leader; null for a car on the lead lap. |
| `interval` | Float64 | Gap to the car ahead in seconds, 0 for the leader; null when it is a lap or more. |
| `laps_behind_ahead` | Int64 | Laps behind the car ahead; null when it is less than one. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#openf1_intervals-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No row matches the arguments, such as a session OpenF1 has not, or a championship asked of a session that is not a race. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument OpenF1 rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a session under way, a rate limit, a server error, or an answer that is not JSON. |

### Example {#openf1_intervals-example}

```python
openf1_intervals(driver_number=4, session_key=9839)
```

## openf1_overtakes

Places gained by one driver on another in a race, pit stops and penalties included.

**Endpoint URL:** `GET https://api.openf1.org/v1/overtakes`

**Valid URL:** [https://api.openf1.org/v1/overtakes?session_key=9839](https://api.openf1.org/v1/overtakes?session_key=9839)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `session_key` | `session_key` |  | `Y` |  | OpenF1 session id from ``openf1_sessions()``, or ``latest``. |
| `overtaking_driver_number` | `overtaking_driver_number` |  |  | `Y` | Car number of the driver who gained the place. |
| `overtaken_driver_number` | `overtaken_driver_number` |  |  | `Y` | Car number of the driver who lost it. |

### Returns {#openf1_overtakes-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `session_key` | Int64 | OpenF1 id of the session. |
| `meeting_key` | Int64 | OpenF1 id of the race weekend or test. |
| `date` | Datetime | Time of the row, UTC. |
| `overtaking_driver_number` | Int64 | Car number of the driver who gained the place. |
| `overtaken_driver_number` | Int64 | Car number of the driver who lost the place. |
| `position` | Int64 | Position of the overtaking driver after the pass. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#openf1_overtakes-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No row matches the arguments, such as a session OpenF1 has not, or a championship asked of a session that is not a race. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument OpenF1 rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a session under way, a rate limit, a server error, or an answer that is not JSON. |

### Example {#openf1_overtakes-example}

```python
openf1_overtakes(session_key=9839)
```

## openf1_race_control

Messages of race control: flags, safety cars, incidents and penalties.

**Endpoint URL:** `GET https://api.openf1.org/v1/race_control`

**Valid URL:** [https://api.openf1.org/v1/race_control?session_key=9839](https://api.openf1.org/v1/race_control?session_key=9839)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `session_key` | `session_key` |  | `Y` |  | OpenF1 session id from ``openf1_sessions()``, or ``latest``. |
| `driver_number` | `driver_number` |  |  | `Y` | Car number of the driver. |
| `flag` | `flag` |  |  | `Y` | Flag, such as ``YELLOW``, ``RED`` or ``CHEQUERED``. |
| `category` | `category` |  |  | `Y` | Category, such as ``Flag``, ``SafetyCar`` or ``CarEvent``. |

### Returns {#openf1_race_control-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `session_key` | Int64 | OpenF1 id of the session. |
| `meeting_key` | Int64 | OpenF1 id of the race weekend or test. |
| `date` | Datetime | Time of the row, UTC. |
| `lap_number` | Int64 | Lap the message was sent on. |
| `category` | String | Kind of message, such as Flag, SafetyCar or CarEvent. |
| `flag` | String | Flag shown, such as YELLOW or CHEQUERED; null for another message. |
| `scope` | String | What the message is about: Track, Driver or Sector. |
| `sector` | Int64 | Marshalling sector the message is about. |
| `driver_number` | Int64 | Car number of the driver the message is about; null when it names none. |
| `qualifying_phase` | Int64 | Part of qualifying the message was sent in, 1 to 3. |
| `message` | String | Text of the message. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#openf1_race_control-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No row matches the arguments, such as a session OpenF1 has not, or a championship asked of a session that is not a race. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument OpenF1 rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a session under way, a rate limit, a server error, or an answer that is not JSON. |

### Example {#openf1_race_control-example}

```python
openf1_race_control(session_key=9839)
```

## openf1_weather

Weather at the track, minute by minute: temperatures, humidity, pressure, rain and wind.

**Endpoint URL:** `GET https://api.openf1.org/v1/weather`

**Valid URL:** [https://api.openf1.org/v1/weather?session_key=9839](https://api.openf1.org/v1/weather?session_key=9839)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `session_key` | `session_key` |  | `Y` |  | OpenF1 session id from ``openf1_sessions()``, or ``latest``. |

### Returns {#openf1_weather-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `session_key` | Int64 | OpenF1 id of the session. |
| `meeting_key` | Int64 | OpenF1 id of the race weekend or test. |
| `date` | Datetime | Time of the row, UTC. |
| `air_temperature` | Float64 | Air temperature in degrees Celsius. |
| `track_temperature` | Float64 | Track temperature in degrees Celsius. |
| `humidity` | Float64 | Relative humidity in percent. |
| `pressure` | Float64 | Air pressure in millibars. |
| `rainfall` | Float64 | Rain at the track; 0 is dry. |
| `wind_direction` | Int64 | Direction of the wind in degrees. |
| `wind_speed` | Float64 | Speed of the wind in meters per second. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#openf1_weather-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No row matches the arguments, such as a session OpenF1 has not, or a championship asked of a session that is not a race. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument OpenF1 rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a session under way, a rate limit, a server error, or an answer that is not JSON. |

### Example {#openf1_weather-example}

```python
openf1_weather(session_key=9839)
```

## openf1_team_radio

Links to the team radio messages that were broadcast.

**Endpoint URL:** `GET https://api.openf1.org/v1/team_radio`

**Valid URL:** [https://api.openf1.org/v1/team_radio?session_key=9839](https://api.openf1.org/v1/team_radio?session_key=9839)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `session_key` | `session_key` |  | `Y` |  | OpenF1 session id from ``openf1_sessions()``, or ``latest``. |
| `driver_number` | `driver_number` |  |  | `Y` | Car number of the driver. |

### Returns {#openf1_team_radio-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `session_key` | Int64 | OpenF1 id of the session. |
| `meeting_key` | Int64 | OpenF1 id of the race weekend or test. |
| `date` | Datetime | Time of the row, UTC. |
| `driver_number` | Int64 | Car number of the driver. |
| `recording_url` | String | Address of the recording, on Formula 1's own host. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#openf1_team_radio-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No row matches the arguments, such as a session OpenF1 has not, or a championship asked of a session that is not a race. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument OpenF1 rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a session under way, a rate limit, a server error, or an answer that is not JSON. |

### Example {#openf1_team_radio-example}

```python
openf1_team_radio(session_key=9839)
```

## openf1_championship_drivers

The drivers' championship before and after a race.

**Endpoint URL:** `GET https://api.openf1.org/v1/championship_drivers`

**Valid URL:** [https://api.openf1.org/v1/championship_drivers?session_key=9839](https://api.openf1.org/v1/championship_drivers?session_key=9839)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `session_key` | `session_key` |  | `Y` |  | OpenF1 session id from ``openf1_sessions()``, or ``latest``. |
| `driver_number` | `driver_number` |  |  | `Y` | Car number of the driver. |

### Returns {#openf1_championship_drivers-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `session_key` | Int64 | OpenF1 id of the session. |
| `meeting_key` | Int64 | OpenF1 id of the race weekend or test. |
| `driver_number` | Int64 | Car number of the driver. |
| `position_start` | Int64 | Championship position before the race. |
| `position_current` | Int64 | Championship position after the race, or as it stands during it. |
| `points_start` | Float64 | Championship points before the race. |
| `points_current` | Float64 | Championship points after the race, or as they stand during it. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#openf1_championship_drivers-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No row matches the arguments, such as a session OpenF1 has not, or a championship asked of a session that is not a race. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument OpenF1 rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a session under way, a rate limit, a server error, or an answer that is not JSON. |

### Example {#openf1_championship_drivers-example}

```python
openf1_championship_drivers(session_key=9839)
```

## openf1_championship_teams

The teams' championship before and after a race.

**Endpoint URL:** `GET https://api.openf1.org/v1/championship_teams`

**Valid URL:** [https://api.openf1.org/v1/championship_teams?session_key=9839](https://api.openf1.org/v1/championship_teams?session_key=9839)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `session_key` | `session_key` |  | `Y` |  | OpenF1 session id from ``openf1_sessions()``, or ``latest``. |
| `team_name` | `team_name` |  |  | `Y` | Name of the team, such as McLaren. |

### Returns {#openf1_championship_teams-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `session_key` | Int64 | OpenF1 id of the session. |
| `meeting_key` | Int64 | OpenF1 id of the race weekend or test. |
| `team_name` | String | Name of the team in the championship. |
| `position_start` | Int64 | Championship position before the race. |
| `position_current` | Int64 | Championship position after the race, or as it stands during it. |
| `points_start` | Float64 | Championship points before the race. |
| `points_current` | Float64 | Championship points after the race, or as they stand during it. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#openf1_championship_teams-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No row matches the arguments, such as a session OpenF1 has not, or a championship asked of a session that is not a race. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument OpenF1 rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a session under way, a rate limit, a server error, or an answer that is not JSON. |

### Example {#openf1_championship_teams-example}

```python
openf1_championship_teams(session_key=9839)
```

## openf1_car_data

A car's telemetry about four times a second: speed, throttle, brake, gear, engine speed and DRS.

**Endpoint URL:** `GET https://api.openf1.org/v1/car_data`

**Valid URL:** [https://api.openf1.org/v1/car_data?session_key=9839&driver_number=4&date%3E=2025-12-07T13%3A05%3A00&date%3C=2025-12-07T13%3A05%3A05](https://api.openf1.org/v1/car_data?session_key=9839&driver_number=4&date%3E=2025-12-07T13%3A05%3A00&date%3C=2025-12-07T13%3A05%3A05)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `session_key` | `session_key` |  | `Y` |  | OpenF1 session id from ``openf1_sessions()``, or ``latest``. |
| `driver_number` | `driver_number` |  | `Y` |  | Car number of the driver. |
| `date>` | `start` |  |  | `Y` | Only rows from this time on, ISO 8601 in UTC. |
| `date<` | `end` |  |  | `Y` | Only rows up to this time, ISO 8601 in UTC. |

### Returns {#openf1_car_data-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `session_key` | Int64 | OpenF1 id of the session. |
| `meeting_key` | Int64 | OpenF1 id of the race weekend or test. |
| `date` | Datetime | Time of the row, UTC. |
| `driver_number` | Int64 | Car number of the driver. |
| `speed` | Int64 | Speed of the car in km/h. |
| `rpm` | Int64 | Engine speed in revolutions per minute. |
| `gear` | Int64 | Gear the car is in, 1 to 8; 0 is neutral. |
| `throttle` | Int64 | Throttle in percent. |
| `brake` | Int64 | Brake, 100 when it is pressed and 0 when it is not. |
| `drs` | Int64 | DRS code: 0 or 1 off, 8 allowed at the next zone, 10, 12 or 14 on. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#openf1_car_data-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No row matches the arguments, such as a session OpenF1 has not, or a championship asked of a session that is not a race. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument OpenF1 rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a session under way, a rate limit, a server error, or an answer that is not JSON. |

### Example {#openf1_car_data-example}

```python
openf1_car_data(driver_number=4, end='2025-12-07T13:05:05', session_key=9839, start='2025-12-07T13:05:00')
```

## openf1_location

A car's place on the track about four times a second, in the circuit's own coordinates.

**Endpoint URL:** `GET https://api.openf1.org/v1/location`

**Valid URL:** [https://api.openf1.org/v1/location?session_key=9839&driver_number=4&date%3E=2025-12-07T13%3A05%3A00&date%3C=2025-12-07T13%3A05%3A05](https://api.openf1.org/v1/location?session_key=9839&driver_number=4&date%3E=2025-12-07T13%3A05%3A00&date%3C=2025-12-07T13%3A05%3A05)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `session_key` | `session_key` |  | `Y` |  | OpenF1 session id from ``openf1_sessions()``, or ``latest``. |
| `driver_number` | `driver_number` |  | `Y` |  | Car number of the driver. |
| `date>` | `start` |  |  | `Y` | Only rows from this time on, ISO 8601 in UTC. |
| `date<` | `end` |  |  | `Y` | Only rows up to this time, ISO 8601 in UTC. |

### Returns {#openf1_location-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `session_key` | Int64 | OpenF1 id of the session. |
| `meeting_key` | Int64 | OpenF1 id of the race weekend or test. |
| `date` | Datetime | Time of the row, UTC. |
| `driver_number` | Int64 | Car number of the driver. |
| `x` | Int64 | First coordinate of the car, in the circuit's own system. |
| `y` | Int64 | Second coordinate of the car, in the circuit's own system. |
| `z` | Int64 | Height of the car, in the circuit's own system. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#openf1_location-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No row matches the arguments, such as a session OpenF1 has not, or a championship asked of a session that is not a race. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument OpenF1 rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a session under way, a rate limit, a server error, or an answer that is not JSON. |

### Example {#openf1_location-example}

```python
openf1_location(driver_number=4, end='2025-12-07T13:05:05', session_key=9839, start='2025-12-07T13:05:00')
```
