---
title: Racing (F1, IndyCar, NASCAR) — NASCAR results files (cf.nascar.com; runtime only, no key)
sidebar_label: NASCAR results files (cf.nascar.com; runtime only, no key)
description: "Racing (F1, IndyCar, NASCAR) — NASCAR results files (cf.nascar.com; runtime only, no key) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 10
toc_max_heading_level: 2
---
# Racing (F1, IndyCar, NASCAR) — NASCAR results files (cf.nascar.com; runtime only, no key)

`sportsdataverse.racing` — 17 endpoints.

> **Note:** Runtime only: each call sends one GET to `cf.nascar.com`, the files nascar.com and its live leaderboard read. The files are undocumented and NASCAR's terms do not allow bulk collection, so sdv-py publishes no data from them and ships no bulk tooling. Requests from one process are spaced at least half a second apart. No key.

> **Note:** Ids: `race_id` comes from `nascar_race_list`; `driver_id` joins every frame and `nascar_drivers`; `track_id` joins `nascar_tracks`. ESPN uses other ids.

> **Note:** The pit stop, leaderboard and lap average files keep a race's last state after it ends.

**See also** (this API family):

- [NASCAR.com](https://www.nascar.com/) — NASCAR's own schedule, results and leaderboard pages
- [espn_racing_scoreboard](https://py.sportsdataverse.org/docs/racing/) — ESPN's racing scoreboards (NASCAR, IndyCar, F1)

## nascar_race_list

Every race of a season in the three national series: track, distance, stages, pole, winner, margin of victory and the race_id the other functions take.

**Endpoint URL:** `GET https://cf.nascar.com/cacher/{season}/race_list_basic.json`

**Valid URL:** [https://cf.nascar.com/cacher/2026/race_list_basic.json](https://cf.nascar.com/cacher/2026/race_list_basic.json)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). |

### Returns {#nascar_race_list-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `series_id` | Int64 | 1 Cup Series, 2 second-tier series (O'Reilly Auto Parts from 2026, Xfinity before), 3 Truck Series. |
| `race_id` | Int64 | NASCAR race id, the key every race function takes. |
| `race_name` | String | Race name, sponsor included. |
| `race_type_id` | Int64 | 1 for a points race, 2 for an exhibition. |
| `track_id` | Int64 | NASCAR track id; joins nascar_tracks. |
| `track_name` | String | Name of the track. |
| `race_date` | Datetime | Scheduled date and start of the race, Eastern time, without a time zone. |
| `qualifying_date` | Datetime | Scheduled date and start of qualifying, Eastern time, without a time zone. |
| `restrictor_plate` | Boolean | True for a race run under the superspeedway power rules. |
| `scheduled_distance` | Float64 | Advertised race distance in miles. |
| `actual_distance` | Float64 | Distance run in miles, overtime included. |
| `scheduled_laps` | Int64 | Laps the race was scheduled for. |
| `actual_laps` | Int64 | Laps run, overtime included. |
| `stage_1_laps` | Int64 | Length of stage 1 in laps; 0 when the race has no stages. |
| `stage_2_laps` | Int64 | Length of stage 2 in laps; 0 when the race has no stages. |
| `stage_3_laps` | Int64 | Length of stage 3 in laps; 0 when the race has no stages. |
| `number_of_cars_in_field` | Int64 | Cars that started the race. |
| `pole_winner_driver_id` | Int64 | driver_id of the pole winner. |
| `pole_winner_speed` | Float64 | Pole speed in mph; 0 when there was no timed qualifying. |
| `winner_driver_id` | Int64 | driver_id of the race winner. |
| `number_of_lead_changes` | Int64 | Lead changes in the race. |
| `number_of_leaders` | Int64 | Different drivers who led a lap. |
| `number_of_cautions` | Int64 | Caution periods in the race. |
| `number_of_caution_laps` | Int64 | Laps run under caution. |
| `average_speed` | Float64 | Average speed of the race in mph. |
| `total_race_time` | String | Race time as H:MM:SS. |
| `margin_of_victory` | String | Winning margin in seconds, or a phrase such as Under Caution. |
| `playoff_round` | Int64 | Playoff round the race belongs to; 0 outside the playoffs. |
| `television_broadcaster` | String | Television network showing the race. |
| `radio_broadcaster` | String | Radio network carrying the race. |
| `satellite_radio_broadcaster` | String | Satellite radio service carrying the race. |
| `inspection_complete` | Boolean | True once post-race inspection has cleared the result. |
| `race_comments` | String | NASCAR's one-paragraph note on the race. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nascar_race_list-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. A race that has not run, or a season the feed does not hold. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nascar_race_list-example}

```python
nascar_race_list(season=2026)
```

## nascar_schedule

One series' season schedule with track, start time, broadcasters and, once run, the winner.

**Endpoint URL:** `GET https://cf.nascar.com/cacher/{season}/{series_id}/schedule-combined-feed.json`

**Valid URL:** [https://cf.nascar.com/cacher/2026/1/schedule-combined-feed.json](https://cf.nascar.com/cacher/2026/1/schedule-combined-feed.json)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). |
| `series_id` | `series_id` |  |  | `Y` | 1 for the Cup Series, 2 for the second-tier series (O'Reilly Auto Parts Series from 2026, Xfinity Series before), 3 for the Truck Series. |

### Returns {#nascar_schedule-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `series_id` | Int64 | 1 Cup Series, 2 second-tier series (O'Reilly Auto Parts from 2026, Xfinity before), 3 Truck Series. |
| `race_id` | Int64 | NASCAR race id, the key every race function takes. |
| `race_name` | String | Race name, sponsor included. |
| `track_id` | Int64 | NASCAR track id; joins nascar_tracks. |
| `track_name` | String | Name of the track. |
| `race_state` | String | State of the track, two letters. |
| `race_date` | Date | Scheduled date and start of the race, Eastern time, without a time zone. |
| `race_start` | Datetime | Race start, UTC. |
| `television_broadcaster` | String | Television network showing the race. |
| `radio_broadcaster` | String | Radio network carrying the race. |
| `live_stream` | String | Streaming service carrying the race. |
| `practice_1_start` | Datetime | Start of the first practice, UTC. |
| `practice_2_start` | Datetime | Start of the second practice, UTC. |
| `practice_3_start` | Datetime | Start of the third practice, UTC. |
| `qualifying_start` | Datetime | Start of qualifying, UTC. |
| `scheduled_laps` | Int64 | Laps the race was scheduled for. |
| `actual_laps` | Int64 | Laps run, overtime included. |
| `average_speed` | Float64 | Average speed of the race in mph. |
| `winner_driver_id` | Int64 | driver_id of the race winner. |
| `winner_name` | String | Race winner's name; null before the race. |
| `winner_car_number` | String | Race winner's car number. |
| `previous_winner_driver_id` | Int64 | driver_id of the last winner of this race. |
| `previous_winner_name` | String | Name of the last winner of this race. |
| `in_season_challenge` | Boolean | True for a race of the In-Season Challenge bracket. |
| `in_season_challenge_round` | String | Round of the In-Season Challenge the race decides. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nascar_schedule-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. A race that has not run, or a season the feed does not hold. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nascar_schedule-example}

```python
nascar_schedule(season=2026, series_id=1)
```

## nascar_race_results

A race's finishing order: one row per car with start, finish, laps led, status and points.

**Endpoint URL:** `GET https://cf.nascar.com/cacher/{season}/{series_id}/{race_id}/weekend-feed.json`

**Valid URL:** [https://cf.nascar.com/cacher/2026/1/5596/weekend-feed.json](https://cf.nascar.com/cacher/2026/1/5596/weekend-feed.json)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). |
| `race_id` | `race_id` |  | `Y` |  | NASCAR race id, from ``nascar_race_list``. |
| `series_id` | `series_id` |  |  | `Y` | 1 for the Cup Series, 2 for the second-tier series (O'Reilly Auto Parts Series from 2026, Xfinity Series before), 3 for the Truck Series. |

### Returns {#nascar_race_results-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `series_id` | Int64 | 1 Cup Series, 2 second-tier series (O'Reilly Auto Parts from 2026, Xfinity before), 3 Truck Series. |
| `race_id` | Int64 | NASCAR race id, the key every race function takes. |
| `result_id` | Int64 | NASCAR id of the car's result row. |
| `finishing_position` | Int64 | Finishing position; 0 for a car that did not make the race. |
| `starting_position` | Int64 | Starting position; 0 for a car that did not make the race. |
| `car_number` | String | Car number as text (05 and 5 are different cars). |
| `driver_id` | Int64 | NASCAR driver id; joins nascar_drivers. |
| `driver_name` | String | Driver's full name. |
| `driver_hometown` | String | Driver's hometown, city and state. |
| `team_id` | Int64 | NASCAR id of the racing team. |
| `team_name` | String | Name of the racing team. |
| `owner_id` | Int64 | NASCAR id of the car owner. |
| `owner_name` | String | Name of the car's listed owner. |
| `crew_chief_id` | Int64 | NASCAR id of the crew chief. |
| `crew_chief_name` | String | Name of the crew chief. |
| `car_make` | String | Make of the car: Chevrolet, Ford or Toyota. |
| `car_model` | String | Model of the car, such as Camaro or Mustang. |
| `sponsor` | String | Primary sponsor on the car. |
| `qualifying_order` | Int64 | Order in which the car went out to qualify. |
| `qualifying_position` | Int64 | Qualifying position; 0 when not set. |
| `qualifying_speed` | Float64 | Qualifying speed in mph; 0 when not recorded. |
| `laps_completed` | Int64 | Laps the car completed. |
| `laps_led` | Int64 | Laps the driver led. |
| `times_led` | Int64 | Separate times the driver took the lead. |
| `finishing_status` | String | Running at the end, or why the car stopped (Accident, Engine). |
| `laps_behind` | Int64 | Laps behind the winner at the finish. |
| `time_behind_ms` | Int64 | Time behind the winner in milliseconds, for cars on the lead lap. |
| `points_earned` | Int64 | Championship points earned in the race. |
| `playoff_points_earned` | Int64 | Playoff points earned in the race. |
| `points_position` | Int64 | Position in the points standings after the race. |
| `disqualified` | Boolean | True when the result was thrown out in inspection. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nascar_race_results-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. A race that has not run, or a season the feed does not hold. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nascar_race_results-example}

```python
nascar_race_results(race_id=5596, season=2026, series_id=1)
```

## nascar_stage_results

The top ten of each stage of a race, with the stage points.

**Endpoint URL:** `GET https://cf.nascar.com/cacher/{season}/{series_id}/{race_id}/weekend-feed.json`

**Valid URL:** [https://cf.nascar.com/cacher/2026/1/5596/weekend-feed.json](https://cf.nascar.com/cacher/2026/1/5596/weekend-feed.json)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). |
| `race_id` | `race_id` |  | `Y` |  | NASCAR race id, from ``nascar_race_list``. |
| `series_id` | `series_id` |  |  | `Y` | 1 for the Cup Series, 2 for the second-tier series (O'Reilly Auto Parts Series from 2026, Xfinity Series before), 3 for the Truck Series. |

### Returns {#nascar_stage_results-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `series_id` | Int64 | 1 Cup Series, 2 second-tier series (O'Reilly Auto Parts from 2026, Xfinity before), 3 Truck Series. |
| `race_id` | Int64 | NASCAR race id, the key every race function takes. |
| `stage_number` | Int64 | Stage of the race, from 1. |
| `finishing_position` | Int64 | Position at the end of the stage. |
| `driver_id` | Int64 | NASCAR driver id; joins nascar_drivers. |
| `driver_name` | String | Driver's full name. |
| `car_number` | String | Car number as text (05 and 5 are different cars). |
| `stage_points` | Int64 | Points earned in the stage. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nascar_stage_results-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. A race that has not run, or a season the feed does not hold. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nascar_stage_results-example}

```python
nascar_stage_results(race_id=5596, season=2026, series_id=1)
```

## nascar_cautions

One row per caution period of a race: laps, reason, and the car that got the free pass.

**Endpoint URL:** `GET https://cf.nascar.com/cacher/{season}/{series_id}/{race_id}/weekend-feed.json`

**Valid URL:** [https://cf.nascar.com/cacher/2026/1/5596/weekend-feed.json](https://cf.nascar.com/cacher/2026/1/5596/weekend-feed.json)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). |
| `race_id` | `race_id` |  | `Y` |  | NASCAR race id, from ``nascar_race_list``. |
| `series_id` | `series_id` |  |  | `Y` | 1 for the Cup Series, 2 for the second-tier series (O'Reilly Auto Parts Series from 2026, Xfinity Series before), 3 for the Truck Series. |

### Returns {#nascar_cautions-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `series_id` | Int64 | 1 Cup Series, 2 second-tier series (O'Reilly Auto Parts from 2026, Xfinity before), 3 Truck Series. |
| `race_id` | Int64 | NASCAR race id, the key every race function takes. |
| `caution_number` | Int64 | Order of the caution in the race, from 1. |
| `start_lap` | Int64 | First lap of the caution. |
| `end_lap` | Int64 | Last lap of the caution. |
| `reason` | String | Why the caution was called. |
| `comment` | String | Detail of the caution, usually the cars involved. |
| `beneficiary_car_number` | String | Car that got its lap back (the free pass). |
| `flag_state` | Int64 | Flag: 1 green, 2 caution, 8 warm-up laps, 9 checkered. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nascar_cautions-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. A race that has not run, or a season the feed does not hold. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nascar_cautions-example}

```python
nascar_cautions(race_id=5596, season=2026, series_id=1)
```

## nascar_weekend_runs

Practice and qualifying results of a race weekend: one row per car per session with its best lap.

**Endpoint URL:** `GET https://cf.nascar.com/cacher/{season}/{series_id}/{race_id}/weekend-feed.json`

**Valid URL:** [https://cf.nascar.com/cacher/2026/1/5596/weekend-feed.json](https://cf.nascar.com/cacher/2026/1/5596/weekend-feed.json)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). |
| `race_id` | `race_id` |  | `Y` |  | NASCAR race id, from ``nascar_race_list``. |
| `series_id` | `series_id` |  |  | `Y` | 1 for the Cup Series, 2 for the second-tier series (O'Reilly Auto Parts Series from 2026, Xfinity Series before), 3 for the Truck Series. |

### Returns {#nascar_weekend_runs-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `series_id` | Int64 | 1 Cup Series, 2 second-tier series (O'Reilly Auto Parts from 2026, Xfinity before), 3 Truck Series. |
| `race_id` | Int64 | NASCAR race id, the key every race function takes. |
| `run_id` | Int64 | NASCAR id of the on-track session. |
| `run_type` | Int64 | Session type: 1 practice, 2 qualifying, 3 race. |
| `run_name` | String | Name of the on-track session. |
| `run_start` | Datetime | Start of the session, UTC. |
| `finishing_position` | Int64 | Position in the practice or qualifying session. |
| `driver_id` | Int64 | NASCAR driver id; joins nascar_drivers. |
| `driver_name` | String | Driver's full name. |
| `car_number` | String | Car number as text (05 and 5 are different cars). |
| `manufacturer` | String | Manufacturer name, or NASCAR's short code such as Chv, Frd or Tyt. |
| `best_lap_time` | Float64 | Best lap of the car in seconds. |
| `best_lap_speed` | Float64 | Speed of the best lap in mph. |
| `best_lap_number` | Int64 | Lap on which the best lap was set. |
| `laps_completed` | Int64 | Laps the car completed. |
| `delta_leader` | Float64 | Gap to the fastest car; a negative number of seconds. |
| `disqualified` | Boolean | True when the result was thrown out in inspection. |
| `comment` | String | NASCAR's note on the car's run, when there is one. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nascar_weekend_runs-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. A race that has not run, or a season the feed does not hold. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nascar_weekend_runs-example}

```python
nascar_weekend_runs(race_id=5596, season=2026, series_id=1)
```

## nascar_lap_times

Every lap of every car in a race: lap time, speed, running position and the lap's flag.

**Endpoint URL:** `GET https://cf.nascar.com/cacher/{season}/{series_id}/{race_id}/lap-times.json`

**Valid URL:** [https://cf.nascar.com/cacher/2026/1/5596/lap-times.json](https://cf.nascar.com/cacher/2026/1/5596/lap-times.json)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). |
| `race_id` | `race_id` |  | `Y` |  | NASCAR race id, from ``nascar_race_list``. |
| `series_id` | `series_id` |  |  | `Y` | 1 for the Cup Series, 2 for the second-tier series (O'Reilly Auto Parts Series from 2026, Xfinity Series before), 3 for the Truck Series. |

### Returns {#nascar_lap_times-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `series_id` | Int64 | 1 Cup Series, 2 second-tier series (O'Reilly Auto Parts from 2026, Xfinity before), 3 Truck Series. |
| `race_id` | Int64 | NASCAR race id, the key every race function takes. |
| `driver_id` | Int64 | NASCAR driver id; joins nascar_drivers. |
| `driver_name` | String | Driver's full name. |
| `car_number` | String | Car number as text (05 and 5 are different cars). |
| `manufacturer` | String | Manufacturer name, or NASCAR's short code such as Chv, Frd or Tyt. |
| `lap` | Int64 | Lap number; 0 is the starting grid. |
| `lap_time` | Float64 | Lap time in seconds. |
| `lap_speed` | Float64 | Lap speed in mph. |
| `running_position` | Int64 | Position on the track at the end of the lap. |
| `flag_state` | Int64 | Flag: 1 green, 2 caution, 8 warm-up laps, 9 checkered. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nascar_lap_times-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. A race that has not run, or a season the feed does not hold. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nascar_lap_times-example}

```python
nascar_lap_times(race_id=5596, season=2026, series_id=1)
```

## nascar_lap_notes

The race's written notes, one row per note with the lap and the flag.

**Endpoint URL:** `GET https://cf.nascar.com/cacher/{season}/{series_id}/{race_id}/lap-notes.json`

**Valid URL:** [https://cf.nascar.com/cacher/2026/1/5596/lap-notes.json](https://cf.nascar.com/cacher/2026/1/5596/lap-notes.json)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). |
| `race_id` | `race_id` |  | `Y` |  | NASCAR race id, from ``nascar_race_list``. |
| `series_id` | `series_id` |  |  | `Y` | 1 for the Cup Series, 2 for the second-tier series (O'Reilly Auto Parts Series from 2026, Xfinity Series before), 3 for the Truck Series. |

### Returns {#nascar_lap_notes-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `series_id` | Int64 | 1 Cup Series, 2 second-tier series (O'Reilly Auto Parts from 2026, Xfinity before), 3 Truck Series. |
| `race_id` | Int64 | NASCAR race id, the key every race function takes. |
| `lap` | Int64 | Lap the note belongs to; 0 before the start. |
| `note_id` | Int64 | NASCAR id of the note. |
| `flag_state` | Int64 | Flag: 1 green, 2 caution, 8 warm-up laps, 9 checkered. |
| `note` | String | Text of the race note. |
| `driver_ids` | List | driver_id of every driver the note names. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nascar_lap_notes-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. A race that has not run, or a season the feed does not hold. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nascar_lap_notes-example}

```python
nascar_lap_notes(race_id=5596, season=2026, series_id=1)
```

## nascar_pit_stops

One row per pit stop of a race: durations, tires changed and positions gained or lost.

**Endpoint URL:** `GET https://cf.nascar.com/cacher/live/series_{series_id}/{race_id}/live-pit-data.json`

**Valid URL:** [https://cf.nascar.com/cacher/live/series_1/5596/live-pit-data.json](https://cf.nascar.com/cacher/live/series_1/5596/live-pit-data.json)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `race_id` | `race_id` |  | `Y` |  | NASCAR race id, from ``nascar_race_list``. |
| `series_id` | `series_id` |  |  | `Y` | 1 for the Cup Series, 2 for the second-tier series (O'Reilly Auto Parts Series from 2026, Xfinity Series before), 3 for the Truck Series. |

### Returns {#nascar_pit_stops-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `series_id` | Int64 | 1 Cup Series, 2 second-tier series (O'Reilly Auto Parts from 2026, Xfinity before), 3 Truck Series. |
| `race_id` | Int64 | NASCAR race id, the key every race function takes. |
| `car_number` | String | Car number as text (05 and 5 are different cars). |
| `driver_name` | String | Driver's full name. |
| `manufacturer` | String | Manufacturer name, or NASCAR's short code such as Chv, Frd or Tyt. |
| `lap` | Int64 | The car's lap when it came in; 0 before the start. |
| `leader_lap` | Int64 | The leader's lap when the car came in. |
| `pit_stop_type` | String | FOUR_WHEEL_CHANGE, TWO_WHEEL_CHANGE_LEFT, TWO_WHEEL_CHANGE_RIGHT or OTHER. |
| `pit_in_flag_status` | Int64 | Flag when the car entered pit road (1 green, 2 caution, 8 warm-up). |
| `pit_out_flag_status` | Int64 | Flag when the car left pit road (1 green, 2 caution, 8 warm-up). |
| `pit_in_race_time` | Float64 | Race clock when the car entered pit road, in seconds. |
| `pit_out_race_time` | Float64 | Race clock when the car left pit road, in seconds. |
| `total_duration` | Float64 | Whole time on pit road in seconds. |
| `pit_stop_duration` | Float64 | Time stopped in the pit box in seconds. |
| `in_travel_duration` | Float64 | Time from pit entry to the box in seconds. |
| `out_travel_duration` | Float64 | Time from the box to pit exit in seconds. |
| `left_front_tire_changed` | Boolean | True when the left front tire was changed. |
| `left_rear_tire_changed` | Boolean | True when the left rear tire was changed. |
| `right_front_tire_changed` | Boolean | True when the right front tire was changed. |
| `right_rear_tire_changed` | Boolean | True when the right rear tire was changed. |
| `pit_in_position` | Int64 | Running position entering pit road. |
| `pit_out_position` | Int64 | Running position leaving pit road. |
| `positions_gained` | Int64 | Positions gained on the stop; negative when positions were lost. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nascar_pit_stops-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. A race that has not run, or a season the feed does not hold. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nascar_pit_stops-example}

```python
nascar_pit_stops(race_id=5596, series_id=1)
```

## nascar_live_feed

The leaderboard at its last update: one row per car with running position, speeds, laps led and passes.

**Endpoint URL:** `GET https://cf.nascar.com/cacher/live/series_{series_id}/{race_id}/live-feed.json`

**Valid URL:** [https://cf.nascar.com/cacher/live/series_1/5596/live-feed.json](https://cf.nascar.com/cacher/live/series_1/5596/live-feed.json)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `race_id` | `race_id` |  | `Y` |  | NASCAR race id, from ``nascar_race_list``. |
| `series_id` | `series_id` |  |  | `Y` | 1 for the Cup Series, 2 for the second-tier series (O'Reilly Auto Parts Series from 2026, Xfinity Series before), 3 for the Truck Series. |

### Returns {#nascar_live_feed-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `series_id` | Int64 | 1 Cup Series, 2 second-tier series (O'Reilly Auto Parts from 2026, Xfinity before), 3 Truck Series. |
| `race_id` | Int64 | NASCAR race id, the key every race function takes. |
| `run_id` | Int64 | NASCAR id of the on-track session. |
| `run_name` | String | Name of the on-track session. |
| `run_type` | Int64 | Session type: 1 practice, 2 qualifying, 3 race. |
| `lap_number` | Int64 | Leader's lap at the last update. |
| `laps_in_race` | Int64 | Laps the race is scheduled for at the last update. |
| `laps_to_go` | Int64 | Laps left at the last update. |
| `flag_state` | Int64 | Flag: 1 green, 2 caution, 8 warm-up laps, 9 checkered. |
| `stage_number` | Int64 | Stage of the race, from 1. |
| `running_position` | Int64 | Position at the last update of the file. |
| `driver_id` | Int64 | NASCAR driver id; joins nascar_drivers. |
| `driver_name` | String | Driver's full name. |
| `car_number` | String | Car number as text (05 and 5 are different cars). |
| `manufacturer` | String | Manufacturer name, or NASCAR's short code such as Chv, Frd or Tyt. |
| `sponsor` | String | Primary sponsor on the car. |
| `starting_position` | Int64 | Starting position; 0 for a car that did not make the race. |
| `laps_completed` | Int64 | Laps the car completed. |
| `laps_led` | Int64 | Laps the driver led. |
| `delta` | Float64 | Seconds behind the leader; a negative whole number is laps down. |
| `last_lap_time` | Float64 | Time of the car's last lap in seconds. |
| `last_lap_speed` | Float64 | Speed of the car's last lap in mph. |
| `best_lap` | Int64 | Lap on which the car set its best time. |
| `best_lap_time` | Float64 | Best lap of the car in seconds. |
| `best_lap_speed` | Float64 | Speed of the best lap in mph. |
| `average_speed` | Float64 | The car's average lap speed in mph. |
| `average_restart_speed` | Float64 | Average speed on restarts in mph. |
| `average_running_position` | Float64 | Average running position over the race so far. |
| `fastest_laps_run` | Int64 | Laps on which the car was the fastest on track. |
| `passes_made` | Int64 | Green-flag passes made. |
| `times_passed` | Int64 | Times the car was passed under green. |
| `passing_differential` | Int64 | Passes made minus times passed. |
| `quality_passes` | Int64 | Passes of cars running in the top 15 under green. |
| `pit_stop_count` | Int64 | Pit stops made. |
| `is_on_track` | Boolean | True when the car was on track at the last update. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nascar_live_feed-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. A race that has not run, or a season the feed does not hold. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nascar_live_feed-example}

```python
nascar_live_feed(race_id=5596, series_id=1)
```

## nascar_lap_averages

Best consecutive-lap averages (5 to 30 laps) of each car in each practice session.

**Endpoint URL:** `GET https://cf.nascar.com/cacher/live/series_{series_id}/{race_id}/lap-averages.json`

**Valid URL:** [https://cf.nascar.com/cacher/live/series_1/5596/lap-averages.json](https://cf.nascar.com/cacher/live/series_1/5596/lap-averages.json)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `race_id` | `race_id` |  | `Y` |  | NASCAR race id, from ``nascar_race_list``. |
| `series_id` | `series_id` |  |  | `Y` | 1 for the Cup Series, 2 for the second-tier series (O'Reilly Auto Parts Series from 2026, Xfinity Series before), 3 for the Truck Series. |

### Returns {#nascar_lap_averages-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `series_id` | Int64 | 1 Cup Series, 2 second-tier series (O'Reilly Auto Parts from 2026, Xfinity before), 3 Truck Series. |
| `race_id` | Int64 | NASCAR race id, the key every race function takes. |
| `session_name` | String | Name of the practice session. |
| `driver_id` | Int64 | NASCAR driver id; joins nascar_drivers. |
| `driver_name` | String | Driver's full name. |
| `car_number` | String | Car number as text (05 and 5 are different cars). |
| `manufacturer` | String | Manufacturer name, or NASCAR's short code such as Chv, Frd or Tyt. |
| `sponsor` | String | Primary sponsor on the car. |
| `overall_average` | Float64 | Average of all the car's laps in the session, in seconds. |
| `overall_average_rank` | Int64 | Rank of the overall average in the session. |
| `best_lap_time` | Float64 | Best lap of the car in seconds. |
| `best_lap_rank` | Int64 | Rank of the car's best single lap. |
| `best_5_lap_average` | Float64 | Best average over 5 consecutive laps, in seconds. |
| `best_5_lap_rank` | Int64 | Rank of the 5-lap average. |
| `best_10_lap_average` | Float64 | Best average over 10 consecutive laps, in seconds. |
| `best_10_lap_rank` | Int64 | Rank of the 10-lap average. |
| `best_15_lap_average` | Float64 | Best average over 15 consecutive laps, in seconds. |
| `best_15_lap_rank` | Int64 | Rank of the 15-lap average. |
| `best_20_lap_average` | Float64 | Best average over 20 consecutive laps, in seconds. |
| `best_20_lap_rank` | Int64 | Rank of the 20-lap average. |
| `best_25_lap_average` | Float64 | Best average over 25 consecutive laps, in seconds. |
| `best_25_lap_rank` | Int64 | Rank of the 25-lap average. |
| `best_30_lap_average` | Float64 | Best average over 30 consecutive laps, in seconds. |
| `best_30_lap_rank` | Int64 | Rank of the 30-lap average. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nascar_lap_averages-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. A race that has not run, or a season the feed does not hold. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nascar_lap_averages-example}

```python
nascar_lap_averages(race_id=5596, series_id=1)
```

## nascar_loop_stats

Loop data of a race: average running position, passes, quality passes, laps in the top 15 and driver rating.

**Endpoint URL:** `GET https://cf.nascar.com/loopstats/prod/{season}/{series_id}/{race_id}.json`

**Valid URL:** [https://cf.nascar.com/loopstats/prod/2026/1/5596.json](https://cf.nascar.com/loopstats/prod/2026/1/5596.json)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). |
| `race_id` | `race_id` |  | `Y` |  | NASCAR race id, from ``nascar_race_list``. |
| `series_id` | `series_id` |  |  | `Y` | 1 for the Cup Series, 2 for the second-tier series (O'Reilly Auto Parts Series from 2026, Xfinity Series before), 3 for the Truck Series. |

### Returns {#nascar_loop_stats-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `series_id` | Int64 | 1 Cup Series, 2 second-tier series (O'Reilly Auto Parts from 2026, Xfinity before), 3 Truck Series. |
| `race_id` | Int64 | NASCAR race id, the key every race function takes. |
| `race_name` | String | Race name, sponsor included. |
| `driver_id` | Int64 | NASCAR driver id; joins nascar_drivers. |
| `start_position` | Int64 | Starting position in the race. |
| `mid_race_position` | Int64 | Running position at half distance. |
| `finish_position` | Int64 | Finishing position in the race. |
| `closing_position` | Int64 | Running position with 10 percent of the race left. |
| `closing_laps_differential` | Int64 | Positions gained from closing_position to the finish; negative when lost. |
| `best_position` | Int64 | Best running position in the race. |
| `worst_position` | Int64 | Worst running position in the race. |
| `average_position` | Float64 | Average running position over the race. |
| `green_flag_passes` | Int64 | Passes made under green. |
| `green_flag_times_passed` | Int64 | Times passed under green. |
| `pass_differential` | Int64 | Green-flag passes minus times passed. |
| `quality_passes` | Int64 | Passes of cars running in the top 15 under green. |
| `fastest_laps` | Int64 | Laps on which the driver was the fastest on track. |
| `top_15_laps` | Int64 | Laps run in the top 15. |
| `laps_led` | Int64 | Laps the driver led. |
| `laps` | Int64 | Laps the driver completed. |
| `driver_rating` | Float64 | NASCAR driver rating for the race, 150 at most. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nascar_loop_stats-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. A race that has not run, or a season the feed does not hold. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nascar_loop_stats-example}

```python
nascar_loop_stats(race_id=5596, season=2026, series_id=1)
```

## nascar_driver_points

Driver points standings of a season.

**Endpoint URL:** `GET https://cf.nascar.com/cacher/{season}/{series_id}/final/{series_id}-drivers-points.json`

**Valid URL:** [https://cf.nascar.com/cacher/2026/1/final/1-drivers-points.json](https://cf.nascar.com/cacher/2026/1/final/1-drivers-points.json)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). |
| `series_id` | `series_id` |  |  | `Y` | 1 for the Cup Series, 2 for the second-tier series (O'Reilly Auto Parts Series from 2026, Xfinity Series before), 3 for the Truck Series. |

### Returns {#nascar_driver_points-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `series_id` | Int64 | 1 Cup Series, 2 second-tier series (O'Reilly Auto Parts from 2026, Xfinity before), 3 Truck Series. |
| `position` | Int64 | Position in the standings. |
| `driver_id` | Int64 | NASCAR driver id; joins nascar_drivers. |
| `driver_name` | String | Driver's full name. |
| `car_number` | String | Car number as text (05 and 5 are different cars). |
| `manufacturer` | String | Manufacturer name, or NASCAR's short code such as Chv, Frd or Tyt. |
| `points` | Int64 | Championship points. |
| `points_earned` | Int64 | Championship points earned in the latest race. |
| `delta_leader` | Int64 | Points behind the leader, as a negative number. |
| `delta_next` | Int64 | Points behind the next position up, as a negative number. |
| `starts` | Int64 | Races started this season. |
| `wins` | Int64 | Races won this season. |
| `poles` | Int64 | Poles won this season. |
| `top_5` | Int64 | Top-five finishes this season. |
| `top_10` | Int64 | Top-ten finishes this season. |
| `dnf` | Int64 | Races not finished this season. |
| `laps_led` | Int64 | Laps the driver led over the season. |
| `stage_points` | Int64 | Stage points earned over the season. |
| `stage_1_wins` | Int64 | First stages won this season. |
| `stage_2_wins` | Int64 | Second stages won this season. |
| `stage_3_wins` | Int64 | Third stages won this season. |
| `bonus_points` | Int64 | Bonus points in the total. |
| `playoff_points` | Int64 | Playoff points carried by the driver. |
| `playoff_rank` | Int64 | Rank by playoff points. |
| `playoff_race_wins` | Int64 | Races won in the playoffs. |
| `playoff_stage_wins` | Int64 | Stages won in the playoffs. |
| `is_clinch` | Boolean | True once the driver has clinched a playoff place. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nascar_driver_points-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. A race that has not run, or a season the feed does not hold. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nascar_driver_points-example}

```python
nascar_driver_points(season=2026, series_id=1)
```

## nascar_owner_points

Owner points standings of a season.

**Endpoint URL:** `GET https://cf.nascar.com/cacher/{season}/{series_id}/final/{series_id}-owners-points.json`

**Valid URL:** [https://cf.nascar.com/cacher/2026/1/final/1-owners-points.json](https://cf.nascar.com/cacher/2026/1/final/1-owners-points.json)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). |
| `series_id` | `series_id` |  |  | `Y` | 1 for the Cup Series, 2 for the second-tier series (O'Reilly Auto Parts Series from 2026, Xfinity Series before), 3 for the Truck Series. |

### Returns {#nascar_owner_points-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `series_id` | Int64 | 1 Cup Series, 2 second-tier series (O'Reilly Auto Parts from 2026, Xfinity before), 3 Truck Series. |
| `position` | Int64 | Position in the standings. |
| `owner_id` | Int64 | NASCAR id of the car owner. |
| `owner_name` | String | Name of the car's listed owner. |
| `car_number` | String | Car number as text (05 and 5 are different cars). |
| `points` | Int64 | Championship points. |
| `delta_leader` | Int64 | Points behind the leader, as a negative number. |
| `delta_next` | Int64 | Points behind the next position up, as a negative number. |
| `starts` | Int64 | Races started this season. |
| `wins` | Int64 | Races won this season. |
| `poles` | Int64 | Poles won this season. |
| `top_5` | Int64 | Top-five finishes this season. |
| `top_10` | Int64 | Top-ten finishes this season. |
| `dnf` | Int64 | Races not finished this season. |
| `bonus_points` | Int64 | Bonus points in the total. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nascar_owner_points-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. A race that has not run, or a season the feed does not hold. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nascar_owner_points-example}

```python
nascar_owner_points(season=2026, series_id=1)
```

## nascar_manufacturer_points

Manufacturer points standings of a season.

**Endpoint URL:** `GET https://cf.nascar.com/cacher/{season}/{series_id}/final/{series_id}-manufacturer-points.json`

**Valid URL:** [https://cf.nascar.com/cacher/2026/1/final/1-manufacturer-points.json](https://cf.nascar.com/cacher/2026/1/final/1-manufacturer-points.json)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). |
| `series_id` | `series_id` |  |  | `Y` | 1 for the Cup Series, 2 for the second-tier series (O'Reilly Auto Parts Series from 2026, Xfinity Series before), 3 for the Truck Series. |

### Returns {#nascar_manufacturer_points-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `series_id` | Int64 | 1 Cup Series, 2 second-tier series (O'Reilly Auto Parts from 2026, Xfinity before), 3 Truck Series. |
| `position` | Int64 | Position in the standings. |
| `manufacturer` | String | Manufacturer name, or NASCAR's short code such as Chv, Frd or Tyt. |
| `points` | Int64 | Championship points. |
| `delta_leader` | Int64 | Points behind the leader, as a negative number. |
| `wins` | Int64 | Races won this season. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nascar_manufacturer_points-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. A race that has not run, or a season the feed does not hold. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nascar_manufacturer_points-example}

```python
nascar_manufacturer_points(season=2026, series_id=1)
```

## nascar_drivers

The driver directory of nascar.com: ids, names, hometown, birth date and crew chief. A driver can have several pages, so deduplicate on driver_id before a join.

**Endpoint URL:** `GET https://cf.nascar.com/cacher/drivers.json`

**Valid URL:** [https://cf.nascar.com/cacher/drivers.json](https://cf.nascar.com/cacher/drivers.json)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#nascar_drivers-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `driver_id` | Int64 | NASCAR driver id used by the race functions; null on pages without one. |
| `driver_page_id` | Int64 | Id of the driver's page on nascar.com, unique in this table. |
| `driver_name` | String | Driver's full name. |
| `first_name` | String | Driver's first name. |
| `last_name` | String | Driver's last name. |
| `series_slug` | String | Series the driver races in, as in nascar.com addresses. |
| `birth_date` | Date | Driver's date of birth. |
| `hometown_city` | String | City the driver comes from. |
| `hometown_state` | String | State the driver comes from. |
| `hometown_country` | String | Country the driver comes from. |
| `residing_city` | String | City the driver lives in. |
| `residing_state` | String | State the driver lives in. |
| `residing_country` | String | Country the driver lives in. |
| `crew_chief_name` | String | Name of the crew chief. |
| `rookie_year_series_1` | Int64 | Rookie season in the Cup Series; null for none. |
| `rookie_year_series_2` | Int64 | Rookie season in the second-tier series; null for none. |
| `rookie_year_series_3` | Int64 | Rookie season in the Truck Series; null for none. |
| `twitter_handle` | String | Driver's handle on X (Twitter). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nascar_drivers-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. A race that has not run, or a season the feed does not hold. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nascar_drivers-example}

```python
nascar_drivers()
```

## nascar_tracks

The track directory: length, banking, surface, city and opening year.

**Endpoint URL:** `GET https://cf.nascar.com/cacher/tracks.json`

**Valid URL:** [https://cf.nascar.com/cacher/tracks.json](https://cf.nascar.com/cacher/tracks.json)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#nascar_tracks-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `track_id` | Int64 | NASCAR track id; joins nascar_tracks. |
| `track_name` | String | Name of the track. |
| `track_type` | String | Kind of track: Superspeedway, Intermediate, Short Track or Road Course. |
| `track_surface` | String | Racing surface, such as Asphalt or Concrete. |
| `length` | Float64 | Track length in miles. |
| `track_num_turns` | String | Number of turns, as text. |
| `track_banking` | String | Banking of the turns and straights in degrees, as text. |
| `frontstretch_length` | Float64 | Length of the frontstretch in feet. |
| `backstretch_length` | Float64 | Length of the backstretch in feet. |
| `year_built` | Int64 | Year the track opened. |
| `capacity` | String | Seating capacity, as text. |
| `caution_car_speed` | Int64 | Pace car speed under caution in mph. |
| `address` | String | Street address of the track. |
| `city` | String | City the track is in. |
| `state` | String | State the track is in, two letters. |
| `zip` | String | Postal code of the track. |
| `track_owner` | String | Company that owns the track. |
| `track_description` | String | NASCAR's short description of the track. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nascar_tracks-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. A race that has not run, or a season the feed does not hold. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nascar_tracks-example}

```python
nascar_tracks()
```
