---
title: Aquatics (World Aquatics) — World Aquatics site API (api.worldaquatics.com; runtime only, no key)
sidebar_label: World Aquatics site API (api.worldaquatics.com; runtime only, no key)
description: "Aquatics (World Aquatics) — World Aquatics site API (api.worldaquatics.com; runtime only, no key) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 10
toc_max_heading_level: 2
---
# Aquatics (World Aquatics) — World Aquatics site API (api.worldaquatics.com; runtime only, no key)

`sportsdataverse.aquatics` — 16 endpoints.

> **Note:** Data from the API behind World Aquatics' own site (https://www.worldaquatics.com). No key. Its terms bar data mining and robots, so ask for what you need. sdv-py publishes no data from it: each call reads the site when you run it, one request at a time.

> **Note:** Birth dates are taken out of every answer, the raw one included: many of the athletes are minors. Ages at the result are kept.

> **Note:** `person_id` is the same person in results, rankings and records; `athlete_id` is the number the athlete functions take. `world_aquatics_athletes()` gives both.

> **Note:** An artistic swimming event of more than one routine is decided by their total. `world_aquatics_results()` has it, with the medals, in the rows where `is_summary` is true.

**See also** (this API family):

- [espn_water_polo_scoreboard](https://py.sportsdataverse.org/docs/water_polo/) — ESPN's college water polo
- [World Aquatics](https://www.worldaquatics.com) — the source

## world_aquatics_competitions

Swimming, diving, water polo, open water and artistic swimming competitions, with type, dates and city.

**Endpoint URL:** `GET https://api.worldaquatics.com/fina/competitions`

**Valid URL:** [https://api.worldaquatics.com/fina/competitions?pageSize=100&disciplines=SW&venueDateFrom=2025-07-01&venueDateTo=2025-08-31](https://api.worldaquatics.com/fina/competitions?pageSize=100&disciplines=SW&venueDateFrom=2025-07-01&venueDateTo=2025-08-31)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `disciplines` | `discipline` |  |  | `Y` | Only this discipline: ``SW`` swimming, ``OW`` open water, ``DV`` diving, ``HD`` high diving, ``SY`` artistic swimming or ``WP`` water polo. |
| `venueDateFrom` | `start` |  |  | `Y` | Only competitions that end on this day or later (YYYY-MM-DD). |
| `venueDateTo` | `end` |  |  | `Y` | Only competitions that start on this day or earlier (YYYY-MM-DD). |
| `page` | `page` |  |  | `Y` | One page of 100, from 0; omitted, every page. |

### Returns {#world_aquatics_competitions-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `competition_id` | Int64 | Competition id, as in world_aquatics_competitions(). |
| `competition` | String | Name of the competition. |
| `competition_type` | String | Kind of competition, such as World Championships. |
| `start_date` | Date | First day of the competition. |
| `end_date` | Date | Last day of the competition. |
| `city` | String | City of the competition. |
| `country_code` | String | Three-letter code of the host country. |
| `country` | String | Name of the host country. |
| `disciplines` | List | Codes of the disciplines: SW swimming, OW open water, DV diving, HD high diving, SY artistic swimming, WP water polo. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#world_aquatics_competitions-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. World Aquatics has no such competition, event or athlete. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument World Aquatics rejected (HTTP 400 or 422), or a list of over 50 pages. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed request, a ranking that did not answer included. The rankings fail often, for a few minutes at a time, so try again later. |

### Example {#world_aquatics_competitions-example}

```python
world_aquatics_competitions(discipline='SW', end='2025-08-31', start='2025-07-01')
```

## world_aquatics_events

The events of an aquatics competition by sport, with the id each result function takes.

**Endpoint URL:** `GET https://api.worldaquatics.com/fina/competitions/{competition_id}/events`

**Valid URL:** [https://api.worldaquatics.com/fina/competitions/4725/events](https://api.worldaquatics.com/fina/competitions/4725/events)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `competition_id` | `competition_id` |  | `Y` |  | Competition id, from ``world_aquatics_competitions()``. |

### Returns {#world_aquatics_events-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `competition_id` | Int64 | Competition id, as in world_aquatics_competitions(). |
| `competition` | String | Name of the competition. |
| `sport_code` | String | Code of the sport, such as SW for swimming. |
| `sport` | String | Name of the sport. |
| `event_id` | String | Event id, as in world_aquatics_events(). |
| `event` | String | Name of the event. |
| `gender` | String | Gender of the event: Women, Men or Mixed. |
| `heats` | Int64 | Number of heats, sessions or matches of the event, its summaries counted too. |
| `phases` | List | Phases of the event, such as Heats and Finals. |
| `is_official` | Boolean | Whether every heat's result is official. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#world_aquatics_events-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. World Aquatics has no such competition, event or athlete. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument World Aquatics rejected (HTTP 400 or 422), or a list of over 50 pages. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed request, a ranking that did not answer included. The rankings fail often, for a few minutes at a time, so try again later. |

### Example {#world_aquatics_events-example}

```python
world_aquatics_events(competition_id=4725)
```

## world_aquatics_schedule

The sessions of an aquatics competition in order, with the teams of each water polo match.

**Endpoint URL:** `GET https://api.worldaquatics.com/fina/competitions/{competition_id}/schedule`

**Valid URL:** [https://api.worldaquatics.com/fina/competitions/4725/schedule](https://api.worldaquatics.com/fina/competitions/4725/schedule)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `competition_id` | `competition_id` |  | `Y` |  | Competition id, from ``world_aquatics_competitions()``. |

### Returns {#world_aquatics_schedule-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `competition_id` | Int64 | Competition id, as in world_aquatics_competitions(). |
| `start_time` | Datetime | Start of the session, heat or match, UTC. |
| `local_date` | Date | Date at the venue. |
| `local_time` | String | Start time at the venue. |
| `day` | Int64 | Day of the competition, from 1. |
| `sport_code` | String | Code of the sport, such as SW for swimming. |
| `event_id` | String | Event id, as in world_aquatics_events(). |
| `event` | String | Name of the event. |
| `phase` | String | Phase of the event, such as Finals. |
| `session` | String | Name of the session or match. |
| `result_status` | String | State of the results, such as OFFICIAL. |
| `venue` | String | Venue of the session. |
| `match_number` | Int64 | Number of the water polo match. |
| `home_country_code` | String | Code of the team listed first; null outside water polo. |
| `home_country` | String | Name of the team listed first; null outside water polo. |
| `away_country_code` | String | Code of the team listed second; null outside water polo. |
| `away_country` | String | Name of the team listed second; null outside water polo. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#world_aquatics_schedule-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. World Aquatics has no such competition, event or athlete. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument World Aquatics rejected (HTTP 400 or 422), or a list of over 50 pages. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed request, a ranking that did not answer included. The rankings fail often, for a few minutes at a time, so try again later. |

### Example {#world_aquatics_schedule-example}

```python
world_aquatics_schedule(competition_id=4725)
```

## world_aquatics_medals

An aquatics competition's medal table, for all sports and for each.

**Endpoint URL:** `GET https://api.worldaquatics.com/fina/competitions/{competition_id}/medals`

**Valid URL:** [https://api.worldaquatics.com/fina/competitions/4725/medals](https://api.worldaquatics.com/fina/competitions/4725/medals)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `competition_id` | `competition_id` |  | `Y` |  | Competition id, from ``world_aquatics_competitions()``. |

### Returns {#world_aquatics_medals-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `competition_id` | Int64 | Competition id, as in world_aquatics_competitions(). |
| `sport_code` | String | Code of the sport; the rows with is_total have the code of a sum. |
| `is_total` | Boolean | Whether the row counts several sports together: all of them, or SW+DV for swimming and diving. |
| `rank` | Int64 | Rank in the event, the table or the ranking. |
| `country_code` | String | Three-letter code of the country the athlete or team competes for. |
| `country` | String | Country the athlete or team competes for. |
| `gold` | Int64 | Gold medals won. |
| `silver` | Int64 | Silver medals won. |
| `bronze` | Int64 | Bronze medals won. |
| `total` | Int64 | Medals won in all. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#world_aquatics_medals-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. World Aquatics has no such competition, event or athlete. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument World Aquatics rejected (HTTP 400 or 422), or a list of over 50 pages. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed request, a ranking that did not answer included. The rankings fail often, for a few minutes at a time, so try again later. |

### Example {#world_aquatics_medals-example}

```python
world_aquatics_medals(competition_id=4725)
```

## world_aquatics_medalists

Who won each medal of an aquatics competition, in which event.

**Endpoint URL:** `GET https://api.worldaquatics.com/fina/competitions/{competition_id}/medals`

**Valid URL:** [https://api.worldaquatics.com/fina/competitions/4725/medals](https://api.worldaquatics.com/fina/competitions/4725/medals)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `competition_id` | `competition_id` |  | `Y` |  | Competition id, from ``world_aquatics_competitions()``. |

### Returns {#world_aquatics_medalists-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `competition_id` | Int64 | Competition id, as in world_aquatics_competitions(). |
| `sport_code` | String | Code of the sport, such as SW for swimming. |
| `event_id` | String | Event id, as in world_aquatics_events(). |
| `event` | String | Name of the event. |
| `medal` | String | Medal won: G gold, S silver or B bronze; null for none. |
| `country_code` | String | Three-letter code of the country the athlete or team competes for. |
| `name` | String | Name of the athlete, or of the country for a relay or team; null for a routine of several. |
| `members` | List | Members of a relay, a team or a routine of several; null for a single athlete and where the site lists none. |
| `person_id` | String | Person id, the same in results, rankings and records; null for a relay, a team and artistic swimming. |
| `age` | Int64 | Age of the athlete at the result. |
| `time` | String | Time as World Aquatics writes it. |
| `points` | Float64 | World Aquatics points of the swim, or the points scored in a judged sport. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#world_aquatics_medalists-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. World Aquatics has no such competition, event or athlete. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument World Aquatics rejected (HTTP 400 or 422), or a list of over 50 pages. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed request, a ranking that did not answer included. The rankings fail often, for a few minutes at a time, so try again later. |

### Example {#world_aquatics_medalists-example}

```python
world_aquatics_medalists(competition_id=4725)
```

## world_aquatics_results

Results of an aquatics event, heat by heat: rank, time or points, medal and record.

**Endpoint URL:** `GET https://api.worldaquatics.com/fina/events/{event_id}`

**Valid URL:** [https://api.worldaquatics.com/fina/events/6301246c-86e4-498e-b99d-b2b193d87bd1](https://api.worldaquatics.com/fina/events/6301246c-86e4-498e-b99d-b2b193d87bd1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `event_id` | `event_id` |  | `Y` |  | Event id, from ``world_aquatics_events()``. |

### Returns {#world_aquatics_results-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `event_id` | String | Event id, as in world_aquatics_events(). |
| `competition` | String | Name of the competition. |
| `event` | String | Name of the event. |
| `phase` | String | Phase of the event, such as Finals. |
| `heat` | String | Name of the heat, session or match group. |
| `is_summary` | Boolean | Whether the row is the total of several routines in artistic swimming, not a result of its own. |
| `sport_code` | String | Code of the sport, such as SW for swimming. |
| `start_time` | Datetime | Start of the session, heat or match, UTC. |
| `result_status` | String | State of the results, such as OFFICIAL. |
| `rank` | Int64 | Rank in the phase; a tie gives both the same rank, and a swim-off has none. |
| `heat_rank` | Int64 | Rank in the heat. |
| `medal` | String | Medal won: G gold, S silver or B bronze; null for none. In artistic swimming of more than one routine it is on the summary. |
| `country_code` | String | Three-letter code of the country the athlete or team competes for. |
| `name` | String | Name of the athlete, or of the country for a relay or team; null for a routine of several. |
| `members` | List | Members of a relay, a team or a routine of several; null for a single athlete and where the site lists none. |
| `person_id` | String | Person id, the same in results, rankings and records; null for a relay, a team and artistic swimming. |
| `age` | Int64 | Age of the athlete at the result. |
| `lane` | Int64 | Lane of the swimmer or relay. |
| `bib` | Int64 | Bib number in open water. |
| `time` | String | Time as World Aquatics writes it. |
| `seconds` | Float64 | The time in seconds. |
| `time_behind` | String | Time behind the winner, as World Aquatics writes it. |
| `reaction_time` | Float64 | Reaction time at the start, in seconds. |
| `points` | Float64 | World Aquatics points of the swim, or the points scored in a judged sport; on a summary, the total of the routines. |
| `points_behind` | Float64 | Points behind the leader. |
| `record` | String | Record set, such as WR for a world record; null for none. |
| `qualified` | String | Mark of a place in the next phase; null for none. |
| `status` | String | Why there is no result, such as DNS or DSQ; null for the others. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#world_aquatics_results-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. World Aquatics has no such competition, event or athlete. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument World Aquatics rejected (HTTP 400 or 422), or a list of over 50 pages. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed request, a ranking that did not answer included. The rankings fail often, for a few minutes at a time, so try again later. |

### Example {#world_aquatics_results-example}

```python
world_aquatics_results(event_id='6301246c-86e4-498e-b99d-b2b193d87bd1')
```

## world_aquatics_splits

Split times of a swimming or open water event, relay legs included.

**Endpoint URL:** `GET https://api.worldaquatics.com/fina/events/{event_id}`

**Valid URL:** [https://api.worldaquatics.com/fina/events/e2210026-833f-4022-80d7-81045556ac4e](https://api.worldaquatics.com/fina/events/e2210026-833f-4022-80d7-81045556ac4e)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `event_id` | `event_id` |  | `Y` |  | Event id, from ``world_aquatics_events()``. |

### Returns {#world_aquatics_splits-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `event_id` | String | Event id, as in world_aquatics_events(). |
| `competition` | String | Name of the competition. |
| `event` | String | Name of the event. |
| `phase` | String | Phase of the event, such as Finals. |
| `heat` | String | Name of the heat, session or match group. |
| `country_code` | String | Three-letter code of the country the athlete competes for; on a relay, the code of the relay. |
| `name` | String | Name of the athlete, or of the country for a relay or team; null for a routine of several. |
| `person_id` | String | Person id, the same in results, rankings and records; null for a relay, a team and artistic swimming. |
| `leg` | Int64 | Leg of the relay the swimmer swam; null outside relays. |
| `split` | Int64 | Number of the split, from 1; a relay counts on through its legs. |
| `distance` | Int64 | Distance at the split, in meters; in a relay, of the whole team. |
| `time` | String | Time at the split since the start of the race, as World Aquatics writes it. |
| `seconds` | Float64 | Time at the split since the start of the race, in seconds. |
| `split_seconds` | Float64 | Time since the split before, in seconds; add them up for a relay leg. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#world_aquatics_splits-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. World Aquatics has no such competition, event or athlete. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument World Aquatics rejected (HTTP 400 or 422), or a list of over 50 pages. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed request, a ranking that did not answer included. The rankings fail often, for a few minutes at a time, so try again later. |

### Example {#world_aquatics_splits-example}

```python
world_aquatics_splits(event_id='e2210026-833f-4022-80d7-81045556ac4e')
```

## world_aquatics_dives

Every dive of a diving or high diving event, with difficulty, points and the judges' scores.

**Endpoint URL:** `GET https://api.worldaquatics.com/fina/events/{event_id}`

**Valid URL:** [https://api.worldaquatics.com/fina/events/03f597d0-b323-4660-9be3-b65bae0c95b0](https://api.worldaquatics.com/fina/events/03f597d0-b323-4660-9be3-b65bae0c95b0)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `event_id` | `event_id` |  | `Y` |  | Event id, from ``world_aquatics_events()``. |

### Returns {#world_aquatics_dives-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `event_id` | String | Event id, as in world_aquatics_events(). |
| `competition` | String | Name of the competition. |
| `event` | String | Name of the event. |
| `phase` | String | Phase of the event, such as Finals. |
| `heat` | String | Name of the heat, session or match group. |
| `country_code` | String | Three-letter code of the country the athlete or team competes for. |
| `name` | String | Name of the athlete, or of the country for a relay or team; null for a routine of several. |
| `person_id` | String | Person id, the same in results, rankings and records; null for a relay, a team and artistic swimming. |
| `dive` | Int64 | Number of the dive, from 1. |
| `dive_code` | String | Code of the dive, such as 305C. |
| `difficulty` | Float64 | Degree of difficulty of the dive. |
| `points` | Float64 | Points of the dive. |
| `rank` | Int64 | Rank of the dive among those of the round; a tie gives both the same rank. |
| `total_points` | Float64 | Points after this dive. |
| `total_rank` | Int64 | Rank after this dive. |
| `points_behind` | Float64 | Points behind the leader. |
| `judges_scores` | List | Scores of the judges in order, as text. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#world_aquatics_dives-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. World Aquatics has no such competition, event or athlete. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument World Aquatics rejected (HTTP 400 or 422), or a list of over 50 pages. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed request, a ranking that did not answer included. The rankings fail often, for a few minutes at a time, so try again later. |

### Example {#world_aquatics_dives-example}

```python
world_aquatics_dives(event_id='03f597d0-b323-4660-9be3-b65bae0c95b0')
```

## world_aquatics_water_polo_matches

The matches of a water polo tournament, with the score by quarter.

**Endpoint URL:** `GET https://api.worldaquatics.com/fina/events/{event_id}`

**Valid URL:** [https://api.worldaquatics.com/fina/events/f88f60dc-0e85-4afe-8ab0-dc72f6c16441](https://api.worldaquatics.com/fina/events/f88f60dc-0e85-4afe-8ab0-dc72f6c16441)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `event_id` | `event_id` |  | `Y` |  | Event id, from ``world_aquatics_events()``. |

### Returns {#world_aquatics_water_polo_matches-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `event_id` | String | Event id, as in world_aquatics_events(). |
| `competition` | String | Name of the competition. |
| `event` | String | Name of the event. |
| `phase` | String | Phase of the event, such as Finals. |
| `heat` | String | Name of the heat, session or match group. |
| `match_number` | Int64 | Number of the water polo match. |
| `start_time` | Datetime | Start of the session, heat or match, UTC. |
| `result_status` | String | State of the results, such as OFFICIAL. |
| `home_country_code` | String | Code of the team listed first; null outside water polo. |
| `home_country` | String | Name of the team listed first; null outside water polo. |
| `away_country_code` | String | Code of the team listed second; null outside water polo. |
| `away_country` | String | Name of the team listed second; null outside water polo. |
| `home_score` | Int64 | Goals of the team listed first, a shootout included. |
| `away_score` | Int64 | Goals of the team listed second, a shootout included. |
| `home_quarter_1` | Int64 | Goals of the team listed first in quarter 1. |
| `away_quarter_1` | Int64 | Goals of the team listed second in quarter 1. |
| `home_quarter_2` | Int64 | Goals of the team listed first in quarter 2. |
| `away_quarter_2` | Int64 | Goals of the team listed second in quarter 2. |
| `home_quarter_3` | Int64 | Goals of the team listed first in quarter 3. |
| `away_quarter_3` | Int64 | Goals of the team listed second in quarter 3. |
| `home_quarter_4` | Int64 | Goals of the team listed first in quarter 4. |
| `away_quarter_4` | Int64 | Goals of the team listed second in quarter 4. |
| `home_shootout` | Int64 | Shootout goals of the team listed first; null where there was none. |
| `away_shootout` | Int64 | Shootout goals of the team listed second; null where there was none. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#world_aquatics_water_polo_matches-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. World Aquatics has no such competition, event or athlete. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument World Aquatics rejected (HTTP 400 or 422), or a list of over 50 pages. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed request, a ranking that did not answer included. The rankings fail often, for a few minutes at a time, so try again later. |

### Example {#world_aquatics_water_polo_matches-example}

```python
world_aquatics_water_polo_matches(event_id='f88f60dc-0e85-4afe-8ab0-dc72f6c16441')
```

## world_aquatics_athletes

Aquatics athletes by name, country, discipline or gender.

**Endpoint URL:** `GET https://api.worldaquatics.com/fina/athletes`

**Valid URL:** [https://api.worldaquatics.com/fina/athletes?pageSize=100&name=ledecky](https://api.worldaquatics.com/fina/athletes?pageSize=100&name=ledecky)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `name` | `name` |  |  | `Y` | Part of the name. |
| `nationality` | `country_code` |  |  | `Y` | Three-letter country code, such as USA. |
| `discipline` | `discipline` |  |  | `Y` | Discipline: ``SW`` swimming, ``OW`` open water, ``DV`` diving, ``HD`` high diving, ``SY`` artistic swimming or ``WP`` water polo. |
| `gender` | `gender` |  |  | `Y` | ``F`` or ``M``. |
| `page` | `page` |  |  | `Y` | One page of 100, from 0; omitted, every page. |

### Returns {#world_aquatics_athletes-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `athlete_id` | Int64 | Athlete id, as world_aquatics_athlete_results() takes it. |
| `person_id` | String | Person id, the same in results, rankings and records; null for a relay, a team and artistic swimming. |
| `name` | String | Name of the athlete, or of the country for a relay or team; null for a routine of several. |
| `first_name` | String | First name of the athlete. |
| `last_name` | String | Last name of the athlete. |
| `country_code` | String | Three-letter code of the country the athlete or team competes for. |
| `gender` | String | Gender of the athletes: F or M. |
| `disciplines` | List | Codes of the athlete's disciplines, such as SW for swimming. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#world_aquatics_athletes-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. World Aquatics has no such competition, event or athlete. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument World Aquatics rejected (HTTP 400 or 422), or a list of over 50 pages. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed request, a ranking that did not answer included. The rankings fail often, for a few minutes at a time, so try again later. |

### Example {#world_aquatics_athletes-example}

```python
world_aquatics_athletes(name='ledecky')
```

## world_aquatics_athlete_results

An aquatics athlete's results, newest first.

**Endpoint URL:** `GET https://api.worldaquatics.com/fina/athletes/{athlete_id}/results`

**Valid URL:** [https://api.worldaquatics.com/fina/athletes/1002483/results](https://api.worldaquatics.com/fina/athletes/1002483/results)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `athlete_id` | `athlete_id` |  | `Y` |  | Athlete id, from ``world_aquatics_athletes()``. |

### Returns {#world_aquatics_athlete_results-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `athlete_id` | Int64 | Athlete id, as world_aquatics_athlete_results() takes it. |
| `result_date` | Date | Date of the result. |
| `sport_code` | String | Code of the sport, such as SW for swimming. |
| `competition` | String | Name of the competition. |
| `competition_type` | String | Kind of competition, such as World Championships. |
| `city` | String | City of the competition. |
| `host_country_code` | String | Three-letter code of the host country. |
| `event` | String | Name of the event. |
| `phase` | String | Phase of the event, such as Finals. |
| `rank` | Int64 | Rank in the event, the table or the ranking. |
| `medal` | String | Medal won: G gold, S silver or B bronze; null for none. |
| `time` | String | Time as World Aquatics writes it. |
| `seconds` | Float64 | The time in seconds. |
| `points` | Float64 | World Aquatics points of the swim, or the points scored in a judged sport. |
| `record` | String | Record set, such as WR for a world record; null for none. |
| `country_code` | String | Three-letter code of the country the athlete or team competes for. |
| `club` | String | Club the athlete swam for; null in a national team. |
| `age` | Int64 | Age of the athlete at the result. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#world_aquatics_athlete_results-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. World Aquatics has no such competition, event or athlete. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument World Aquatics rejected (HTTP 400 or 422), or a list of over 50 pages. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed request, a ranking that did not answer included. The rankings fail often, for a few minutes at a time, so try again later. |

### Example {#world_aquatics_athlete_results-example}

```python
world_aquatics_athlete_results(athlete_id=1002483)
```

## world_aquatics_athlete_medals

An aquatics athlete's medals by kind of competition.

**Endpoint URL:** `GET https://api.worldaquatics.com/fina/athletes/{athlete_id}/medals`

**Valid URL:** [https://api.worldaquatics.com/fina/athletes/1002483/medals](https://api.worldaquatics.com/fina/athletes/1002483/medals)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `athlete_id` | `athlete_id` |  | `Y` |  | Athlete id, from ``world_aquatics_athletes()``. |

### Returns {#world_aquatics_athlete_medals-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `athlete_id` | Int64 | Athlete id, as world_aquatics_athlete_results() takes it. |
| `competition_type` | String | Kind of competition, such as World Championships. |
| `gold` | Int64 | Gold medals won. |
| `silver` | Int64 | Silver medals won. |
| `bronze` | Int64 | Bronze medals won. |
| `total` | Int64 | Medals won in all. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#world_aquatics_athlete_medals-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. World Aquatics has no such competition, event or athlete. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument World Aquatics rejected (HTTP 400 or 422), or a list of over 50 pages. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed request, a ranking that did not answer included. The rankings fail often, for a few minutes at a time, so try again later. |

### Example {#world_aquatics_athlete_medals-example}

```python
world_aquatics_athlete_medals(athlete_id=1002483)
```

## world_aquatics_swimming_rankings

The 200 fastest swims of an event, in a year or ever.

**Endpoint URL:** `GET https://api.worldaquatics.com/fina/rankings/swimming`

**Valid URL:** [https://api.worldaquatics.com/fina/rankings/swimming?pageSize=200&gender=F&distance=800&stroke=FREESTYLE&poolConfiguration=LCM&year=2025&timesMode=BEST_TIMES](https://api.worldaquatics.com/fina/rankings/swimming?pageSize=200&gender=F&distance=800&stroke=FREESTYLE&poolConfiguration=LCM&year=2025&timesMode=BEST_TIMES)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `gender` | `gender` |  | `Y` |  | ``F`` or ``M``. |
| `distance` | `distance` |  | `Y` |  | Distance in meters. |
| `stroke` | `stroke` |  | `Y` |  | ``FREESTYLE``, ``BACKSTROKE``, ``BREASTSTROKE``, ``BUTTERFLY`` or ``MEDLEY``. |
| `poolConfiguration` | `pool` |  |  | `Y` | ``LCM``, the 50 m pool, or ``SCM``, the 25 m pool. |
| `year` | `year` |  |  | `Y` | Year of the swims; omitted, all years. |
| `timesMode` | `times` |  |  | `Y` | ``BEST_TIMES`` for each swimmer's best, ``ALL_TIMES`` for every swim. |

### Returns {#world_aquatics_swimming_rankings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `rank` | Int64 | Rank in the event, the table or the ranking. |
| `event` | String | Name of the event. |
| `pool` | String | Pool: LCM is 50 meters, SCM 25 meters. |
| `person_id` | String | Person id, the same in results, rankings and records; null for a relay, a team and artistic swimming. |
| `name` | String | Name of the athlete, or of the country for a relay or team; null for a routine of several. |
| `country_code` | String | Three-letter code of the country the athlete or team competes for. |
| `country` | String | Country the athlete or team competes for. |
| `age` | Int64 | Age of the athlete at the result. |
| `time` | String | Time as World Aquatics writes it. |
| `seconds` | Float64 | The time in seconds. |
| `points` | Float64 | World Aquatics points of the swim, or the points scored in a judged sport. |
| `medal` | String | Medal won: G gold, S silver or B bronze; null for none. |
| `result_date` | Date | Date of the result. |
| `competition` | String | Name of the competition. |
| `city` | String | City of the competition. |
| `host_country_code` | String | Three-letter code of the host country. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#world_aquatics_swimming_rankings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. World Aquatics has no such competition, event or athlete. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument World Aquatics rejected (HTTP 400 or 422), or a list of over 50 pages. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed request, a ranking that did not answer included. The rankings fail often, for a few minutes at a time, so try again later. |

### Example {#world_aquatics_swimming_rankings-example}

```python
world_aquatics_swimming_rankings(distance=800, gender='F', stroke='FREESTYLE', year=2025)
```

## world_aquatics_open_water_rankings

The current open water ranking, with the races each swimmer's points come from.

**Endpoint URL:** `GET https://api.worldaquatics.com/fina/rankings/openWaterSwimming`

**Valid URL:** [https://api.worldaquatics.com/fina/rankings/openWaterSwimming?gender=F](https://api.worldaquatics.com/fina/rankings/openWaterSwimming?gender=F)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `gender` | `gender` |  | `Y` |  | ``F`` or ``M``. |

### Returns {#world_aquatics_open_water_rankings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `rank` | Int64 | Rank in the event, the table or the ranking. |
| `person_id` | String | Person id, the same in results, rankings and records; null for a relay, a team and artistic swimming. |
| `name` | String | Name of the athlete, or of the country for a relay or team; null for a routine of several. |
| `country_code` | String | Three-letter code of the country the athlete or team competes for. |
| `age` | Int64 | Age of the swimmer as the ranking gives it. |
| `total_points` | Float64 | Points in all, the sum the ranking goes by. |
| `event` | String | Name of the event. |
| `competition` | String | Name of the competition. |
| `city` | String | City of the competition. |
| `host_country_code` | String | Three-letter code of the host country. |
| `race_date` | Date | Date of the race. |
| `race_rank` | Int64 | Rank of the swimmer in the race. |
| `race_points` | Float64 | Ranking points from the race. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#world_aquatics_open_water_rankings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. World Aquatics has no such competition, event or athlete. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument World Aquatics rejected (HTTP 400 or 422), or a list of over 50 pages. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed request, a ranking that did not answer included. The rankings fail often, for a few minutes at a time, so try again later. |

### Example {#world_aquatics_open_water_rankings-example}

```python
world_aquatics_open_water_rankings(gender='F')
```

## world_aquatics_water_polo_rankings

The current water polo ranking of national teams, with the matches each team's points come from.

**Endpoint URL:** `GET https://api.worldaquatics.com/fina/rankings/waterPolo`

**Valid URL:** [https://api.worldaquatics.com/fina/rankings/waterPolo?gender=F](https://api.worldaquatics.com/fina/rankings/waterPolo?gender=F)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `gender` | `gender` |  | `Y` |  | ``F`` or ``M``. |

### Returns {#world_aquatics_water_polo_rankings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `rank` | Int64 | Rank in the event, the table or the ranking. |
| `country_code` | String | Three-letter code of the country the athlete or team competes for. |
| `total_points` | Float64 | Points in all, the sum the ranking goes by. |
| `competition` | String | Name of the competition. |
| `city` | String | City of the competition. |
| `host_country_code` | String | Three-letter code of the host country. |
| `phase` | String | Phase of the event, such as Finals. |
| `match_date` | Date | Date of the match. |
| `team_a` | String | Country code of the first team. |
| `team_b` | String | Country code of the second team. |
| `result` | String | Score of the match, the first team's goals first. |
| `winner` | String | Country code of the winner. |
| `match_points` | Float64 | Ranking points from the match. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#world_aquatics_water_polo_rankings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. World Aquatics has no such competition, event or athlete. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument World Aquatics rejected (HTTP 400 or 422), or a list of over 50 pages. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed request, a ranking that did not answer included. The rankings fail often, for a few minutes at a time, so try again later. |

### Example {#world_aquatics_water_polo_rankings-example}

```python
world_aquatics_water_polo_rankings(gender='F')
```

## world_aquatics_swimming_records

The swimming records that stand: holder, time, date and place. A new record can be listed beside the one it beats.

**Endpoint URL:** `GET https://api.worldaquatics.com/fina/records/SW`

**Valid URL:** [https://api.worldaquatics.com/fina/records/SW?pageSize=200&gender=F&pool=LCM&recordCode=WR](https://api.worldaquatics.com/fina/records/SW?pageSize=200&gender=F&pool=LCM&recordCode=WR)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `gender` | `gender` |  | `Y` |  | ``F``, ``M``, or ``X`` for the mixed relays. |
| `pool` | `pool` |  |  | `Y` | ``LCM``, the 50 m pool, or ``SCM``, the 25 m pool. |
| `recordCode` | `record` |  |  | `Y` | ``WR`` world, ``OR`` Olympic, ``WJ`` world junior, or a continent: ``AF`` Africa, ``AM`` Americas, ``AS`` Asia, ``ER`` Europe, ``OC`` Oceania. |

### Returns {#world_aquatics_swimming_records-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `record` | String | Code of the record, such as WR for the world record. |
| `record_status` | Int64 | State of the record as World Aquatics codes it: 1 for a new one listed beside the record it beats, 2 for the others. |
| `event` | String | Name of the event. |
| `pool` | String | Pool: LCM is 50 meters, SCM 25 meters. |
| `time` | String | Time as World Aquatics writes it. |
| `seconds` | Float64 | The time in seconds. |
| `person_id` | String | Person id, the same in results, rankings and records; null for a relay, a team and artistic swimming. |
| `name` | String | Name of the athlete, or of the country for a relay or team; null for a routine of several. |
| `country_code` | String | Three-letter code of the country the athlete or team competes for. |
| `country` | String | Country the athlete or team competes for. |
| `record_date` | Date | Date the record was set. |
| `days_held` | Int64 | Days the record has stood. |
| `competition` | String | Name of the competition. |
| `city` | String | City of the competition. |
| `host_country_code` | String | Three-letter code of the host country. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#world_aquatics_swimming_records-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. World Aquatics has no such competition, event or athlete. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument World Aquatics rejected (HTTP 400 or 422), or a list of over 50 pages. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed request, a ranking that did not answer included. The rankings fail often, for a few minutes at a time, so try again later. |

### Example {#world_aquatics_swimming_records-example}

```python
world_aquatics_swimming_records(gender='F')
```
