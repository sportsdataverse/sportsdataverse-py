---
title: Golf — World Amateur Golf Ranking (wagr.com; runtime only, no key)
sidebar_label: World Amateur Golf Ranking (wagr.com; runtime only, no key)
description: "Golf — World Amateur Golf Ranking (wagr.com; runtime only, no key) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 13
toc_max_heading_level: 2
---
# Golf — World Amateur Golf Ranking (wagr.com; runtime only, no key)

`sportsdataverse.golf` — 11 endpoints.

> **Note:** Source: World Amateur Golf Ranking (wagr.com), owned by R&A Rules Limited and the USGA. Its terms let anyone reproduce the ranking with that credit. They bar altering it, or making another ranking from it, without written permission.

> **Note:** Runtime only: each call reads the undocumented API or the event page behind wagr.com. sdv-py publishes no data from it and ships no bulk tooling. Requests from one process are spaced at least half a second apart. No key.

> **Note:** This is the source for college golf: `wagr_events(event_type=5)` lists the counting college events and `wagr_event_results` has each player's rounds. Results hold only the players the ranking counted, and there are no team scores.

> **Note:** Player and event ids are the ranking's own.

**See also** (this API family):

- [World Amateur Golf Ranking](https://www.wagr.com/) — ranking, events and players
- [pgatour_university_ranking](https://py.sportsdataverse.org/docs/golf/) — the PGA TOUR University ranking of college seniors

## wagr_rankings

The ranking for one week, a page at a time: rank, last rank and points average.

**Endpoint URL:** `GET https://worldgolfranking2021api.wagr.com/api/wagr/rankings/getRankings`

**Valid URL:** [https://worldgolfranking2021api.wagr.com/api/wagr/rankings/getRankings?pageNumber=1&pageSize=25&rankingsType=1](https://worldgolfranking2021api.wagr.com/api/wagr/rankings/getRankings?pageNumber=1&pageSize=25&rankingsType=1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `gender` | `gender` |  |  | `Y` | ``men`` or ``women``. |
| `year` | `year` |  |  | `Y` | Ranking year, for a past ranking; omitted, the current one. |
| `week` | `week` |  |  | `Y` | Week of ``year``, 1 to 53. |
| `playerName` | `player_name` |  |  | `Y` | A player's first or last name; both together find nobody. |
| `pageNumber` | `page` |  |  | `Y` | Page, counted from 1. |
| `pageSize` | `page_size` |  |  | `Y` | Rows a page. |

### Returns {#wagr_rankings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `gender` | String | Whose ranking or event it is: `men` or `women`. |
| `rank` | Int64 | Place in the ranking; null for a player who is not ranked. |
| `previous_rank` | Int64 | Place in the ranking a week earlier; null for a new entry. |
| `player_id` | Int64 | The ranking's id for the player. |
| `player` | String | Full name of the player. |
| `first_name` | String | First name of the player. |
| `last_name` | String | Last name of the player. |
| `country` | String | Country the player represents. |
| `points_average` | Float64 | Ranking points divided by the divisor: what the ranking orders players by. |
| `divisor` | Float64 | Number the player's points are divided by, counting older events for less. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#wagr_rankings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such event or player. The API answers a server error for the events of an unknown player, so `wagr_player_events` raises `AssetFetchError` there. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `gender`, a request of more than 10 pages of 500 rows, or an argument the API rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an event page without its data. |

### Example {#wagr_rankings-example}

```python
wagr_rankings(gender='women', page_size=25)
```

## wagr_event_types

The types of event and their ids, for `wagr_events`.

**Endpoint URL:** `GET https://worldgolfranking2021api.wagr.com/api/wagr/getEventTypes`

**Valid URL:** [https://worldgolfranking2021api.wagr.com/api/wagr/getEventTypes](https://worldgolfranking2021api.wagr.com/api/wagr/getEventTypes)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#wagr_event_types-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `event_type_id` | Int64 | Id of the type of event, as `wagr_events` takes it. |
| `event_type` | String | Type of event, such as Collegiate or Junior. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#wagr_event_types-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such event or player. The API answers a server error for the events of an unknown player, so `wagr_player_events` raises `AssetFetchError` there. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `gender`, a request of more than 10 pages of 500 rows, or an argument the API rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an event page without its data. |

### Example {#wagr_event_types-example}

```python
wagr_event_types()
```

## wagr_countries

The countries the ranking knows, with their regions.

**Endpoint URL:** `GET https://worldgolfranking2021api.wagr.com/api/wagr/getCountries`

**Valid URL:** [https://worldgolfranking2021api.wagr.com/api/wagr/getCountries](https://worldgolfranking2021api.wagr.com/api/wagr/getCountries)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#wagr_countries-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `country_id` | Int64 | The ranking's id for the country. |
| `country` | String | Name of the country. |
| `region_id` | Int64 | The ranking's id for the region. |
| `region` | String | Region of the world the country is in. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#wagr_countries-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such event or player. The API answers a server error for the events of an unknown player, so `wagr_player_events` raises `AssetFetchError` there. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `gender`, a request of more than 10 pages of 500 rows, or an argument the API rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an event page without its data. |

### Example {#wagr_countries-example}

```python
wagr_countries()
```

## wagr_events

A year's counting events: dates, courses, field strength and winners.

**Endpoint URL:** `GET https://worldgolfranking2021api.wagr.com/api/wagr/events/getEvents`

**Valid URL:** [https://worldgolfranking2021api.wagr.com/api/wagr/events/getEvents?year=2026&eventType=5&week=40&pageSize=500&gender=M&tab=2026&pageNumber=1](https://worldgolfranking2021api.wagr.com/api/wagr/events/getEvents?year=2026&eventType=5&week=40&pageSize=500&gender=M&tab=2026&pageNumber=1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `gender` | `gender` |  |  | `Y` | ``men`` or ``women``. |
| `year` | `year` |  |  | `Y` | Ranking year; omitted, this year. |
| `eventType` | `event_type` |  |  | `Y` | Type of event: 5 is college golf (see ``wagr_event_types``); omitted, every type. |
| `week` | `week` |  |  | `Y` | Ranking week of ``year``; omitted, the whole year. |
| `searchText` | `search` |  |  | `Y` | Part of an event's name. |
| `pageNumber` | `page` |  |  | `Y` | One page, counted from 1; omitted, every page. |
| `pageSize` | `page_size` |  |  | `Y` | Rows a page, with ``page``. |

### Returns {#wagr_events-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `gender` | String | Whose ranking or event it is: `men` or `women`. |
| `event_id` | Int64 | The ranking's id for the event. |
| `event` | String | Name of the event. |
| `event_type` | String | Type of event, such as Collegiate or Junior. |
| `start_date` | Date | First day of the event. |
| `end_date` | Date | Last day of the event. |
| `country` | String | Country the event was played in. |
| `courses` | List | Names of the courses played. |
| `power` | Float64 | Strength of the field: the higher, the more ranking points on offer. |
| `winner_ids` | List | Player ids of the winners, several when a title is shared. |
| `winners` | List | Names of the winners, in the order of `winner_ids`. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#wagr_events-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such event or player. The API answers a server error for the events of an unknown player, so `wagr_player_events` raises `AssetFetchError` there. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `gender`, a request of more than 10 pages of 500 rows, or an argument the API rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an event page without its data. |

### Example {#wagr_events-example}

```python
wagr_events(event_type=5, gender='men', week=40, year=2026)
```

## wagr_event

One event: dates, format, organizer, rounds and field strength.

**Endpoint URL:** `GET https://www.wagr.com/events/{event_id}`

**Valid URL:** [https://www.wagr.com/events/272227](https://www.wagr.com/events/272227)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `event_id` | `event_id` |  | `Y` |  | Event id, from ``wagr_events``. |

### Returns {#wagr_event-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `event_id` | Int64 | The ranking's id for the event. |
| `event` | String | Name of the event. |
| `event_type` | String | Type of event, such as Collegiate or Junior. |
| `gender` | String | Whose ranking or event it is: `men` or `women`. |
| `format` | String | How the event was played, such as Strokeplay. |
| `start_date` | Date | First day of the event. |
| `end_date` | Date | Last day of the event. |
| `ranking_year` | Int64 | Year of the ranking week the row belongs to. |
| `ranking_week` | Int64 | Number of the ranking week in its year, 1 to 53. |
| `country` | String | Country the event was played in. |
| `region` | String | Region of the world the country is in. |
| `city` | String | City the event was played in; often missing. |
| `organizer` | String | Body that ran the event, such as US Collegiate Golf. |
| `power` | Float64 | Strength of the field: the higher, the more ranking points on offer. |
| `stroke_play_rounds` | Int64 | Rounds of stroke play in the event. |
| `match_play_rounds` | Int64 | Rounds of match play in the event. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#wagr_event-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such event or player. The API answers a server error for the events of an unknown player, so `wagr_player_events` raises `AssetFetchError` there. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `gender`, a request of more than 10 pages of 500 rows, or an argument the API rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an event page without its data. |

### Example {#wagr_event-example}

```python
wagr_event(event_id=272227)
```

## wagr_event_results

One event's players: finish, score by round and ranking points.

**Endpoint URL:** `GET https://www.wagr.com/events/{event_id}`

**Valid URL:** [https://www.wagr.com/events/272227](https://www.wagr.com/events/272227)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `event_id` | `event_id` |  | `Y` |  | Event id, from ``wagr_events``. |

### Returns {#wagr_event_results-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `event_id` | Int64 | The ranking's id for the event. |
| `event` | String | Name of the event. |
| `start_date` | Date | First day of the event. |
| `finish_position` | String | Finish in the event, as the ranking writes it (match play has words, such as Participant). |
| `player_id` | Int64 | The ranking's id for the player. |
| `player` | String | Full name of the player. |
| `country` | String | Country the player represents. |
| `total_score` | Int64 | Strokes over all rounds; null in match play. |
| `round_scores` | List | Strokes in each round played, in order. |
| `ranking_points` | Float64 | Ranking points the player earned in the event. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#wagr_event_results-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such event or player. The API answers a server error for the events of an unknown player, so `wagr_player_events` raises `AssetFetchError` there. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `gender`, a request of more than 10 pages of 500 rows, or an argument the API rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an event page without its data. |

### Example {#wagr_event_results-example}

```python
wagr_event_results(event_id=272227)
```

## wagr_player

One player: rank, best rank, points average, wins and school.

**Endpoint URL:** `GET https://worldgolfranking2021api.wagr.com/api/wagr/playerprofile/getPlayerById`

**Valid URL:** [https://worldgolfranking2021api.wagr.com/api/wagr/playerprofile/getPlayerById?profileId=34568](https://worldgolfranking2021api.wagr.com/api/wagr/playerprofile/getPlayerById?profileId=34568)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `profileId` | `player_id` |  | `Y` |  | Player id, from ``wagr_rankings`` or ``wagr_event_results``. |

### Returns {#wagr_player-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | The ranking's id for the player. |
| `player` | String | Full name of the player. |
| `first_name` | String | First name of the player. |
| `last_name` | String | Last name of the player. |
| `gender` | String | Whose ranking the player is in: `men` or `women`. |
| `country` | String | Country the player represents. |
| `hometown` | String | Where the player is from; often missing. |
| `school` | String | College or school of the player; often missing. |
| `graduation_year` | Int64 | Year the player is due to graduate; often missing. |
| `professional` | Boolean | Whether the player has turned professional. |
| `rank` | Int64 | Place in the ranking; null for a player who is not ranked. |
| `best_rank` | Int64 | Best place the player has held in the ranking. |
| `points_average` | Float64 | Ranking points divided by the divisor: what the ranking orders players by. |
| `divisor` | Float64 | Number the player's points are divided by, counting older events for less. |
| `counting_events` | Int64 | Counting events the player has played. |
| `wins` | Int64 | Counting events the player has won. |
| `top_tens` | Int64 | Counting events the player has finished in the top ten. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#wagr_player-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such event or player. The API answers a server error for the events of an unknown player, so `wagr_player_events` raises `AssetFetchError` there. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `gender`, a request of more than 10 pages of 500 rows, or an argument the API rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an event page without its data. |

### Example {#wagr_player-example}

```python
wagr_player(player_id=34568)
```

## wagr_player_events

A player's events: finish, field strength and ranking points.

**Endpoint URL:** `GET https://worldgolfranking2021api.wagr.com/api/wagr/playerprofile/getPlayerEvents`

**Valid URL:** [https://worldgolfranking2021api.wagr.com/api/wagr/playerprofile/getPlayerEvents?profileId=34568&tab=2025&pageSize=500&pageNumber=1](https://worldgolfranking2021api.wagr.com/api/wagr/playerprofile/getPlayerEvents?profileId=34568&tab=2025&pageSize=500&pageNumber=1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `profileId` | `player_id` |  | `Y` |  | Player id, from ``wagr_rankings`` or ``wagr_event_results``. |
| `tab` | `events` |  |  | `Y` | ``Counting`` for the events in the current ranking, a year such as ``2025``, or ``All``. |
| `pageNumber` | `page` |  |  | `Y` | One page, counted from 1; omitted, every page. |
| `pageSize` | `page_size` |  |  | `Y` | Rows a page, with ``page``. |

### Returns {#wagr_player_events-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | The ranking's id for the player. |
| `event_id` | Int64 | The ranking's id for the event. |
| `event` | String | Name of the event. |
| `event_type` | String | Type of event, such as Collegiate or Junior. |
| `format` | String | How the event was played, in short, such as S/P for stroke play. |
| `country` | String | Country the event was played in. |
| `ranking_year` | Int64 | Year of the ranking week the row belongs to. |
| `ranking_week` | Int64 | Number of the ranking week in its year, 1 to 53. |
| `finish_position` | String | Finish in the event, as the ranking writes it (match play has words, such as Participant). |
| `power` | Float64 | Strength of the field: the higher, the more ranking points on offer. |
| `ranking_points` | Float64 | Ranking points the player earned in the event. |
| `divisor` | Float64 | How much the event counts in the divisor; it falls as the event ages. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#wagr_player_events-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such event or player. The API answers a server error for the events of an unknown player, so `wagr_player_events` raises `AssetFetchError` there. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `gender`, a request of more than 10 pages of 500 rows, or an argument the API rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an event page without its data. |

### Example {#wagr_player_events-example}

```python
wagr_player_events(events='2025', player_id=34568)
```

## wagr_player_ranking_history

A player's rank week by week, with the event played that week.

**Endpoint URL:** `GET https://worldgolfranking2021api.wagr.com/api/wagr/playerprofile/getPlayerRankingGraphData`

**Valid URL:** [https://worldgolfranking2021api.wagr.com/api/wagr/playerprofile/getPlayerRankingGraphData?playerId=34568&minYear=2026&maxYear=2026](https://worldgolfranking2021api.wagr.com/api/wagr/playerprofile/getPlayerRankingGraphData?playerId=34568&minYear=2026&maxYear=2026)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `playerId` | `player_id` |  | `Y` |  | Player id, from ``wagr_rankings`` or ``wagr_event_results``. |
| `minYear` | `first_year` |  | `Y` |  | First ranking year. |
| `maxYear` | `last_year` |  | `Y` |  | Last ranking year. |

### Returns {#wagr_player_ranking_history-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | The ranking's id for the player. |
| `player` | String | Full name of the player. |
| `ranking_year` | Int64 | Year of the ranking week the row belongs to. |
| `ranking_week` | Int64 | Number of the ranking week in its year, 1 to 53. |
| `rank` | Int64 | Place in the ranking that week. |
| `event_id` | Int64 | The ranking's id for the event played that week; null in a week without one. |
| `event` | String | Name of the event played that week; null in a week without one. |
| `finish_position` | String | Finish in the event, as the ranking writes it (match play has words, such as Participant). |
| `ranking_points` | Float64 | Ranking points the player earned in the event. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#wagr_player_ranking_history-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such event or player. The API answers a server error for the events of an unknown player, so `wagr_player_events` raises `AssetFetchError` there. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `gender`, a request of more than 10 pages of 500 rows, or an argument the API rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an event page without its data. |

### Example {#wagr_player_ranking_history-example}

```python
wagr_player_ranking_history(first_year=2026, last_year=2026, player_id=34568)
```

## wagr_number_ones

The players who have been ranked first, by weeks at number one.

**Endpoint URL:** `GET https://worldgolfranking2021api.wagr.com/api/wagr/playernumberones/getPlayerNumberOnes`

**Valid URL:** [https://worldgolfranking2021api.wagr.com/api/wagr/playernumberones/getPlayerNumberOnes?pageNumber=1&pageSize=100&gender=1](https://worldgolfranking2021api.wagr.com/api/wagr/playernumberones/getPlayerNumberOnes?pageNumber=1&pageSize=100&gender=1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `gender` | `gender` |  |  | `Y` | ``men`` or ``women``. |
| `pageNumber` | `page` |  |  | `Y` | Page, counted from 1. |
| `pageSize` | `page_size` |  |  | `Y` | Rows a page. |

### Returns {#wagr_number_ones-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `gender` | String | Whose ranking or event it is: `men` or `women`. |
| `player_id` | Int64 | The ranking's id for the player. |
| `player` | String | Full name of the player. |
| `country` | String | Country the player represents. |
| `weeks_at_number_one` | Int64 | Weeks the player has been ranked first. |
| `current_number_one` | Boolean | Whether the player is ranked first now. |
| `first_ranked_year` | Int64 | Year of the first ranking the player was in. |
| `first_ranked_week` | Int64 | Week of the first ranking the player was in. |
| `turned_pro_year` | Int64 | Year of the ranking week the player turned professional; null for an amateur. |
| `turned_pro_week` | Int64 | Week of the year the player turned professional; null for an amateur. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#wagr_number_ones-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such event or player. The API answers a server error for the events of an unknown player, so `wagr_player_events` raises `AssetFetchError` there. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `gender`, a request of more than 10 pages of 500 rows, or an argument the API rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an event page without its data. |

### Example {#wagr_number_ones-example}

```python
wagr_number_ones(gender='women')
```

## wagr_turned_pro

Ranked amateurs who turned professional, latest first, a page at a time.

**Endpoint URL:** `GET https://worldgolfranking2021api.wagr.com/api/wagr/playersturnedpro/getPlayersTurnedPro`

**Valid URL:** [https://worldgolfranking2021api.wagr.com/api/wagr/playersturnedpro/getPlayersTurnedPro?pageNumber=1&pageSize=25&gender=0](https://worldgolfranking2021api.wagr.com/api/wagr/playersturnedpro/getPlayersTurnedPro?pageNumber=1&pageSize=25&gender=0)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `gender` | `gender` |  |  | `Y` | ``men`` or ``women``. |
| `pageNumber` | `page` |  |  | `Y` | Page, counted from 1. |
| `pageSize` | `page_size` |  |  | `Y` | Rows a page. |

### Returns {#wagr_turned_pro-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `gender` | String | Whose ranking or event it is: `men` or `women`. |
| `player_id` | Int64 | The ranking's id for the player. |
| `player` | String | Full name of the player. |
| `first_name` | String | First name of the player. |
| `last_name` | String | Last name of the player. |
| `country` | String | Country the player represents. |
| `best_rank` | Int64 | Best place the player has held in the ranking. |
| `turned_pro_date` | Date | Date the player turned professional. |
| `first_ranked_year` | Int64 | Year of the first ranking the player was in. |
| `first_ranked_week` | Int64 | Week of the first ranking the player was in. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#wagr_turned_pro-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such event or player. The API answers a server error for the events of an unknown player, so `wagr_player_events` raises `AssetFetchError` there. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `gender`, a request of more than 10 pages of 500 rows, or an argument the API rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an event page without its data. |

### Example {#wagr_turned_pro-example}

```python
wagr_turned_pro(gender='men', page_size=25)
```
