---
title: Golf — DP World Tour page data (europeantour.com; runtime only, no key)
sidebar_label: DP World Tour page data (europeantour.com; runtime only, no key)
description: "Golf — DP World Tour page data (europeantour.com; runtime only, no key) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 12
toc_max_heading_level: 2
---
# Golf — DP World Tour page data (europeantour.com; runtime only, no key)

`sportsdataverse.golf` — 4 endpoints.

> **Note:** Runtime only: each call reads one page of europeantour.com. sdv-py publishes no data from it and ships no bulk tooling. Requests from one process are spaced at least half a second apart. No key.

> **Note:** The site closes its JSON routes to programs, so only what its pages carry is here: the current season, without leaderboards, scorecards or statistics. ESPN has the leaderboards (`espn_golf_leaderboard` with `league="eur"`).

**See also** (this API family):

- [DP World Tour](https://www.europeantour.com/dpworld-tour/) — schedule, rankings and players
- [espn_golf_leaderboard](https://py.sportsdataverse.org/docs/golf/) — ESPN's leaderboards, the DP World Tour included

## dpworld_schedule

The current season's events: dates, courses, purse, points and champions.

**Endpoint URL:** `GET https://www.europeantour.com/{tour}/schedule`

**Valid URL:** [https://www.europeantour.com/dpworld-tour/schedule](https://www.europeantour.com/dpworld-tour/schedule)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `tour` | `tour` |  |  | `Y` | Tour: ``dpworld-tour``, ``hotelplanner-tour`` or ``legends-tour``. |

### Returns {#dpworld_schedule-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `tour` | String | Tour as in the site's addresses: dpworld-tour, hotelplanner-tour or legends-tour. |
| `season` | Int64 | Season, named by the year it ends in. |
| `event_id` | Int64 | Event id: the season and an event number in one integer. |
| `event` | String | Event name with its sponsor. |
| `swing` | String | Part of the season the event belongs to, such as Opening Swing. |
| `start_date` | Date | First day of the event. |
| `end_date` | Date | Last day of the event. |
| `first_tee_time` | Datetime | First tee time of the event (UTC). |
| `country` | String | Country the event is played in, as a three-letter code. |
| `courses` | List | Courses the event is played on. |
| `location` | String | First course with its city and country. |
| `purse` | Int64 | Total prize money in purse_currency. |
| `purse_currency` | String | Currency of the purse as a three-letter code. |
| `counts_for_ranking` | Boolean | True when the event counts toward the season-long ranking. |
| `points` | Float64 | Ranking points the event offers. |
| `ryder_cup_points` | Float64 | Ryder Cup points the event offers. |
| `completed` | Boolean | True once the event is finished. |
| `winner_id` | Int64 | player_id of the champion; missing until the event is finished. |
| `winner_first_name` | String | First name of the champion. |
| `winner_last_name` | String | Last name of the champion, as the tour prints it. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#dpworld_schedule-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such page (HTTP 404). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `tour`, or an argument the site rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or a page without its data. |

### Example {#dpworld_schedule-example}

```python
dpworld_schedule()
```

## dpworld_rankings

The season-long ranking: rank, movement, points, events and finishes (none on the Legends Tour).

**Endpoint URL:** `GET https://www.europeantour.com/{tour}/rankings`

**Valid URL:** [https://www.europeantour.com/dpworld-tour/rankings](https://www.europeantour.com/dpworld-tour/rankings)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `tour` | `tour` |  |  | `Y` | Tour: ``dpworld-tour``, ``hotelplanner-tour`` or ``legends-tour``. |

### Returns {#dpworld_rankings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `tour` | String | Tour as in the site's addresses: dpworld-tour, hotelplanner-tour or legends-tour. |
| `season` | Int64 | Season, named by the year it ends in. |
| `ranking_id` | Int64 | Id of the ranking list. |
| `ranking` | String | Name of the ranking list, such as Race to Dubai or a swing of it. |
| `season_long` | Boolean | True for the season-long ranking, False for a part of the season. |
| `rank` | Int64 | Position in the ranking; missing when unranked. |
| `display_rank` | String | Position as shown, with T for a tie. |
| `rank_change` | Int64 | Places gained since the previous event; negative is places lost. |
| `player_id` | Int64 | European Tour group player id. |
| `first_name` | String | First name of the player. |
| `last_name` | String | Last name of the player, as the tour prints it. |
| `country` | String | Country as a three-letter code. |
| `birth_date` | Date | Player's date of birth. |
| `points` | Float64 | Points in this ranking. |
| `events_played` | Int64 | Events played this season. |
| `wins` | Int64 | Events won this season. |
| `seconds` | Int64 | Second-place finishes this season. |
| `thirds` | Int64 | Third-place finishes this season. |
| `fourth_to_tenth` | Int64 | Finishes from fourth to tenth this season. |
| `note` | String | Remark the tour attaches to the player, such as Qualifying School graduate. |
| `through_event_id` | Int64 | event_id of the last event the ranking includes. |
| `through_event` | String | Name of the last event the ranking includes. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#dpworld_rankings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such page (HTTP 404). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `tour`, or an argument the site rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or a page without its data. |

### Example {#dpworld_rankings-example}

```python
dpworld_rankings()
```

## dpworld_players

The tour's players: country, ranking, world ranking, wins and seasons played (none on the Legends Tour).

**Endpoint URL:** `GET https://www.europeantour.com/{tour}/players`

**Valid URL:** [https://www.europeantour.com/dpworld-tour/players](https://www.europeantour.com/dpworld-tour/players)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `tour` | `tour` |  |  | `Y` | Tour: ``dpworld-tour``, ``hotelplanner-tour`` or ``legends-tour``. |

### Returns {#dpworld_players-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `tour` | String | Tour as in the site's addresses: dpworld-tour, hotelplanner-tour or legends-tour. |
| `player_id` | Int64 | European Tour group player id. |
| `first_name` | String | First name of the player. |
| `last_name` | String | Last name of the player, as the tour prints it. |
| `country` | String | Country as a three-letter code. |
| `rank` | Int64 | Position in the season-long ranking; missing when unranked. |
| `points` | Float64 | Points in the tour's season-long ranking. |
| `events_played` | Int64 | Events played this season. |
| `wins` | Int64 | Events won this season. |
| `career_wins` | Int64 | Events the player has won on the tour in all seasons. |
| `world_rank` | Int64 | Official World Golf Ranking position; missing when unranked. |
| `seasons` | List | Seasons the player has played on the tour. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#dpworld_players-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such page (HTTP 404). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `tour`, or an argument the site rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or a page without its data. |

### Example {#dpworld_players-example}

```python
dpworld_players()
```

## dpworld_recent_winners

The tour's latest winners.

**Endpoint URL:** `GET https://www.europeantour.com/{tour}/players`

**Valid URL:** [https://www.europeantour.com/dpworld-tour/players](https://www.europeantour.com/dpworld-tour/players)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `tour` | `tour` |  |  | `Y` | Tour: ``dpworld-tour``, ``hotelplanner-tour`` or ``legends-tour``. |

### Returns {#dpworld_recent_winners-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `tour` | String | Tour as in the site's addresses: dpworld-tour, hotelplanner-tour or legends-tour. |
| `order` | Int64 | Order of the list; 1 is the latest winner. |
| `player_id` | Int64 | European Tour group player id. |
| `first_name` | String | First name of the player. |
| `last_name` | String | Last name of the player, as the tour prints it. |
| `country` | String | Country as a three-letter code. |
| `rank` | Int64 | Position in the season-long ranking; missing when unranked. |
| `world_rank` | Int64 | Official World Golf Ranking position; missing when unranked. |
| `career_wins` | Int64 | Events the player has won on the tour in all seasons. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#dpworld_recent_winners-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such page (HTTP 404). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `tour`, or an argument the site rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or a page without its data. |

### Example {#dpworld_recent_winners-example}

```python
dpworld_recent_winners()
```
