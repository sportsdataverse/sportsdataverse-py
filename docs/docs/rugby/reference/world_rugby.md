---
title: Rugby union — World Rugby API v3 (api.wr-rims-prod.pulselive.com; runtime only, no key)
sidebar_label: World Rugby API v3 (api.wr-rims-prod.pulselive.com; runtime only, no key)
description: "Rugby union — World Rugby API v3 (api.wr-rims-prod.pulselive.com; runtime only, no key) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 10
toc_max_heading_level: 2
---
# Rugby union — World Rugby API v3 (api.wr-rims-prod.pulselive.com; runtime only, no key)

`sportsdataverse.rugby` — 10 endpoints.

> **Note:** Runtime only: calls go to the API behind world.rugby when you run a function. It is undocumented and the site's terms do not allow bulk collection, so sdv-py publishes no data from it and ships no bulk tooling. Requests from one process are spaced at least half a second apart. No key.

> **Note:** Match, event and player ids are strings, most of them UUIDs. `world_rugby_matches` follows every page of its date range; past 40 pages it raises `ValueError` rather than return part of the answer.

**See also** (this API family):

- [World Rugby](https://www.world.rugby/) — rankings, fixtures and results pages
- [espn_rugby_scoreboard](https://py.sportsdataverse.org/docs/rugby/) — ESPN's rugby union scoreboards

## world_rugby_rankings

The current World Rugby rankings: position, points and the previous position and points.

**Endpoint URL:** `GET https://api.wr-rims-prod.pulselive.com/rugby/v3/rankings/{sport}`

**Valid URL:** [https://api.wr-rims-prod.pulselive.com/rugby/v3/rankings/mru](https://api.wr-rims-prod.pulselive.com/rugby/v3/rankings/mru)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `sport` | `sport` |  |  | `Y` | ``mru`` for men, ``wru`` for women. |

### Returns {#world_rugby_rankings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `ranking` | String | Name of the ranking list. |
| `effective_date` | Date | Date the list took effect. |
| `position` | Int64 | Position in the rankings. |
| `previous_position` | Int64 | Position on the previous list. |
| `team_id` | String | World Rugby team id. |
| `team_name` | String | Name of the team. |
| `team_abbreviation` | String | Short code of the team. |
| `points` | Float64 | Ranking points. |
| `previous_points` | Float64 | Ranking points on the previous list. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#world_rugby_rankings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such match, event, team or player. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. Also more pages than one call may fetch; narrow the arguments or pass `page`. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#world_rugby_rankings-example}

```python
world_rugby_rankings()
```

## world_rugby_matches

Fixtures and results between two dates.

**Endpoint URL:** `GET https://api.wr-rims-prod.pulselive.com/rugby/v3/match`

**Valid URL:** [https://api.wr-rims-prod.pulselive.com/rugby/v3/match?pageSize=100&sort=asc&startDate=2026-11-20&endDate=2026-11-22&sport=mru](https://api.wr-rims-prod.pulselive.com/rugby/v3/match?pageSize=100&sort=asc&startDate=2026-11-20&endDate=2026-11-22&sport=mru)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `startDate` | `start_date` |  | `Y` |  | First day (YYYY-MM-DD). |
| `endDate` | `end_date` |  | `Y` |  | Last day (YYYY-MM-DD). |
| `sport` | `sport` |  |  | `Y` | ``mru`` men, ``wru`` women, ``mrs`` men's sevens, ``wrs`` women's sevens; omitted, all. |
| `page` | `page` |  |  | `Y` | One page (from 0) instead of all. |

### Returns {#world_rugby_matches-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `match_id` | String | World Rugby match id. |
| `event_id` | String | World Rugby event id. |
| `event_name` | String | Name of the tournament or tour. |
| `sport` | String | mru or wru for fifteens, mrs or wrs for sevens (men's, women's). |
| `competition` | String | Competition the match counts for. |
| `description` | String | World Rugby's label for the match, such as Match 32. |
| `event_phase` | String | Phase of the event, such as Pool A or Final. |
| `match_date` | Date | Date of the match at the venue. |
| `kickoff` | Datetime | Kick-off time, UTC. |
| `status` | String | State code: U upcoming, L codes live, C complete, CC canceled. |
| `home_team_id` | String | World Rugby id of the home team. |
| `home_team_name` | String | Name of the home team. |
| `home_team_abbreviation` | String | Short code of the home team. |
| `home_score` | Int64 | Points scored by the home team. |
| `away_team_id` | String | World Rugby id of the away team. |
| `away_team_name` | String | Name of the away team. |
| `away_team_abbreviation` | String | Short code of the away team. |
| `away_score` | Int64 | Points scored by the away team. |
| `outcome` | String | A home win, B away win, D draw, N no result yet. |
| `venue_id` | String | World Rugby venue id. |
| `venue_name` | String | Name of the stadium. |
| `venue_city` | String | City of the stadium. |
| `venue_country` | String | Country of the stadium. |
| `attendance` | Int64 | Attendance; often not reported. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#world_rugby_matches-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such match, event, team or player. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. Also more pages than one call may fetch; narrow the arguments or pass `page`. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#world_rugby_matches-example}

```python
world_rugby_matches(end_date='2026-11-22', sport='mru', start_date='2026-11-20')
```

## world_rugby_match_lineups

Both team sheets of a match: one row per player with position, jersey, captaincy and caps.

**Endpoint URL:** `GET https://api.wr-rims-prod.pulselive.com/rugby/v3/match/{match_id}/summary`

**Valid URL:** [https://api.wr-rims-prod.pulselive.com/rugby/v3/match/9cc660b2-da6d-432e-95c2-6826b9119d22/summary](https://api.wr-rims-prod.pulselive.com/rugby/v3/match/9cc660b2-da6d-432e-95c2-6826b9119d22/summary)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `match_id` | `match_id` |  | `Y` |  | Match id, from ``world_rugby_matches``. |

### Returns {#world_rugby_match_lineups-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `match_id` | String | World Rugby match id. |
| `home_away` | String | home or away side of the match. |
| `team_id` | String | World Rugby team id. |
| `team_name` | String | Name of the team. |
| `player_id` | String | World Rugby player id. |
| `player_name` | String | Player's full name. |
| `jersey` | Int64 | Shirt number of the player. |
| `position` | String | Position code or shirt number the player lined up in. |
| `position_label` | String | Position in words, such as Scrum Half. |
| `lineup_order` | Int64 | Order on the team sheet. |
| `captain` | Boolean | True for the captain. |
| `replacement` | Boolean | True for a player who started on the bench. |
| `caps` | Int64 | Caps won before the match. |
| `birth_date` | Date | Player's date of birth. |
| `country` | String | Country the feed lists for the player; not always the team they play for. |
| `height` | Int64 | Height in centimetres; null when not given. |
| `weight` | Int64 | Weight in kilograms; null when not given. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#world_rugby_match_lineups-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such match, event, team or player. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. Also more pages than one call may fetch; narrow the arguments or pass `page`. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#world_rugby_match_lineups-example}

```python
world_rugby_match_lineups(match_id='9cc660b2-da6d-432e-95c2-6826b9119d22')
```

## world_rugby_match_timeline

A match's scores, cards and substitutions in order.

**Endpoint URL:** `GET https://api.wr-rims-prod.pulselive.com/rugby/v3/match/{match_id}/timeline`

**Valid URL:** [https://api.wr-rims-prod.pulselive.com/rugby/v3/match/9cc660b2-da6d-432e-95c2-6826b9119d22/timeline](https://api.wr-rims-prod.pulselive.com/rugby/v3/match/9cc660b2-da6d-432e-95c2-6826b9119d22/timeline)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `match_id` | `match_id` |  | `Y` |  | Match id, from ``world_rugby_matches``. |

### Returns {#world_rugby_match_timeline-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `match_id` | String | World Rugby match id. |
| `event_number` | Int64 | Order of the event in the match, from 1. |
| `phase` | String | Phase of play: L1 and L2 halves, C complete. |
| `clock_seconds` | Int64 | Match clock in seconds. |
| `clock` | String | Match clock as MM:SS. |
| `type` | String | World Rugby's code of the event. |
| `type_label` | String | Event in words, such as Try, Conversion or Sub On. |
| `group` | String | Event group code, such as Try, Con or Pen. |
| `points` | Int64 | Points the event was worth. |
| `home_away` | String | home or away side of the match. |
| `team_id` | String | World Rugby team id. |
| `team_name` | String | Name of the team. |
| `player_id` | String | World Rugby player id. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#world_rugby_match_timeline-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such match, event, team or player. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. Also more pages than one call may fetch; narrow the arguments or pass `page`. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#world_rugby_match_timeline-example}

```python
world_rugby_match_timeline(match_id='9cc660b2-da6d-432e-95c2-6826b9119d22')
```

## world_rugby_match_stats

Team and player statistics of a covered match, one row per statistic.

**Endpoint URL:** `GET https://api.wr-rims-prod.pulselive.com/rugby/v3/match/{match_id}/stats`

**Valid URL:** [https://api.wr-rims-prod.pulselive.com/rugby/v3/match/9cc660b2-da6d-432e-95c2-6826b9119d22/stats](https://api.wr-rims-prod.pulselive.com/rugby/v3/match/9cc660b2-da6d-432e-95c2-6826b9119d22/stats)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `match_id` | `match_id` |  | `Y` |  | Match id, from ``world_rugby_matches``. |

### Returns {#world_rugby_match_stats-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `match_id` | String | World Rugby match id. |
| `home_away` | String | home or away side of the match. |
| `team_id` | String | World Rugby team id. |
| `team_name` | String | Name of the team. |
| `player_id` | String | World Rugby player id. |
| `player_name` | String | Player's full name. |
| `jersey` | Int64 | Shirt number of the player. |
| `position_label` | String | Position in words, such as Scrum Half. |
| `stat` | String | Name of the statistic. |
| `value` | Float64 | Value of the statistic. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#world_rugby_match_stats-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such match, event, team or player. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. Also more pages than one call may fetch; narrow the arguments or pass `page`. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#world_rugby_match_stats-example}

```python
world_rugby_match_stats(match_id='9cc660b2-da6d-432e-95c2-6826b9119d22')
```

## world_rugby_events

Tournaments and tours, newest first, with the event_id the other event functions take.

**Endpoint URL:** `GET https://api.wr-rims-prod.pulselive.com/rugby/v3/event`

**Valid URL:** [https://api.wr-rims-prod.pulselive.com/rugby/v3/event?pageSize=100&sort=desc&page=0](https://api.wr-rims-prod.pulselive.com/rugby/v3/event?pageSize=100&sort=desc&page=0)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `page` | `page` |  |  | `Y` | Page number, from 0; 100 events a page, newest first. |

### Returns {#world_rugby_events-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `event_id` | String | World Rugby event id. |
| `event_name` | String | Name of the tournament or tour. |
| `sport` | String | mru or wru for fifteens, mrs or wrs for sevens (men's, women's). |
| `abbreviation` | String | Short name of the event. |
| `start_date` | Date | First day of the event. |
| `end_date` | Date | Last day of the event. |
| `status` | String | State code: U upcoming, L codes live, C complete, CC canceled. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#world_rugby_events-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such match, event, team or player. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. Also more pages than one call may fetch; narrow the arguments or pass `page`. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#world_rugby_events-example}

```python
world_rugby_events()
```

## world_rugby_event_schedule

An event's matches.

**Endpoint URL:** `GET https://api.wr-rims-prod.pulselive.com/rugby/v3/event/{event_id}/schedule`

**Valid URL:** [https://api.wr-rims-prod.pulselive.com/rugby/v3/event/795ee1f0-cbee-4c72-b0b2-aadf1546a18e/schedule](https://api.wr-rims-prod.pulselive.com/rugby/v3/event/795ee1f0-cbee-4c72-b0b2-aadf1546a18e/schedule)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `event_id` | `event_id` |  | `Y` |  | Event id, from ``world_rugby_events``. |

### Returns {#world_rugby_event_schedule-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `match_id` | String | World Rugby match id. |
| `event_id` | String | World Rugby event id. |
| `event_name` | String | Name of the tournament or tour. |
| `sport` | String | mru or wru for fifteens, mrs or wrs for sevens (men's, women's). |
| `competition` | String | Competition the match counts for. |
| `description` | String | World Rugby's label for the match, such as Match 32. |
| `event_phase` | String | Phase of the event, such as Pool A or Final. |
| `match_date` | Date | Date of the match at the venue. |
| `kickoff` | Datetime | Kick-off time, UTC. |
| `status` | String | State code: U upcoming, L codes live, C complete, CC canceled. |
| `home_team_id` | String | World Rugby id of the home team. |
| `home_team_name` | String | Name of the home team. |
| `home_team_abbreviation` | String | Short code of the home team. |
| `home_score` | Int64 | Points scored by the home team. |
| `away_team_id` | String | World Rugby id of the away team. |
| `away_team_name` | String | Name of the away team. |
| `away_team_abbreviation` | String | Short code of the away team. |
| `away_score` | Int64 | Points scored by the away team. |
| `outcome` | String | A home win, B away win, D draw, N no result yet. |
| `venue_id` | String | World Rugby venue id. |
| `venue_name` | String | Name of the stadium. |
| `venue_city` | String | City of the stadium. |
| `venue_country` | String | Country of the stadium. |
| `attendance` | Int64 | Attendance; often not reported. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#world_rugby_event_schedule-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such match, event, team or player. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. Also more pages than one call may fetch; narrow the arguments or pass `page`. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#world_rugby_event_schedule-example}

```python
world_rugby_event_schedule(event_id='795ee1f0-cbee-4c72-b0b2-aadf1546a18e')
```

## world_rugby_event_standings

An event's pool tables.

**Endpoint URL:** `GET https://api.wr-rims-prod.pulselive.com/rugby/v3/event/{event_id}/standings`

**Valid URL:** [https://api.wr-rims-prod.pulselive.com/rugby/v3/event/795ee1f0-cbee-4c72-b0b2-aadf1546a18e/standings](https://api.wr-rims-prod.pulselive.com/rugby/v3/event/795ee1f0-cbee-4c72-b0b2-aadf1546a18e/standings)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `event_id` | `event_id` |  | `Y` |  | Event id, from ``world_rugby_events``. |

### Returns {#world_rugby_event_standings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `event_id` | String | World Rugby event id. |
| `table` | String | Name of the pool. |
| `position` | String | Position in the pool. |
| `team_id` | String | World Rugby team id. |
| `team_name` | String | Name of the team. |
| `team_abbreviation` | String | Short code of the team. |
| `played` | Int64 | Matches played in the pool. |
| `won` | Int64 | Matches won in the pool. |
| `drawn` | Int64 | Matches drawn in the pool. |
| `lost` | Int64 | Matches lost in the pool. |
| `points_for` | Int64 | Points scored in the pool. |
| `points_against` | Int64 | Points conceded in the pool. |
| `tries_for` | Int64 | Tries scored in the pool. |
| `tries_against` | Int64 | Tries conceded in the pool. |
| `bonus_points` | Int64 | Bonus points earned in the pool. |
| `points` | Int64 | Table points in the pool. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#world_rugby_event_standings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such match, event, team or player. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. Also more pages than one call may fetch; narrow the arguments or pass `page`. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#world_rugby_event_standings-example}

```python
world_rugby_event_standings(event_id='795ee1f0-cbee-4c72-b0b2-aadf1546a18e')
```

## world_rugby_event_squad

One team's squad at an event.

**Endpoint URL:** `GET https://api.wr-rims-prod.pulselive.com/rugby/v3/event/{event_id}/squad/{team_id}`

**Valid URL:** [https://api.wr-rims-prod.pulselive.com/rugby/v3/event/795ee1f0-cbee-4c72-b0b2-aadf1546a18e/squad/52](https://api.wr-rims-prod.pulselive.com/rugby/v3/event/795ee1f0-cbee-4c72-b0b2-aadf1546a18e/squad/52)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `event_id` | `event_id` |  | `Y` |  | Event id, from ``world_rugby_events``. |
| `team_id` | `team_id` |  | `Y` |  | Team id, from ``world_rugby_event_schedule``. |

### Returns {#world_rugby_event_squad-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `event_id` | String | World Rugby event id. |
| `team_id` | String | World Rugby team id. |
| `team_name` | String | Name of the team. |
| `player_id` | String | World Rugby player id. |
| `player_name` | String | Player's full name. |
| `jersey` | Int64 | Shirt number of the player. |
| `position` | String | Position code of the player. |
| `position_label` | String | Shirt number or position in words, as published. |
| `birth_date` | Date | Player's date of birth. |
| `height` | Int64 | Height in centimetres; null when not given. |
| `weight` | Int64 | Weight in kilograms; null when not given. |
| `debut_date` | Date | Date of the player's Test debut. |
| `matches` | Int64 | Tests played by the player. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#world_rugby_event_squad-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such match, event, team or player. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. Also more pages than one call may fetch; narrow the arguments or pass `page`. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#world_rugby_event_squad-example}

```python
world_rugby_event_squad(event_id='795ee1f0-cbee-4c72-b0b2-aadf1546a18e', team_id='52')
```

## world_rugby_player

One player's record: names, birth date, country and measurements.

**Endpoint URL:** `GET https://api.wr-rims-prod.pulselive.com/rugby/v3/player/{player_id}`

**Valid URL:** [https://api.wr-rims-prod.pulselive.com/rugby/v3/player/8fd4b914-3b34-47f0-b0f7-4d668337f1f7](https://api.wr-rims-prod.pulselive.com/rugby/v3/player/8fd4b914-3b34-47f0-b0f7-4d668337f1f7)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `player_id` | `player_id` |  | `Y` |  | Player id, from ``world_rugby_match_lineups``. |

### Returns {#world_rugby_player-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `player_id` | String | World Rugby player id. |
| `player_name` | String | Player's full name. |
| `first_name` | String | Player's first name. |
| `last_name` | String | Player's last name. |
| `country` | String | Country the feed lists for the player; not always the team they play for. |
| `gender` | String | Player's gender: M or F. |
| `birth_date` | Date | Player's date of birth. |
| `height` | Int64 | Height in centimetres; null when not given. |
| `weight` | Int64 | Weight in kilograms; null when not given. |
| `first_match_date` | Date | Date of the first match on record. |
| `last_match_date` | Date | Date of the latest match on record. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#world_rugby_player-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such match, event, team or player. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. Also more pages than one call may fetch; narrow the arguments or pass `page`. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#world_rugby_player-example}

```python
world_rugby_player(player_id='8fd4b914-3b34-47f0-b0f7-4d668337f1f7')
```
