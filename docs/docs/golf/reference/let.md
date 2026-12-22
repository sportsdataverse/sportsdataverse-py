---
title: Golf — Ladies European Tour data files (ladieseuropeantour.com; runtime only, no key)
sidebar_label: Ladies European Tour data files (ladieseuropeantour.com; runtime only, no key)
description: "Golf — Ladies European Tour data files (ladieseuropeantour.com; runtime only, no key) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 14
toc_max_heading_level: 2
---
# Golf — Ladies European Tour data files (ladieseuropeantour.com; runtime only, no key)

`sportsdataverse.golf` — 13 endpoints.

> **Note:** Runtime only: each call reads one of the data files behind ladieseuropeantour.com, which are undocumented. sdv-py publishes no data from them and ships no bulk tooling. Separate calls from one process are spaced at least half a second apart. No key.

> **Note:** The files also hold staff and club contacts and keys of the site. They are removed before anything is returned, with `return_parsed=False` too.

> **Note:** Hole by hole scores are there from at least 2005. Putts, fairways, greens and driving distance are recorded for some recent tournaments only, and are null elsewhere.

> **Note:** The Solheim Cup is team match play: it is in `let_schedule`, but the leaderboard, hole and tee time functions return no rows for it.

> **Note:** Player ids and tournament codes are the tour's own.

**See also** (this API family):

- [Ladies European Tour](https://ladieseuropeantour.com/) — schedule, leaderboards and players
- [lpga_leaderboard](https://py.sportsdataverse.org/docs/golf/) — the LPGA and Epson Tour

## let_schedule

A season's tournaments: dates, course, par and length by hole, purse, field size and winner.

**Endpoint URL:** `GET https://api.euro.ocs-software.com/let/cache/let/{season}/tmticx`

**Valid URL:** [https://api.euro.ocs-software.com/let/cache/let/2026/tmticx](https://api.euro.ocs-software.com/let/cache/let/2026/tmticx)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY), from 1979. |

### Returns {#let_schedule-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (year) of the tournament. |
| `event_id` | String | The tour's code for the tournament, as the other `let_*` functions take it. |
| `event` | String | Name of the tournament. |
| `event_type` | String | Kind of tournament, such as LET Tournament or Pre-Qualifying. |
| `start_date` | Date | First day of the tournament; null while it is to be confirmed. |
| `end_date` | Date | Last day of the tournament; null while it is to be confirmed. |
| `rounds` | Int64 | Rounds the tournament is played over. |
| `rounds_played` | Int64 | Rounds completed so far. |
| `field_size` | Int64 | Number of players in the field. |
| `major` | Boolean | Whether the tournament is a major. |
| `match_play` | Boolean | Whether the tournament is match play. |
| `canceled` | Boolean | Whether the tournament was canceled. |
| `final` | Boolean | Whether the result is final. |
| `course` | String | Name of the course. |
| `city` | String | City of the course. |
| `country` | String | Country of the course. |
| `latitude` | Float64 | Latitude of the course in degrees; null where the file has none. |
| `longitude` | Float64 | Longitude of the course in degrees; null where the file has none. |
| `par` | Int64 | Par of the course. |
| `hole_pars` | List | Par of each hole, in order. |
| `hole_yards` | List | Length of each hole in yards, in order. |
| `purse` | Int64 | Prize fund as announced, in `purse_currency`; null where none is published. |
| `purse_currency` | String | Currency of the announced prize fund, as a three-letter code; `$` where the file does not say whose dollar. |
| `winner_id` | Int64 | The tour's id for the winner; null before the end. |
| `winner` | String | Name of the winner, with their country. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#let_schedule-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such season, tournament, table or player, or a round without published tee times. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The site rejected the request (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit or a server error. |

### Example {#let_schedule-example}

```python
let_schedule(season=2026)
```

## let_players

The players of a season: name, country, and when each turned professional and joined the tour.

**Endpoint URL:** `GET https://api.euro.ocs-software.com/let/cache/let/{season}/tmticx`

**Valid URL:** [https://api.euro.ocs-software.com/let/cache/let/2026/tmticx](https://api.euro.ocs-software.com/let/cache/let/2026/tmticx)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY), from 1979. |

### Returns {#let_players-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (year) the row belongs to. |
| `player_id` | Int64 | The tour's id for the player. |
| `player` | String | Full name of the player. |
| `first_name` | String | First name of the player. |
| `last_name` | String | Last name of the player. |
| `country` | String | Country of the player, as a three-letter code. |
| `turned_pro_year` | Int64 | Year the player turned professional; null where unknown. |
| `joined_tour_year` | Int64 | Year the player joined the tour; null where unknown. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#let_players-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such season, tournament, table or player, or a round without published tee times. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The site rejected the request (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit or a server error. |

### Example {#let_players-example}

```python
let_players(season=2026)
```

## let_tables

The standings and statistics a season has, with the code that asks for each.

**Endpoint URL:** `GET https://api.euro.ocs-software.com/let/cache/let/{season}/tmticx`

**Valid URL:** [https://api.euro.ocs-software.com/let/cache/let/2026/tmticx](https://api.euro.ocs-software.com/let/cache/let/2026/tmticx)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY), from 1979. |

### Returns {#let_tables-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (year) the row belongs to. |
| `kind` | String | Which function reads the table: `standings` or `statistics`. |
| `table_id` | String | Code to pass to `let_standings` or `let_statistics`. |
| `table` | String | Name of the standings table or statistic. |
| `short_name` | String | Short name of the table or statistic. |
| `tour` | String | Tour the table belongs to, such as LET. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#let_tables-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such season, tournament, table or player, or a round without published tee times. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The site rejected the request (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit or a server error. |

### Example {#let_tables-example}

```python
let_tables(season=2026)
```

## let_standings

One table of a season's standings: position, points or money, wins and top tens.

**Endpoint URL:** `GET https://api.euro.ocs-software.com/let/cache/let/{season}/{season}-ooms-oom-{table_id}.json`

**Valid URL:** [https://api.euro.ocs-software.com/let/cache/let/2026/2026-ooms-oom-PT.json](https://api.euro.ocs-software.com/let/cache/let/2026/2026-ooms-oom-PT.json)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY), from 1979. |
| `table_id` | `table_id` |  |  | `Y` | Code of the table, from ``let_tables``: ``PT`` Order of Merit, ``OM`` Money List, ``RK`` Rookie of the Year. |

### Returns {#let_standings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (year) the row belongs to. |
| `table_id` | String | Code of the table, as `let_standings` takes it. |
| `table` | String | Name of the table, such as Order of Merit. |
| `position` | Int64 | Place in the table. |
| `player_id` | Int64 | The tour's id for the player. |
| `player` | String | Full name of the player. |
| `first_name` | String | First name of the player. |
| `last_name` | String | Last name of the player. |
| `country` | String | Country of the player, as a three-letter code. |
| `value` | Float64 | What the table ranks by: points, or euros in the Money List. |
| `events_played` | Int64 | Tournaments played in the season. |
| `rounds_played` | Int64 | Rounds played in the season. |
| `wins` | Int64 | Tournaments won in the season. |
| `top_tens` | Int64 | Top-ten finishes in the season. |
| `low_round` | Int64 | Lowest round of the season, in strokes. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#let_standings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such season, tournament, table or player, or a round without published tee times. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The site rejected the request (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit or a server error. |

### Example {#let_standings-example}

```python
let_standings(season=2026)
```

## let_statistics

One statistic for a season: every ranked player's position and value.

**Endpoint URL:** `GET https://api.euro.ocs-software.com/let/cache/let/{season}/{season}-stats-stats-{statistic_id}.json`

**Valid URL:** [https://api.euro.ocs-software.com/let/cache/let/2026/2026-stats-stats-Z2.json](https://api.euro.ocs-software.com/let/cache/let/2026/2026-stats-stats-Z2.json)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY), from 1979. |
| `statistic_id` | `statistic_id` |  |  | `Y` | Code of the statistic, from ``let_tables``: ``X1`` stroke average, ``Z2`` driving distance, ``Z3`` greens in regulation, ``Z5`` putts a round. |

### Returns {#let_statistics-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (year) the row belongs to. |
| `statistic_id` | String | Code of the statistic, as `let_statistics` takes it. |
| `statistic` | String | Name of the statistic. |
| `position` | Int64 | Place in the statistic. |
| `player_id` | Int64 | The tour's id for the player. |
| `player` | String | Full name of the player. |
| `first_name` | String | First name of the player. |
| `last_name` | String | Last name of the player. |
| `country` | String | Country of the player, as a three-letter code. |
| `value` | Float64 | The player's value in the statistic, in its own unit (strokes, yards, percent). |
| `events_played` | Int64 | Tournaments played in the season. |
| `rounds_played` | Int64 | Rounds played in the season. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#let_statistics-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such season, tournament, table or player, or a round without published tee times. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The site rejected the request (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit or a server error. |

### Example {#let_statistics-example}

```python
let_statistics(season=2026, statistic_id='Z2')
```

## let_prize_money

What a tournament pays each finishing place.

**Endpoint URL:** `GET https://api.euro.ocs-software.com/let/cache/let/{season}/{season}-{event_id}-tmticx.json`

**Valid URL:** [https://api.euro.ocs-software.com/let/cache/let/2026/2026-1918-tmticx.json](https://api.euro.ocs-software.com/let/cache/let/2026/2026-1918-tmticx.json)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY), from 1979. |
| `event_id` | `event_id` |  | `Y` |  | Tournament code, from ``let_schedule``. It is text: older ones look like ``TM01``. |

### Returns {#let_prize_money-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (year) the row belongs to. |
| `event_id` | String | The tour's code for the tournament, as the other `let_*` functions take it. |
| `event` | String | Name of the tournament. |
| `fund` | String | Name of the prize fund. |
| `fund_total` | Float64 | Total of the prize fund, in euros. |
| `place` | Int64 | Finishing place the prize goes to. |
| `prize_money` | Float64 | Prize for the place, in euros. |
| `prize_percent` | Float64 | Share of the prize fund, in percent. |
| `purse` | Int64 | Prize fund as announced, in `purse_currency`; null where none is published. |
| `purse_currency` | String | Currency of the announced prize fund, as a three-letter code; `$` where the file does not say whose dollar. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#let_prize_money-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such season, tournament, table or player, or a round without published tee times. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The site rejected the request (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit or a server error. |

### Example {#let_prize_money-example}

```python
let_prize_money(event_id='1918', season=2026)
```

## let_results

A tournament's final result: finish, score by round, the cut, points and prize money.

**Endpoint URL:** `GET https://api.euro.ocs-software.com/let/cache/let/{season}/{season}-{event_id}-result-result-PF.json`

**Valid URL:** [https://api.euro.ocs-software.com/let/cache/let/2026/2026-1918-result-result-PF.json](https://api.euro.ocs-software.com/let/cache/let/2026/2026-1918-result-result-PF.json)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY), from 1979. |
| `event_id` | `event_id` |  | `Y` |  | Tournament code, from ``let_schedule``. It is text: older ones look like ``TM01``. |

### Returns {#let_results-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (year) the row belongs to. |
| `event_id` | String | The tour's code for the tournament, as the other `let_*` functions take it. |
| `event` | String | Name of the tournament. |
| `position` | Int64 | Place as the tour lists it, for players who missed the cut or retired too (see `made_cut` and `status`). |
| `player_id` | Int64 | The tour's id for the player. |
| `player` | String | Full name of the player. |
| `first_name` | String | First name of the player. |
| `last_name` | String | Last name of the player. |
| `country` | String | Country of the player, as a three-letter code. |
| `amateur` | Boolean | Whether the player is an amateur; null where the file does not say. |
| `score` | Int64 | Total strokes over the rounds played. |
| `to_par` | Int64 | Total strokes over or under par. |
| `status` | String | Why the player has no finish, such as `WDN` (withdrew) or `RTD` (retired); null otherwise. |
| `round_scores` | List | Strokes in each round, in order. |
| `made_cut` | Boolean | Whether the player made the cut; null where there was none or the player withdrew. |
| `qualified` | Boolean | Whether the player qualified, in a qualifying event; null in any other. |
| `prize_money` | Float64 | Prize money won, in `currency`; null for an amateur. |
| `currency` | String | Currency of `prize_money`: euros, whatever the purse was announced in. |
| `points` | Float64 | Order of Merit points earned. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#let_results-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such season, tournament, table or player, or a round without published tee times. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The site rejected the request (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit or a server error. |

### Example {#let_results-example}

```python
let_results(event_id='1918', season=2026)
```

## let_leaderboard

A tournament's leaderboard, live or final: position, score and to par by round.

**Endpoint URL:** `GET https://api.euro.ocs-software.com/let/cache/let/{season}/{season}-{event_id}-scores-latest.json`

**Valid URL:** [https://api.euro.ocs-software.com/let/cache/let/2026/2026-1918-scores-latest.json](https://api.euro.ocs-software.com/let/cache/let/2026/2026-1918-scores-latest.json)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY), from 1979. |
| `event_id` | `event_id` |  | `Y` |  | Tournament code, from ``let_schedule``. It is text: older ones look like ``TM01``. |

### Returns {#let_leaderboard-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (year) the row belongs to. |
| `event_id` | String | The tour's code for the tournament, as the other `let_*` functions take it. |
| `event` | String | Name of the tournament. |
| `position` | Int64 | Place on the leaderboard; null for a player without one. |
| `player_id` | Int64 | The tour's id for the player. |
| `player` | String | Full name of the player. |
| `first_name` | String | First name of the player. |
| `last_name` | String | Last name of the player. |
| `country` | String | Country of the player, as a three-letter code. |
| `amateur` | Boolean | Whether the player is an amateur; null where the file does not say. |
| `world_rank` | Int64 | Place in the women's world ranking; null for a player who is not ranked. |
| `score` | Int64 | Total strokes over the rounds played. |
| `to_par` | Int64 | Total strokes over or under par. |
| `status` | String | Why the player has no finish, such as `WDN` (withdrew) or `RTD` (retired); null otherwise. |
| `round_scores` | List | Strokes in each round, in order. |
| `rounds_to_par` | List | Strokes over or under par in each round, in order. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#let_leaderboard-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such season, tournament, table or player, or a round without published tee times. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The site rejected the request (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit or a server error. |

### Example {#let_leaderboard-example}

```python
let_leaderboard(event_id='1918', season=2026)
```

## let_hole_scores

Every hole of a tournament: score, par, putts, fairway, green, sand save and driving distance.

**Endpoint URL:** `GET https://api.euro.ocs-software.com/let/cache/let/{season}/{season}-{event_id}-scores-latest.json`

**Valid URL:** [https://api.euro.ocs-software.com/let/cache/let/2026/2026-1918-scores-latest.json](https://api.euro.ocs-software.com/let/cache/let/2026/2026-1918-scores-latest.json)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY), from 1979. |
| `event_id` | `event_id` |  | `Y` |  | Tournament code, from ``let_schedule``. It is text: older ones look like ``TM01``. |

### Returns {#let_hole_scores-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (year) the row belongs to. |
| `event_id` | String | The tour's code for the tournament, as the other `let_*` functions take it. |
| `event` | String | Name of the tournament. |
| `player_id` | Int64 | The tour's id for the player. |
| `player` | String | Full name of the player. |
| `country` | String | Country of the player, as a three-letter code. |
| `round` | Int64 | Round of the tournament, from 1. |
| `hole` | Int64 | Hole of the course, 1 to 18. |
| `par` | Int64 | Par of the hole on the course the player was on. |
| `score` | Int64 | Strokes on the hole. |
| `to_par` | Int64 | Strokes over or under par on the hole. |
| `putts` | Int64 | Putts on the hole; null where not recorded. |
| `fairway_hit` | Boolean | Whether the drive found the fairway; null where not recorded or on a par 3. |
| `green_hit` | Boolean | Whether the green was hit in regulation; null where not recorded. |
| `driving_distance` | Int64 | Length of the drive in yards; null where not measured. |
| `sand_save` | Boolean | Whether the player got down in two from a bunker; null where not in one or not recorded. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#let_hole_scores-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such season, tournament, table or player, or a round without published tee times. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The site rejected the request (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit or a server error. |

### Example {#let_hole_scores-example}

```python
let_hole_scores(event_id='1918', season=2026)
```

## let_tee_times

A round's tee times: group, time, starting hole and players.

**Endpoint URL:** `GET https://api.euro.ocs-software.com/let/cache/let/{season}/{season}-{event_id}-draw-R{round}-draw.json`

**Valid URL:** [https://api.euro.ocs-software.com/let/cache/let/2026/2026-1918-draw-R1-draw.json](https://api.euro.ocs-software.com/let/cache/let/2026/2026-1918-draw-R1-draw.json)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY), from 1979. |
| `event_id` | `event_id` |  | `Y` |  | Tournament code, from ``let_schedule``. It is text: older ones look like ``TM01``. |
| `round` | `round` |  |  | `Y` | Round, from 1. |

### Returns {#let_tee_times-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (year) the row belongs to. |
| `event_id` | String | The tour's code for the tournament, as the other `let_*` functions take it. |
| `event` | String | Name of the tournament. |
| `round` | Int64 | Round of the tournament, from 1. |
| `group` | Int64 | Number of the group. |
| `tee_time` | Datetime | Tee time, in the course's local time. |
| `start_hole` | Int64 | Hole the group starts on. |
| `place_in_group` | Int64 | Order of the player in the group. |
| `player_id` | Int64 | The tour's id for the player. |
| `player` | String | Full name of the player. |
| `first_name` | String | First name of the player. |
| `last_name` | String | Last name of the player. |
| `country` | String | Country of the player, as a three-letter code. |
| `amateur` | Boolean | Whether the player is an amateur; null where the file does not say. |
| `world_rank` | Int64 | Place in the women's world ranking; null for a player who is not ranked. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#let_tee_times-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such season, tournament, table or player, or a round without published tee times. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The site rejected the request (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit or a server error. |

### Example {#let_tee_times-example}

```python
let_tee_times(event_id='1918', season=2026)
```

## let_player_events

A player's season, a tournament a row: finish, score by round and prize money.

**Endpoint URL:** `GET https://api.euro.ocs-software.com/let/cache/let/{season}/{season}-players-{player_id}`

**Valid URL:** [https://api.euro.ocs-software.com/let/cache/let/2026/2026-players-912606](https://api.euro.ocs-software.com/let/cache/let/2026/2026-players-912606)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY), from 1979. |
| `player_id` | `player_id` |  | `Y` |  | Player id (six digits), from ``let_players``. |

### Returns {#let_player_events-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (year) the row belongs to. |
| `player_id` | Int64 | The tour's id for the player. |
| `event_id` | String | The tour's code for the tournament, as the other `let_*` functions take it. |
| `event` | String | Name of the tournament. |
| `start_date` | Date | First day of the tournament. |
| `entry_status` | String | Status of the entry, such as entered or withdrawn. |
| `position` | Int64 | Place as the tour lists it, for a missed cut too (see `missed_cut`); null where the player has none. |
| `tied` | Boolean | Whether the place is shared with another player. |
| `score` | Int64 | Total strokes over the rounds played. |
| `to_par` | Int64 | Total strokes over or under par. |
| `round_scores` | List | Strokes in each round, in order. |
| `missed_cut` | Boolean | Whether the player missed the cut. |
| `prize_money` | Float64 | Prize money won, in euros. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#let_player_events-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such season, tournament, table or player, or a round without published tee times. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The site rejected the request (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit or a server error. |

### Example {#let_player_events-example}

```python
let_player_events(player_id=912606, season=2026)
```

## let_player_standings

A player's place in each of a season's standings.

**Endpoint URL:** `GET https://api.euro.ocs-software.com/let/cache/let/{season}/{season}-players-{player_id}`

**Valid URL:** [https://api.euro.ocs-software.com/let/cache/let/2026/2026-players-912606](https://api.euro.ocs-software.com/let/cache/let/2026/2026-players-912606)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY), from 1979. |
| `player_id` | `player_id` |  | `Y` |  | Player id (six digits), from ``let_players``. |

### Returns {#let_player_standings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (year) the row belongs to. |
| `player_id` | Int64 | The tour's id for the player. |
| `table_id` | String | Code of the table, as `let_standings` takes it. |
| `table` | String | Name of the table, such as Order of Merit. |
| `tour` | String | Tour the table belongs to, such as LET. |
| `position` | Int64 | Place in the table. |
| `tied` | Boolean | Whether the place is shared with another player. |
| `points` | Float64 | Points in the table. |
| `prize_money` | Float64 | Prize money counted in the table, in euros. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#let_player_standings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such season, tournament, table or player, or a round without published tee times. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The site rejected the request (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit or a server error. |

### Example {#let_player_standings-example}

```python
let_player_standings(player_id=912606, season=2026)
```

## let_player_statistics

A player's place and value in each of a season's statistics.

**Endpoint URL:** `GET https://api.euro.ocs-software.com/let/cache/let/{season}/{season}-players-{player_id}`

**Valid URL:** [https://api.euro.ocs-software.com/let/cache/let/2026/2026-players-912606](https://api.euro.ocs-software.com/let/cache/let/2026/2026-players-912606)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY), from 1979. |
| `player_id` | `player_id` |  | `Y` |  | Player id (six digits), from ``let_players``. |

### Returns {#let_player_statistics-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (year) the row belongs to. |
| `player_id` | Int64 | The tour's id for the player. |
| `statistic_id` | String | Code of the statistic, as `let_statistics` takes it. |
| `statistic` | String | Name of the statistic. |
| `tour` | String | Tour the table belongs to, such as LET. |
| `position` | Int64 | Place in the statistic. |
| `tied` | Boolean | Whether the place is shared with another player. |
| `value` | Float64 | The player's value in the statistic, in its own unit (strokes, yards, percent). |
| `sample` | Int64 | Number of rounds or holes the value is taken over. |
| `sample_unit` | String | What `sample` counts, such as rounds. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#let_player_statistics-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such season, tournament, table or player, or a round without published tee times. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The site rejected the request (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit or a server error. |

### Example {#let_player_statistics-example}

```python
let_player_statistics(player_id=912606, season=2026)
```
