---
title: Golf — LPGA and Epson Tour site data (lpga.com, epsontour.com; runtime only, no key)
sidebar_label: LPGA and Epson Tour site data (lpga.com, epsontour.com; runtime only, no key)
description: "Golf — LPGA and Epson Tour site data (lpga.com, epsontour.com; runtime only, no key) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 11
toc_max_heading_level: 2
---
# Golf — LPGA and Epson Tour site data (lpga.com, epsontour.com; runtime only, no key)

`sportsdataverse.golf` — 12 endpoints.

> **Note:** Runtime only: each call sends one GET to the JSON routes behind lpga.com and epsontour.com. They are undocumented, so sdv-py publishes no data from them and ships no bulk tooling. Requests from one process are spaced at least half a second apart. No key.

> **Note:** Every function serves both tours: `tour="lpga"` (the default) or `tour="epson"`. Ids are not shared: read them from the same tour's schedule, results or statistic tables.

> **Note:** Hole-by-hole scores and round statistics are here; shot-by-shot tracking is not.

**See also** (this API family):

- [LPGA Tour](https://www.lpga.com/tournaments) — schedule, results and statistics
- [Epson Tour](https://www.epsontour.com/tournaments) — the same pages for the Epson Tour

## lpga_schedule

A season's tournaments: dates, course, purse, points and champions.

**Endpoint URL:** `GET https://www.lpga.com/-/tournaments/list`

**Valid URL:** [https://www.lpga.com/-/tournaments/list?year=2026&state=all&tour=lpga](https://www.lpga.com/-/tournaments/list?year=2026&state=all&tour=lpga)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `year` | `season` |  | `Y` |  | Season (YYYY). |
| `state` | `state` |  |  | `Y` | Part of the season: ``all``, ``past`` or ``upcoming``. |
| `tour` | `tour` |  |  | `Y` | Tour: ``lpga`` or ``epson``. |

### Returns {#lpga_schedule-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `tour` | String | Tour of the row: lpga or epson. |
| `season` | Int64 | Season (YYYY) the row belongs to. |
| `tournament_code` | String | Tournament letter code, the same every year; the key of lpga_results and lpga_tournament_info. |
| `tournament` | String | Tournament name with its sponsor. |
| `start_date` | Date | First day of the tournament. |
| `end_date` | Date | Last day of the tournament. |
| `course` | String | Course the tournament is played on. |
| `location` | String | City and state, or city and country. |
| `purse` | Int64 | Total prize money in US dollars. |
| `points` | Float64 | Points the winner earns in the tour's season race. |
| `complete` | Boolean | True once the tournament is finished. |
| `winners` | List | Names of the champions listed: this edition's when it is finished, otherwise the defending champions. |
| `winners_season` | Int64 | Season the listed champions won in. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#lpga_schedule-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such season, statistic table or profile (HTTP 404). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `tour` or `section`, or an argument the API rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#lpga_schedule-example}

```python
lpga_schedule(season=2026)
```

## lpga_results

A tournament's finishing order: position, round scores, total, score to par, prize money and points.

**Endpoint URL:** `GET https://www.lpga.com/-/tournaments/results`

**Valid URL:** [https://www.lpga.com/-/tournaments/results?code=CMET&year=2026&tour=lpga](https://www.lpga.com/-/tournaments/results?code=CMET&year=2026&tour=lpga)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `code` | `tournament_code` |  | `Y` |  | Tournament letter code, from ``lpga_schedule`` (``CMET`` CME Group Tour Championship). |
| `year` | `season` |  |  | `Y` | Season (YYYY); omitted, the latest edition. |
| `tour` | `tour` |  |  | `Y` | Tour: ``lpga`` or ``epson``. |

### Returns {#lpga_results-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `tour` | String | Tour of the row: lpga or epson. |
| `season` | Int64 | Season (YYYY) the row belongs to. |
| `tournament_id` | Int64 | Tournament id: the season and an event number in one integer. |
| `tournament_code` | String | Tournament letter code, the same every year; the key of lpga_results and lpga_tournament_info. |
| `entry_id` | Int64 | Entry id within the tournament; partners in a team event share it. |
| `position` | String | Finishing position as shown, such as 1, T5 or CUT. |
| `player_id` | Int64 | LPGA player id, used by both tours. |
| `first_name` | String | First name of the player. |
| `last_name` | String | Last name of the player. |
| `country` | String | Player's country as a three-letter code. |
| `amateur` | Boolean | True when the player entered as an amateur. |
| `team_size` | Int64 | Players sharing the entry: 1, or 2 in a team event. |
| `round_scores` | List | Strokes in each round played, in order. |
| `total` | Int64 | Total strokes over the rounds played. |
| `to_par` | Int64 | Score against par; negative is under par. |
| `prize_money` | Int64 | Prize money in US dollars. |
| `points` | Float64 | Points earned in the tour's season race. |
| `has_scorecards` | Boolean | True when lpga_scorecard has hole scores for the tournament. |
| `profile` | String | Address of the player's profile page; the profile argument of lpga_player. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#lpga_results-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such season, statistic table or profile (HTTP 404). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `tour` or `section`, or an argument the API rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#lpga_results-example}

```python
lpga_results(season=2026, tournament_code='CMET')
```

## lpga_scorecard

One entry's scorecards, one row per hole: par, yardage, score and result.

**Endpoint URL:** `GET https://www.lpga.com/-/tournaments/scorecard`

**Valid URL:** [https://www.lpga.com/-/tournaments/scorecard?tournamentId=2026077&entryId=208960&tour=lpga](https://www.lpga.com/-/tournaments/scorecard?tournamentId=2026077&entryId=208960&tour=lpga)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `tournamentId` | `tournament_id` |  | `Y` |  | Tournament id, season and event number in one integer, from ``lpga_results``. |
| `entryId` | `entry_id` |  | `Y` |  | Entry id, from ``lpga_results``. |
| `roundNum` | `round` |  |  | `Y` | Round number; omitted, every round. |
| `tour` | `tour` |  |  | `Y` | Tour: ``lpga`` or ``epson``. |

### Returns {#lpga_scorecard-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `tour` | String | Tour of the row: lpga or epson. |
| `tournament_id` | Int64 | Tournament id: the season and an event number in one integer. |
| `entry_id` | Int64 | Entry id within the tournament; partners in a team event share it. |
| `player_id` | Int64 | LPGA player id, used by both tours. |
| `first_name` | String | First name of the player. |
| `last_name` | String | Last name of the player. |
| `round` | Int64 | Round number within the tournament. |
| `hole` | Int64 | Hole number, 1 to 18. |
| `par` | Int64 | Par of the hole. |
| `yardage` | Int64 | Length of the hole in yards; missing where the site has none. |
| `score` | Int64 | Strokes taken on the hole. |
| `to_par` | Int64 | Strokes against the hole's par; negative is under par. |
| `result` | String | Name of the score, such as birdie, par or bogey. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#lpga_scorecard-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such season, statistic table or profile (HTTP 404). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `tour` or `section`, or an argument the API rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#lpga_scorecard-example}

```python
lpga_scorecard(entry_id=208960, tournament_id=2026077)
```

## lpga_round_stats

One entry's rounds: score, fairways, greens, sand saves, putts and driving distance.

**Endpoint URL:** `GET https://www.lpga.com/-/tournaments/scorecard`

**Valid URL:** [https://www.lpga.com/-/tournaments/scorecard?tournamentId=2026077&entryId=208960&tour=lpga](https://www.lpga.com/-/tournaments/scorecard?tournamentId=2026077&entryId=208960&tour=lpga)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `tournamentId` | `tournament_id` |  | `Y` |  | Tournament id, season and event number in one integer, from ``lpga_results``. |
| `entryId` | `entry_id` |  | `Y` |  | Entry id, from ``lpga_results``. |
| `roundNum` | `round` |  |  | `Y` | Round number; omitted, every round. |
| `tour` | `tour` |  |  | `Y` | Tour: ``lpga`` or ``epson``. |

### Returns {#lpga_round_stats-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `tour` | String | Tour of the row: lpga or epson. |
| `tournament_id` | Int64 | Tournament id: the season and an event number in one integer. |
| `entry_id` | Int64 | Entry id within the tournament; partners in a team event share it. |
| `player_id` | Int64 | LPGA player id, used by both tours. |
| `first_name` | String | First name of the player. |
| `last_name` | String | Last name of the player. |
| `round` | Int64 | Round number within the tournament. |
| `score` | Int64 | Strokes in the round. |
| `front_nine` | Int64 | Strokes on holes 1 to 9. |
| `back_nine` | Int64 | Strokes on holes 10 to 18. |
| `par` | Int64 | Par of the course for the round. |
| `tournament_to_par` | Int64 | Tournament score against par after the round; negative is under par. |
| `fairways_hit` | Int64 | Fairways hit from the tee in the round. |
| `fairways` | Int64 | Fairways there were to hit in the round. |
| `greens_hit` | Int64 | Greens reached in regulation in the round. |
| `greens` | Int64 | Greens there were to reach in the round. |
| `sand_saves` | Int64 | Times the player got up and down from a greenside bunker. |
| `sand_save_chances` | Int64 | Holes on which the player was in a greenside bunker. |
| `putts` | Int64 | Putts taken in the round. |
| `driving_distance` | Float64 | Average driving distance of the round in yards. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#lpga_round_stats-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such season, statistic table or profile (HTTP 404). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `tour` or `section`, or an argument the API rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#lpga_round_stats-example}

```python
lpga_round_stats(entry_id=208960, tournament_id=2026077)
```

## lpga_tournament_info

A tournament's par, yardage, points and purse.

**Endpoint URL:** `GET https://www.lpga.com/-/tournaments/infoline`

**Valid URL:** [https://www.lpga.com/-/tournaments/infoline?code=CMET&year=2026&tour=lpga](https://www.lpga.com/-/tournaments/infoline?code=CMET&year=2026&tour=lpga)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `code` | `tournament_code` |  | `Y` |  | Tournament letter code, from ``lpga_schedule`` (``CMET`` CME Group Tour Championship). |
| `year` | `season` |  | `Y` |  | Season (YYYY). |
| `tour` | `tour` |  |  | `Y` | Tour: ``lpga`` or ``epson``. |

### Returns {#lpga_tournament_info-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `tour` | String | Tour of the row: lpga or epson. |
| `season` | Int64 | Season (YYYY) the row belongs to. |
| `tournament_code` | String | Tournament letter code, the same every year; the key of lpga_results and lpga_tournament_info. |
| `par` | Int64 | Par of the course. |
| `yardage` | Int64 | Length of the course in yards. |
| `points` | Float64 | Points the winner earns in the tour's season race. |
| `purse` | Int64 | Total prize money in US dollars. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#lpga_tournament_info-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such season, statistic table or profile (HTTP 404). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `tour` or `section`, or an argument the API rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#lpga_tournament_info-example}

```python
lpga_tournament_info(season=2026, tournament_code='CMET')
```

## lpga_past_winners

A tournament's past champions with score and prize money.

**Endpoint URL:** `GET https://www.lpga.com/-/statistics/tournamentpastwinnerscarousel`

**Valid URL:** [https://www.lpga.com/-/statistics/tournamentpastwinnerscarousel?tournamentCode=CMET&count=10&tour=lpga](https://www.lpga.com/-/statistics/tournamentpastwinnerscarousel?tournamentCode=CMET&count=10&tour=lpga)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `tournamentCode` | `tournament_code` |  | `Y` |  | Tournament letter code, from ``lpga_schedule`` (``CMET`` CME Group Tour Championship). |
| `count` | `count` |  |  | `Y` | Editions to return, latest first. |
| `tour` | `tour` |  |  | `Y` | Tour: ``lpga`` or ``epson``. |

### Returns {#lpga_past_winners-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `tour` | String | Tour of the row: lpga or epson. |
| `tournament_code` | String | Tournament letter code, the same every year; the key of lpga_results and lpga_tournament_info. |
| `season` | Int64 | Season (YYYY) the row belongs to. |
| `player_id` | Int64 | LPGA player id, used by both tours. |
| `first_name` | String | First name of the player. |
| `last_name` | String | Last name of the player. |
| `country` | String | Player's country as a three-letter code. |
| `total` | Int64 | Winning total in strokes; missing where the site has none. |
| `to_par` | Int64 | Winning score against par; negative is under par. |
| `prize_money` | Int64 | Winner's prize money in US dollars. |
| `profile` | String | Address of the player's profile page; the profile argument of lpga_player. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#lpga_past_winners-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such season, statistic table or profile (HTTP 404). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `tour` or `section`, or an argument the API rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#lpga_past_winners-example}

```python
lpga_past_winners(count=10, tournament_code='CMET')
```

## lpga_stat_tournaments

The tournaments of a season whose own statistic tables `lpga_stats` can return.

**Endpoint URL:** `GET https://www.lpga.com/-/statistics/tournamentSelect`

**Valid URL:** [https://www.lpga.com/-/statistics/tournamentSelect?year=2026&tour=lpga](https://www.lpga.com/-/statistics/tournamentSelect?year=2026&tour=lpga)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `year` | `season` |  | `Y` |  | Season (YYYY). |
| `tour` | `tour` |  |  | `Y` | Tour: ``lpga`` or ``epson``. |

### Returns {#lpga_stat_tournaments-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `tour` | String | Tour of the row: lpga or epson. |
| `season` | Int64 | Season (YYYY) the row belongs to. |
| `tournament_id` | Int64 | Tournament id: the season and an event number in one integer. |
| `tournament` | String | Tournament name with its sponsor. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#lpga_stat_tournaments-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such season, statistic table or profile (HTTP 404). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `tour` or `section`, or an argument the API rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#lpga_stat_tournaments-example}

```python
lpga_stat_tournaments(season=2026)
```

## lpga_stat_tables

The statistic tables of one section, with the `table_id` that `lpga_stats` takes.

**Endpoint URL:** `GET https://www.lpga.com/-/page/json`

**Valid URL:** [https://www.lpga.com/-/page/json?section=scoring&tour=lpga](https://www.lpga.com/-/page/json?section=scoring&tour=lpga)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `section` | `section` |  | `Y` |  | Statistics section: ``strokes_gained``, ``putting``, ``driving``, ``approach_the_green``, ``around_the_green``, ``scoring``, ``money_and_finishes`` or ``points``. |
| `tour` | `tour` |  |  | `Y` | Tour: ``lpga`` or ``epson``. |

### Returns {#lpga_stat_tables-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `tour` | String | Tour of the row: lpga or epson. |
| `table_id` | String | Table id, the table_id argument of lpga_stats. |
| `table` | String | Name of the statistic table. |
| `description` | String | What the table measures, in the tour's words. |
| `by_tournament` | Boolean | True when the table can be asked for a single tournament. |
| `first_season` | Int64 | First season the table covers. |
| `last_season` | Int64 | Last season the table covers. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#lpga_stat_tables-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such season, statistic table or profile (HTTP 404). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `tour` or `section`, or an argument the API rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#lpga_stat_tables-example}

```python
lpga_stat_tables(section='scoring')
```

## lpga_stats

One statistic table for a season or a tournament, one row per player and statistic.

**Endpoint URL:** `GET https://www.lpga.com/-/statistics/statstable`

**Valid URL:** [https://www.lpga.com/-/statistics/statstable?year=2026&tableId=299e3094-a7ec-40a9-8ace-7b2721af6e02&tour=lpga](https://www.lpga.com/-/statistics/statstable?year=2026&tableId=299e3094-a7ec-40a9-8ace-7b2721af6e02&tour=lpga)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `year` | `season` |  | `Y` |  | Season (YYYY). |
| `tableId` | `table_id` |  | `Y` |  | Table id, from ``lpga_stat_tables`` for the same tour. |
| `tournamentId` | `tournament_id` |  |  | `Y` | Tournament id, from ``lpga_stat_tournaments``; omitted, the whole season. |
| `tour` | `tour` |  |  | `Y` | Tour: ``lpga`` or ``epson``. |

### Returns {#lpga_stats-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `tour` | String | Tour of the row: lpga or epson. |
| `season` | Int64 | Season (YYYY) the row belongs to. |
| `tournament_id` | Int64 | Tournament the statistics cover; missing for a whole season. |
| `table` | String | Name of the statistic table. |
| `table_rank` | Int64 | Player's rank in the table. |
| `player_id` | Int64 | LPGA player id, used by both tours. |
| `first_name` | String | First name of the player. |
| `last_name` | String | Last name of the player. |
| `country` | String | Player's country as a three-letter code. |
| `statistic` | String | Machine name of the statistic, stable across seasons. |
| `statistic_name` | String | Statistic as headed on the site. |
| `value` | Float64 | Value of the statistic as a number; distances, percentages and money without their unit. |
| `display_value` | String | Value as the site shows it, with its unit. |
| `rank` | Int64 | Player's rank for this statistic. |
| `previous_rank` | Int64 | Rank before the latest update of the table; missing when unranked. |
| `profile` | String | Address of the player's profile page; the profile argument of lpga_player. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#lpga_stats-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such season, statistic table or profile (HTTP 404). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `tour` or `section`, or an argument the API rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#lpga_stats-example}

```python
lpga_stats(season=2026, table_id='299e3094-a7ec-40a9-8ace-7b2721af6e02')
```

## lpga_player_seasons

The seasons a player has tournament results for.

**Endpoint URL:** `GET https://www.lpga.com/-/statistics/playertournamentyears`

**Valid URL:** [https://www.lpga.com/-/statistics/playertournamentyears?playerId=99069&tour=lpga](https://www.lpga.com/-/statistics/playertournamentyears?playerId=99069&tour=lpga)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `playerId` | `player_id` |  | `Y` |  | Player id, from ``lpga_results`` or ``lpga_stats``. |
| `tour` | `tour` |  |  | `Y` | Tour: ``lpga`` or ``epson``. |

### Returns {#lpga_player_seasons-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `tour` | String | Tour of the row: lpga or epson. |
| `player_id` | Int64 | LPGA player id, used by both tours. |
| `season` | Int64 | Season (YYYY) the player has tournament results for. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#lpga_player_seasons-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such season, statistic table or profile (HTTP 404). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `tour` or `section`, or an argument the API rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#lpga_player_seasons-example}

```python
lpga_player_seasons(player_id=99069)
```

## lpga_player_results

A player's tournaments in one season: position, round scores, score to par, money and points.

**Endpoint URL:** `GET https://www.lpga.com/-/statistics/playertournamentresults`

**Valid URL:** [https://www.lpga.com/-/statistics/playertournamentresults?playerId=99069&year=2026&tour=lpga](https://www.lpga.com/-/statistics/playertournamentresults?playerId=99069&year=2026&tour=lpga)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `playerId` | `player_id` |  | `Y` |  | Player id, from ``lpga_results`` or ``lpga_stats``. |
| `year` | `season` |  | `Y` |  | Season (YYYY). |
| `tour` | `tour` |  |  | `Y` | Tour: ``lpga`` or ``epson``. |

### Returns {#lpga_player_results-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `tour` | String | Tour of the row: lpga or epson. |
| `season` | Int64 | Season (YYYY) the row belongs to. |
| `player_id` | Int64 | LPGA player id, used by both tours. |
| `tournament_id` | Int64 | Tournament id: the season and an event number in one integer. |
| `tournament` | String | Tournament name with its sponsor. |
| `start_date` | Date | First day of the tournament. |
| `position` | String | Finishing position as shown, such as 1, T5 or CUT. |
| `round_scores` | List | Strokes in each round played, in order. |
| `total` | Int64 | Total strokes over the rounds played. |
| `to_par` | Int64 | Score against par; negative is under par. |
| `prize_money` | Int64 | Prize money in US dollars. |
| `points` | Float64 | Points earned in the tour's season race. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#lpga_player_results-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such season, statistic table or profile (HTTP 404). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `tour` or `section`, or an argument the API rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#lpga_player_results-example}

```python
lpga_player_results(player_id=99069, season=2026)
```

## lpga_player

A player's profile: name, age, country, rookie season and season joined.

**Endpoint URL:** `GET https://www.lpga.com/-/page/json`

**Valid URL:** [https://www.lpga.com/-/page/json?url=%2Fathletes%2Fjeeno-thitikul%2F99069%2Foverview&tour=lpga](https://www.lpga.com/-/page/json?url=%2Fathletes%2Fjeeno-thitikul%2F99069%2Foverview&tour=lpga)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `url` | `profile` |  | `Y` |  | Profile address, the ``profile`` column of ``lpga_results`` or ``lpga_stats``. |
| `tour` | `tour` |  |  | `Y` | Tour: ``lpga`` or ``epson``. |

### Returns {#lpga_player-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `tour` | String | Tour of the row: lpga or epson. |
| `player_id` | Int64 | LPGA player id, used by both tours. |
| `first_name` | String | First name of the player. |
| `last_name` | String | Last name of the player. |
| `pronunciation` | String | How to say the player's name, in the tour's spelling. |
| `age` | Int64 | Player's age in years on the day of the call. |
| `country` | String | Player's country as a three-letter code. |
| `country_name` | String | Player's country, spelled out. |
| `rookie_season` | Int64 | Player's rookie season on the tour. |
| `season_joined` | Int64 | Season the player joined the tour. |
| `rookie` | Boolean | True in the player's rookie season. |
| `amateur` | Boolean | True when the player is an amateur. |
| `inactive` | Boolean | True when the player no longer competes on the tour. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#lpga_player-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such season, statistic table or profile (HTTP 404). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `tour` or `section`, or an argument the API rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#lpga_player-example}

```python
lpga_player(profile='/athletes/jeeno-thitikul/99069/overview')
```
