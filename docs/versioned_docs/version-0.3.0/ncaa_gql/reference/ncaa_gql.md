---
title: NCAA.com scoreboards — NCAA.com scoreboard GraphQL (sdataprod.ncaa.com; runtime only, no key)
sidebar_label: NCAA.com scoreboard GraphQL (sdataprod.ncaa.com; runtime only, no key)
description: "NCAA.com scoreboards — NCAA.com scoreboard GraphQL (sdataprod.ncaa.com; runtime only, no key) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 10
toc_max_heading_level: 2
---
# NCAA.com scoreboards — NCAA.com scoreboard GraphQL (sdataprod.ncaa.com; runtime only, no key)

`sportsdataverse.providers.ncaa_gql` — 8 endpoints.

> **Note:** Runtime only: each call sends one GET to the GraphQL gateway behind ncaa.com's scoreboards. It is undocumented and the site's terms do not allow bulk collection, so sdv-py publishes no data from it and ships no bulk tooling. Requests from one process are spaced at least half a second apart. No key. It is not stats.ncaa.org.

> **Note:** The gateway answers stored queries by hash, collected by `henrygd/ncaa-api` (MIT License). When ncaa.com changes one, the call raises `AssetFetchError` saying the hash is out of date.

> **Note:** One set of functions covers every sport and division. `contest_id` comes from `ncaa_gql_scoreboard`; `ncaa_gql_game` says which of the other functions have data for a game.

**See also** (this API family):

- [NCAA scoreboards](https://www.ncaa.com/scoreboard) — the pages this gateway feeds

## ncaa_gql_schedule_dates

The dates of a season with games in one sport and division (football: the weeks), with the number of games.

**Endpoint URL:** `GET https://sdataprod.ncaa.com/`

**Valid URL:** [https://sdataprod.ncaa.com/?extensions=%7B%22persistedQuery%22%3A%7B%22version%22%3A1%2C%22sha256Hash%22%3A%22a25ad021179ce1d97fb951a49954dc98da150089f9766e7e85890e439516ffbf%22%7D%7D&variables=%7B%22sportCode%22%3A%22WVB%22%2C%22division%22%3A1%2C%22seasonYear%22%3A2026%7D](https://sdataprod.ncaa.com/?extensions=%7B%22persistedQuery%22%3A%7B%22version%22%3A1%2C%22sha256Hash%22%3A%22a25ad021179ce1d97fb951a49954dc98da150089f9766e7e85890e439516ffbf%22%7D%7D&variables=%7B%22sportCode%22%3A%22WVB%22%2C%22division%22%3A1%2C%22seasonYear%22%3A2026%7D)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `sport_code` | `sport_code` |  | `Y` |  | Sport code: MFB football, MBB / WBB basketball, MBA baseball, WSB softball, MSO / WSO soccer, WVB / MVB volleyball, WFH field hockey, MIH / WIH ice hockey, MLA / WLA lacrosse, MWP / WWP water polo. |
| `division` | `division` |  | `Y` |  | NCAA division: 1, 2 or 3; for football 11 is FBS and 12 is FCS. |
| `season` | `season` |  | `Y` |  | The year the academic year starts in: 2026 is 2026-27, so spring 2027 sports are 2026. |

### Returns {#ncaa_gql_schedule_dates-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `date` | Date | Date of the games, Eastern time. |
| `week` | Int64 | Football week; null in sports scheduled by date. |
| `games` | Int64 | Games on that date or in that week. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#ncaa_gql_schedule_dates-raises}

| Exception | Description |
|---|---|
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. A sport the function has no query for. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Ncaa.com changed the stored query, so its hash is out of date. |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |

### Example {#ncaa_gql_schedule_dates-example}

```python
ncaa_gql_schedule_dates(division=1, season=2026, sport_code='WVB')
```

## ncaa_gql_scoreboard

A day's games (football: a week's): teams, scores, ranks, seeds, status and start time.

**Endpoint URL:** `GET https://sdataprod.ncaa.com/`

**Valid URL:** [https://sdataprod.ncaa.com/?extensions=%7B%22persistedQuery%22%3A%7B%22version%22%3A1%2C%22sha256Hash%22%3A%227287cda610a9326931931080cb3a604828febe6fe3c9016a7e4a36db99efdb7c%22%7D%7D&variables=%7B%22sportCode%22%3A%22WVB%22%2C%22division%22%3A1%2C%22seasonYear%22%3A2026%2C%22contestDate%22%3A%2212%2F17%2F2026%22%7D](https://sdataprod.ncaa.com/?extensions=%7B%22persistedQuery%22%3A%7B%22version%22%3A1%2C%22sha256Hash%22%3A%227287cda610a9326931931080cb3a604828febe6fe3c9016a7e4a36db99efdb7c%22%7D%7D&variables=%7B%22sportCode%22%3A%22WVB%22%2C%22division%22%3A1%2C%22seasonYear%22%3A2026%2C%22contestDate%22%3A%2212%2F17%2F2026%22%7D)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `sport_code` | `sport_code` |  | `Y` |  | Sport code: MFB football, MBB / WBB basketball, MBA baseball, WSB softball, MSO / WSO soccer, WVB / MVB volleyball, WFH field hockey, MIH / WIH ice hockey, MLA / WLA lacrosse, MWP / WWP water polo. |
| `division` | `division` |  | `Y` |  | NCAA division: 1, 2 or 3; for football 11 is FBS and 12 is FCS. |
| `season` | `season` |  | `Y` |  | The year the academic year starts in: 2026 is 2026-27, so spring 2027 sports are 2026. |
| `contest_date` | `contest_date` |  |  | `Y` | Day as MM/DD/YYYY. Omitted (with ``week``), the whole season. |
| `week` | `week` |  |  | `Y` | Football week, in place of ``contest_date``. |

### Returns {#ncaa_gql_scoreboard-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `contest_id` | Int64 | NCAA contest id, the key of the game functions. |
| `date` | Date | Date of the games, Eastern time. |
| `start_time` | Datetime | Start of the game, UTC. |
| `time_tba` | Boolean | True when the start time is not set. |
| `status` | String | State code: P before the game, I in progress, F final, D deleted. |
| `status_detail` | String | State of the game in words. |
| `period` | String | Current or last period, or FINAL. |
| `clock` | String | Game clock; null in sports without one. |
| `home_team` | String | Short name of the home team. |
| `home_team_slug` | String | The home team's name in ncaa.com addresses. |
| `home_score` | Int64 | Score of the home team. |
| `home_rank` | Int64 | National ranking of the home team; null when unranked. |
| `home_seed` | Int64 | Tournament seed of the home team. |
| `home_winner` | Boolean | True when the home team won. |
| `away_team` | String | Short name of the away team. |
| `away_team_slug` | String | The away team's name in ncaa.com addresses. |
| `away_score` | Int64 | Score of the away team. |
| `away_rank` | Int64 | National ranking of the away team; null when unranked. |
| `away_seed` | Int64 | Tournament seed of the away team. |
| `away_winner` | Boolean | True when the away team won. |
| `broadcaster` | String | Network showing the game. |
| `championship_id` | Int64 | Id of the NCAA championship the game belongs to. |
| `championship_round` | String | Round of the championship, such as Semifinals. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#ncaa_gql_scoreboard-raises}

| Exception | Description |
|---|---|
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. A sport the function has no query for. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Ncaa.com changed the stored query, so its hash is out of date. |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |

### Example {#ncaa_gql_scoreboard-example}

```python
ncaa_gql_scoreboard(contest_date='12/17/2026', division=1, season=2026, sport_code='WVB')
```

## ncaa_gql_game

One game: teams, records, score, venue and which other functions have data for it.

**Endpoint URL:** `GET https://sdataprod.ncaa.com/`

**Valid URL:** [https://sdataprod.ncaa.com/?extensions=%7B%22persistedQuery%22%3A%7B%22version%22%3A1%2C%22sha256Hash%22%3A%2293a02c7193c89d85bcdda8c1784925d9b64657f73ef584382e2297af555acd4b%22%7D%7D&variables=%7B%22id%22%3A%226645228%22%2C%22week%22%3Anull%2C%22staticTestEnv%22%3Anull%7D](https://sdataprod.ncaa.com/?extensions=%7B%22persistedQuery%22%3A%7B%22version%22%3A1%2C%22sha256Hash%22%3A%2293a02c7193c89d85bcdda8c1784925d9b64657f73ef584382e2297af555acd4b%22%7D%7D&variables=%7B%22id%22%3A%226645228%22%2C%22week%22%3Anull%2C%22staticTestEnv%22%3Anull%7D)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `contest_id` | `contest_id` |  | `Y` |  | Contest id, from ``ncaa_gql_scoreboard``. |

### Returns {#ncaa_gql_game-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `contest_id` | Int64 | NCAA contest id, the key of the game functions. |
| `sport_code` | String | NCAA sport code, such as WVB. |
| `division` | Int64 | NCAA division: 1, 2 or 3 (football 11 FBS, 12 FCS). |
| `season` | Int64 | Year the academic year starts in: 2026 is 2026-27. |
| `start_time` | Datetime | Start of the game, UTC. |
| `status` | String | State code: P before the game, I in progress, F final, D deleted. |
| `status_detail` | String | State of the game in words. |
| `period` | String | Current or last period, or FINAL. |
| `home_team_id` | Int64 | NCAA id of the home team. |
| `home_team` | String | Short name of the home team. |
| `home_team_slug` | String | The home team's name in ncaa.com addresses. |
| `home_score` | Int64 | Score of the home team. |
| `home_rank` | Int64 | National ranking of the home team; null when unranked. |
| `home_seed` | Int64 | Tournament seed of the home team. |
| `home_winner` | Boolean | True when the home team won. |
| `home_record` | String | Record of the home team, as published. |
| `away_team_id` | Int64 | NCAA id of the away team. |
| `away_team` | String | Short name of the away team. |
| `away_team_slug` | String | The away team's name in ncaa.com addresses. |
| `away_score` | Int64 | Score of the away team. |
| `away_rank` | Int64 | National ranking of the away team; null when unranked. |
| `away_seed` | Int64 | Tournament seed of the away team. |
| `away_winner` | Boolean | True when the away team won. |
| `away_record` | String | Record of the away team, as published. |
| `network` | String | Network showing the game. |
| `venue` | String | Name of the arena or stadium. |
| `city` | String | City the game is played in. |
| `state` | String | State the game is played in, two letters. |
| `championship` | String | Name of the NCAA championship. |
| `championship_round` | String | Round of the championship, such as Semifinals. |
| `has_boxscore` | Boolean | True when ncaa_gql_boxscore has data for the game. |
| `has_pbp` | Boolean | True when ncaa_gql_pbp has data for the game. |
| `has_team_stats` | Boolean | True when ncaa_gql_team_stats has data for the game. |
| `has_scoring_summary` | Boolean | True when ncaa_gql_scoring_summary has data for the game. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#ncaa_gql_game-raises}

| Exception | Description |
|---|---|
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. A sport the function has no query for. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Ncaa.com changed the stored query, so its hash is out of date. |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |

### Example {#ncaa_gql_game-example}

```python
ncaa_gql_game(contest_id=6645228)
```

## ncaa_gql_boxscore

A player box score, one row per statistic per player.

**Endpoint URL:** `GET https://sdataprod.ncaa.com/`

**Valid URL:** [https://sdataprod.ncaa.com/?extensions=%7B%22persistedQuery%22%3A%7B%22version%22%3A1%2C%22sha256Hash%22%3A%224320484382257c2a7ac3be318db2dee09a7fb74029448825c285d5dbdda365ae%22%7D%7D&variables=%7B%22contestId%22%3A%226645228%22%2C%22staticTestEnv%22%3Anull%7D](https://sdataprod.ncaa.com/?extensions=%7B%22persistedQuery%22%3A%7B%22version%22%3A1%2C%22sha256Hash%22%3A%224320484382257c2a7ac3be318db2dee09a7fb74029448825c285d5dbdda365ae%22%7D%7D&variables=%7B%22contestId%22%3A%226645228%22%2C%22staticTestEnv%22%3Anull%7D)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `contest_id` | `contest_id` |  | `Y` |  | Contest id, from ``ncaa_gql_scoreboard``. |
| `sport_code` | `sport_code` |  | `Y` |  | Sport code of the game, as in ``ncaa_gql_scoreboard`` (each sport has its own query); water polo has none. |

### Returns {#ncaa_gql_boxscore-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `contest_id` | Int64 | NCAA contest id, the key of the game functions. |
| `sport_code` | String | NCAA sport code, such as WVB. |
| `team_id` | Int64 | NCAA id of the team. |
| `team` | String | Short name of the team. |
| `home_away` | String | home or away side of the game. |
| `first_name` | String | Player's first name. |
| `last_name` | String | Player's last name. |
| `jersey` | Int64 | Jersey number of the player. |
| `position` | String | Position of the player. |
| `starter` | Boolean | True for a player who started. |
| `participated` | Boolean | True for a player who took part. |
| `stat_group` | String | Group of the statistic, such as rushing; football and a few others. |
| `stat` | String | Name of the statistic. |
| `value` | String | Value as text, since some are pairs such as 3-5. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#ncaa_gql_boxscore-raises}

| Exception | Description |
|---|---|
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. A sport the function has no query for. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Ncaa.com changed the stored query, so its hash is out of date. |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |

### Example {#ncaa_gql_boxscore-example}

```python
ncaa_gql_boxscore(contest_id=6645228, sport_code='WVB')
```

## ncaa_gql_team_stats

Team statistics of a game, one row per statistic per team.

**Endpoint URL:** `GET https://sdataprod.ncaa.com/`

**Valid URL:** [https://sdataprod.ncaa.com/?extensions=%7B%22persistedQuery%22%3A%7B%22version%22%3A1%2C%22sha256Hash%22%3A%229b4d5dcdc81e3df6a8388700f2d54c43a4cf9680ee85eab5b89e4c0e17bedbb2%22%7D%7D&variables=%7B%22contestId%22%3A%226645228%22%2C%22staticTestEnv%22%3Anull%7D](https://sdataprod.ncaa.com/?extensions=%7B%22persistedQuery%22%3A%7B%22version%22%3A1%2C%22sha256Hash%22%3A%229b4d5dcdc81e3df6a8388700f2d54c43a4cf9680ee85eab5b89e4c0e17bedbb2%22%7D%7D&variables=%7B%22contestId%22%3A%226645228%22%2C%22staticTestEnv%22%3Anull%7D)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `contest_id` | `contest_id` |  | `Y` |  | Contest id, from ``ncaa_gql_scoreboard``. |
| `sport_code` | `sport_code` |  | `Y` |  | Sport code of the game, as in ``ncaa_gql_scoreboard`` (each sport has its own query); water polo has none. |

### Returns {#ncaa_gql_team_stats-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `contest_id` | Int64 | NCAA contest id, the key of the game functions. |
| `sport_code` | String | NCAA sport code, such as WVB. |
| `team_id` | Int64 | NCAA id of the team. |
| `team` | String | Short name of the team. |
| `home_away` | String | home or away side of the game. |
| `stat_group` | String | Group of the statistic, such as rushing; football and a few others. |
| `stat` | String | Name of the statistic. |
| `value` | String | Value as text, since some are pairs such as 3-5. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#ncaa_gql_team_stats-raises}

| Exception | Description |
|---|---|
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. A sport the function has no query for. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Ncaa.com changed the stored query, so its hash is out of date. |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |

### Example {#ncaa_gql_team_stats-example}

```python
ncaa_gql_team_stats(contest_id=6645228, sport_code='WVB')
```

## ncaa_gql_pbp

A game's play-by-play.

**Endpoint URL:** `GET https://sdataprod.ncaa.com/`

**Valid URL:** [https://sdataprod.ncaa.com/?extensions=%7B%22persistedQuery%22%3A%7B%22version%22%3A1%2C%22sha256Hash%22%3A%2257f922d56d60d88326b62202b3d88e8cd3cfb6687931bc0b5b3dfab089b84faa%22%7D%7D&variables=%7B%22contestId%22%3A%226645228%22%2C%22staticTestEnv%22%3Anull%7D](https://sdataprod.ncaa.com/?extensions=%7B%22persistedQuery%22%3A%7B%22version%22%3A1%2C%22sha256Hash%22%3A%2257f922d56d60d88326b62202b3d88e8cd3cfb6687931bc0b5b3dfab089b84faa%22%7D%7D&variables=%7B%22contestId%22%3A%226645228%22%2C%22staticTestEnv%22%3Anull%7D)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `contest_id` | `contest_id` |  | `Y` |  | Contest id, from ``ncaa_gql_scoreboard``. |
| `sport_code` | `sport_code` |  | `Y` |  | Sport code of the game, as in ``ncaa_gql_scoreboard`` (football and basketball have their own queries). |

### Returns {#ncaa_gql_pbp-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `contest_id` | Int64 | NCAA contest id, the key of the game functions. |
| `play_number` | Int64 | Order of the play in the game, from 1. |
| `period` | Int64 | Period number of the play. |
| `period_name` | String | Name of the period, such as 1st. |
| `clock` | String | Game clock; null in sports without one. |
| `team_id` | Int64 | NCAA id of the team. |
| `team` | String | Short name of the team. |
| `play_text` | String | Description of the play. |
| `down_distance` | String | Down, distance and spot; football only. |
| `home_score` | Int64 | Score of the home team after the play. |
| `away_score` | Int64 | Score of the away team after the play. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#ncaa_gql_pbp-raises}

| Exception | Description |
|---|---|
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. A sport the function has no query for. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Ncaa.com changed the stored query, so its hash is out of date. |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |

### Example {#ncaa_gql_pbp-example}

```python
ncaa_gql_pbp(contest_id=6645228, sport_code='WVB')
```

## ncaa_gql_scoring_summary

The scores of a football, soccer, field hockey, ice hockey or lacrosse game in order.

**Endpoint URL:** `GET https://sdataprod.ncaa.com/`

**Valid URL:** [https://sdataprod.ncaa.com/?extensions=%7B%22persistedQuery%22%3A%7B%22version%22%3A1%2C%22sha256Hash%22%3A%227f86673d4875cd18102b7fa598e2bc5da3f49d05a1c15b1add0e2367ee890198%22%7D%7D&variables=%7B%22contestId%22%3A%226640609%22%2C%22staticTestEnv%22%3Anull%7D](https://sdataprod.ncaa.com/?extensions=%7B%22persistedQuery%22%3A%7B%22version%22%3A1%2C%22sha256Hash%22%3A%227f86673d4875cd18102b7fa598e2bc5da3f49d05a1c15b1add0e2367ee890198%22%7D%7D&variables=%7B%22contestId%22%3A%226640609%22%2C%22staticTestEnv%22%3Anull%7D)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `contest_id` | `contest_id` |  | `Y` |  | Contest id, from ``ncaa_gql_scoreboard``. |

### Returns {#ncaa_gql_scoring_summary-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `contest_id` | Int64 | NCAA contest id, the key of the game functions. |
| `period_name` | String | Name of the period, such as 1st. |
| `clock` | String | Game clock; null in sports without one. |
| `team_id` | Int64 | NCAA id of the team. |
| `team` | String | Short name of the team. |
| `score_type` | String | Kind of score, such as TD or FG; football only. |
| `score_text` | String | Description of the score. |
| `home_score` | Int64 | Score of the home team after the score. |
| `away_score` | Int64 | Score of the away team after the score. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#ncaa_gql_scoring_summary-raises}

| Exception | Description |
|---|---|
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. A sport the function has no query for. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Ncaa.com changed the stored query, so its hash is out of date. |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |

### Example {#ncaa_gql_scoring_summary-example}

```python
ncaa_gql_scoring_summary(contest_id=6640609)
```

## ncaa_gql_championship

The bracket of an NCAA championship, one row per game.

**Endpoint URL:** `GET https://sdataprod.ncaa.com/`

**Valid URL:** [https://sdataprod.ncaa.com/?extensions=%7B%22persistedQuery%22%3A%7B%22version%22%3A1%2C%22sha256Hash%22%3A%22e651c2602fb9e82cdad6e947389600c6b69e0e463e437b78bf7ec614d6d15f80%22%7D%7D&variables=%7B%22sportUrl%22%3A%22volleyball-women%22%2C%22division%22%3A1%2C%22year%22%3A2026%7D&operationName=get_championship_ncaa](https://sdataprod.ncaa.com/?extensions=%7B%22persistedQuery%22%3A%7B%22version%22%3A1%2C%22sha256Hash%22%3A%22e651c2602fb9e82cdad6e947389600c6b69e0e463e437b78bf7ec614d6d15f80%22%7D%7D&variables=%7B%22sportUrl%22%3A%22volleyball-women%22%2C%22division%22%3A1%2C%22year%22%3A2026%7D&operationName=get_championship_ncaa)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `sport_url` | `sport_url` |  | `Y` |  | Sport as in ncaa.com addresses, e.g. ``volleyball-women``, ``basketball-men``. |
| `division` | `division` |  | `Y` |  | NCAA division: 1, 2 or 3; for football 11 is FBS and 12 is FCS. |
| `year` | `year` |  | `Y` |  | The year the championship is played in. |

### Returns {#ncaa_gql_championship-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `championship_id` | Int64 | Id of the NCAA championship the game belongs to. |
| `championship` | String | Name of the NCAA championship. |
| `season` | Int64 | Season of the championship as the gateway numbers it. |
| `bracket_position_id` | Int64 | Place in the bracket; the first digit is the round. |
| `next_bracket_position_id` | Int64 | Place in the bracket the winner moves to. |
| `contest_id` | Int64 | NCAA contest id, the key of the game functions. |
| `date` | Date | Date of the games, Eastern time. |
| `start_time` | Datetime | Start of the game, UTC. |
| `status` | String | State code: P before the game, I in progress, F final, D deleted. |
| `status_detail` | String | State of the game in words. |
| `period` | String | Current or last period, or FINAL. |
| `home_team` | String | Short name of the home team. |
| `home_team_slug` | String | The home team's name in ncaa.com addresses. |
| `home_score` | Int64 | Score of the home team. |
| `home_seed` | Int64 | Tournament seed of the home team. |
| `home_winner` | Boolean | True when the home team won. |
| `away_team` | String | Short name of the away team. |
| `away_team_slug` | String | The away team's name in ncaa.com addresses. |
| `away_score` | Int64 | Score of the away team. |
| `away_seed` | Int64 | Tournament seed of the away team. |
| `away_winner` | Boolean | True when the away team won. |
| `broadcaster` | String | Network showing the game. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#ncaa_gql_championship-raises}

| Exception | Description |
|---|---|
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. A sport the function has no query for. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Ncaa.com changed the stored query, so its hash is out of date. |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |

### Example {#ncaa_gql_championship-example}

```python
ncaa_gql_championship(division=1, sport_url='volleyball-women', year=2026)
```
