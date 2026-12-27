---
title: Athletes Unlimited Softball League — Athletes Unlimited Softball League tables (theausl.com; runtime only, no key)
sidebar_label: Athletes Unlimited Softball League tables (theausl.com; runtime only, no key)
description: "Athletes Unlimited Softball League — Athletes Unlimited Softball League tables (theausl.com; runtime only, no key) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 10
toc_max_heading_level: 2
---
# Athletes Unlimited Softball League — Athletes Unlimited Softball League tables (theausl.com; runtime only, no key)

`sportsdataverse.baseball.ausl` — 8 endpoints.

> **Note:** Data from the tables of the Athletes Unlimited Softball League's own site (https://theausl.com). No key. Its terms allow personal use and bar robots. sdv-py publishes no data from it: each call reads the site when you run it, one request at a time.

> **Note:** The site gives no ids: a player is a last name and an initial, a club a short code in the player tables and a nickname elsewhere. `team` is null for a player who had more than one. The player tables do not add up to the club tables exactly.

**See also** (this API family):

- [AUSL](https://theausl.com) — the league

## ausl_schedule

Athletes Unlimited Softball League games with date, clubs and score, playoffs included.

**Endpoint URL:** `GET https://theausl.com/{season}/schedule`

**Valid URL:** [https://theausl.com/2026/schedule](https://theausl.com/2026/schedule)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY), 2025 on. |

### Returns {#ausl_schedule-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, the calendar year it is played in. |
| `game_date` | Date | Date of the game. |
| `away_city` | String | Place name of the visiting club, as the schedule gives it. |
| `away_team` | String | Nickname of the visiting club; null while the club is not known. |
| `home_city` | String | Place name of the home club, as the schedule gives it. |
| `home_team` | String | Nickname of the home club; null while the club is not known. |
| `away_score` | Int64 | Runs of the visiting club; null before the game. |
| `home_score` | Int64 | Runs of the home club; null before the game. |
| `result` | String | Result as the site prints it, the winner first. The site has named a wrong club in it; the scores beside it are right. |
| `label` | String | State or kind of the game, such as F/6 (over after six innings) or Championship. |
| `is_playoff` | Boolean | Whether the game is a play-in or championship game. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#ausl_schedule-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#ausl_schedule-example}

```python
ausl_schedule(season=2026)
```

## ausl_standings

Athletes Unlimited Softball League standings: record, streak and runs.

**Endpoint URL:** `GET https://theausl.com/{season}/standings`

**Valid URL:** [https://theausl.com/2026/standings](https://theausl.com/2026/standings)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY), 2025 on. |

### Returns {#ausl_standings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, the calendar year it is played in. |
| `team` | String | Club: a nickname, or a short code in the player tables. |
| `made_playoffs` | Boolean | Whether the site marks the club as in the playoffs; false for every club until they are decided. |
| `wins` | Int64 | Games won in the season. |
| `losses` | Int64 | Games lost in the season. |
| `win_percentage` | Float64 | Share of its games the club won. |
| `streak` | String | Current run of wins (W) or losses (L), such as L1. |
| `runs_scored` | Int64 | Runs the club scored. |
| `runs_allowed` | Int64 | Runs allowed in all, unearned ones included. |
| `run_differential` | Int64 | Runs scored less runs allowed. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#ausl_standings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#ausl_standings-example}

```python
ausl_standings(season=2026)
```

## ausl_player_batting

Batting of every Athletes Unlimited Softball League player in a season.

**Endpoint URL:** `GET https://theausl.com/{season}/stats`

**Valid URL:** [https://theausl.com/2026/stats](https://theausl.com/2026/stats)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY), 2025 on. |

### Returns {#ausl_player_batting-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, the calendar year it is played in. |
| `team` | String | Short code of the club; null for a player who had more than one. |
| `player` | String | Player as the site prints it: last name, then initial. |
| `games` | Int64 | Games played in the season. |
| `at_bats` | Int64 | Times at bat, walks left out. |
| `runs` | Int64 | Runs scored in the season. |
| `hits` | Int64 | Hits in the season. |
| `doubles` | Int64 | Hits for two bases. |
| `triples` | Int64 | Three-base hits. |
| `home_runs` | Int64 | Home runs in the season. |
| `runs_batted_in` | Int64 | Runs batted in. |
| `walks` | Int64 | Bases on balls. |
| `stolen_bases` | Int64 | Bases stolen in the season. |
| `caught_stealing` | Int64 | Times caught stealing. |
| `batting_average` | Float64 | Hits per time at bat. |
| `on_base_percentage` | Float64 | Share of plate appearances that reached base. |
| `slugging_percentage` | Float64 | Total bases per time at bat. |
| `ops` | Float64 | On-base percentage plus slugging percentage. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#ausl_player_batting-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#ausl_player_batting-example}

```python
ausl_player_batting(season=2026)
```

## ausl_player_pitching

Pitching of every Athletes Unlimited Softball League player in a season.

**Endpoint URL:** `GET https://theausl.com/{season}/stats/pitching`

**Valid URL:** [https://theausl.com/2026/stats/pitching](https://theausl.com/2026/stats/pitching)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY), 2025 on. |

### Returns {#ausl_player_pitching-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, the calendar year it is played in. |
| `team` | String | Short code of the club; null for a player who had more than one. |
| `player` | String | Player as the site prints it: last name, then initial. |
| `games` | Int64 | Games played in the season. |
| `games_started` | Int64 | Games the pitcher started. |
| `wins` | Int64 | Games won in the season. |
| `losses` | Int64 | Games lost in the season. |
| `saves` | Int64 | Games the pitchers saved. |
| `innings_pitched` | String | Innings pitched as printed: 11.1 is eleven innings and one out. |
| `outs_recorded` | Int64 | Outs recorded, three to an inning; the one to add up. |
| `earned_run_average` | Float64 | Earned runs per seven innings. |
| `hits_allowed` | Int64 | Hits allowed by the pitching. |
| `runs_allowed` | Int64 | Runs allowed in all, unearned ones included. |
| `earned_runs` | Int64 | Earned runs allowed. |
| `home_runs_allowed` | Int64 | Home runs allowed. |
| `walks` | Int64 | Bases on balls. |
| `strikeouts` | Int64 | Batters struck out. |
| `hit_batters` | Int64 | Batters hit by a pitch. |
| `opponent_batting_average` | Float64 | Batting average of the batters faced. |
| `complete_games` | Int64 | Complete games pitched. |
| `shutouts` | Int64 | Shutouts pitched. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#ausl_player_pitching-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#ausl_player_pitching-example}

```python
ausl_player_pitching(season=2026)
```

## ausl_player_fielding

Fielding of every Athletes Unlimited Softball League player in a season.

**Endpoint URL:** `GET https://theausl.com/{season}/stats/fielding`

**Valid URL:** [https://theausl.com/2026/stats/fielding](https://theausl.com/2026/stats/fielding)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY), 2025 on. |

### Returns {#ausl_player_fielding-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, the calendar year it is played in. |
| `team` | String | Short code of the club; null for a player who had more than one. |
| `player` | String | Player as the site prints it: last name, then initial. |
| `positions` | String | Positions played, with commas between them. |
| `putouts` | Int64 | Putouts in the field. |
| `assists` | Int64 | Assists in the field. |
| `errors` | Int64 | Errors in the field. |
| `fielding_percentage` | Float64 | Share of chances handled without an error. |
| `double_plays` | Int64 | Double plays taken part in. |
| `stolen_bases_allowed` | Int64 | Bases stolen against the player or club. |
| `runners_caught_stealing` | Int64 | Runners caught stealing. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#ausl_player_fielding-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#ausl_player_fielding-example}

```python
ausl_player_fielding(season=2026)
```

## ausl_team_batting

Batting of every Athletes Unlimited Softball League club in a season.

**Endpoint URL:** `GET https://theausl.com/{season}/stats/team/batting`

**Valid URL:** [https://theausl.com/2026/stats/team/batting](https://theausl.com/2026/stats/team/batting)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY), 2025 on. |

### Returns {#ausl_team_batting-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, the calendar year it is played in. |
| `team` | String | Club: a nickname, or a short code in the player tables. |
| `games` | Int64 | Games played in the season. |
| `at_bats` | Int64 | Times at bat, walks left out. |
| `runs` | Int64 | Runs scored in the season. |
| `hits` | Int64 | Hits in the season. |
| `doubles` | Int64 | Hits for two bases. |
| `triples` | Int64 | Three-base hits. |
| `home_runs` | Int64 | Home runs in the season. |
| `runs_batted_in` | Int64 | Runs batted in. |
| `walks` | Int64 | Bases on balls. |
| `stolen_bases` | Int64 | Bases stolen in the season. |
| `caught_stealing` | Int64 | Times caught stealing. |
| `batting_average` | Float64 | Hits per time at bat. |
| `on_base_percentage` | Float64 | Share of plate appearances that reached base. |
| `slugging_percentage` | Float64 | Total bases per time at bat. |
| `ops` | Float64 | On-base percentage plus slugging percentage. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#ausl_team_batting-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#ausl_team_batting-example}

```python
ausl_team_batting(season=2026)
```

## ausl_team_pitching

Pitching of every Athletes Unlimited Softball League club in a season.

**Endpoint URL:** `GET https://theausl.com/{season}/stats/team/pitching`

**Valid URL:** [https://theausl.com/2026/stats/team/pitching](https://theausl.com/2026/stats/team/pitching)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY), 2025 on. |

### Returns {#ausl_team_pitching-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, the calendar year it is played in. |
| `team` | String | Club: a nickname, or a short code in the player tables. |
| `pitching_appearances` | Int64 | Appearances of all the club's pitchers; the site heads it G. |
| `wins` | Int64 | Games won in the season. |
| `losses` | Int64 | Games lost in the season. |
| `saves` | Int64 | Games the pitchers saved. |
| `innings_pitched` | String | Innings pitched as printed: 11.1 is eleven innings and one out. |
| `outs_recorded` | Int64 | Outs recorded, three to an inning; the one to add up. |
| `earned_run_average` | Float64 | Earned runs per seven innings. |
| `hits_allowed` | Int64 | Hits allowed by the pitching. |
| `runs_allowed` | Int64 | Runs allowed in all, unearned ones included. |
| `earned_runs` | Int64 | Earned runs allowed. |
| `home_runs_allowed` | Int64 | Home runs allowed. |
| `walks` | Int64 | Bases on balls. |
| `strikeouts` | Int64 | Batters struck out. |
| `hit_batters` | Int64 | Batters hit by a pitch. |
| `opponent_batting_average` | Float64 | Batting average of the batters faced. |
| `complete_games` | Int64 | Complete games pitched. |
| `shutouts` | Int64 | Shutouts pitched. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#ausl_team_pitching-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#ausl_team_pitching-example}

```python
ausl_team_pitching(season=2026)
```

## ausl_team_fielding

Fielding of every Athletes Unlimited Softball League club in a season.

**Endpoint URL:** `GET https://theausl.com/{season}/stats/team/fielding`

**Valid URL:** [https://theausl.com/2026/stats/team/fielding](https://theausl.com/2026/stats/team/fielding)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY), 2025 on. |

### Returns {#ausl_team_fielding-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, the calendar year it is played in. |
| `team` | String | Club: a nickname, or a short code in the player tables. |
| `putouts` | Int64 | Putouts in the field. |
| `assists` | Int64 | Assists in the field. |
| `errors` | Int64 | Errors in the field. |
| `fielding_percentage` | Float64 | Share of chances handled without an error. |
| `double_plays` | Int64 | Double plays taken part in. |
| `stolen_bases_allowed` | Int64 | Bases stolen against the player or club. |
| `runners_caught_stealing` | Int64 | Runners caught stealing. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#ausl_team_fielding-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#ausl_team_fielding-example}

```python
ausl_team_fielding(season=2026)
```
