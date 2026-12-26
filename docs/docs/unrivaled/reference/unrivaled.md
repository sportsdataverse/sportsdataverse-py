---
title: Unrivaled (3-on-3) — Unrivaled page data (unrivaled.basketball; runtime only, no key)
sidebar_label: Unrivaled page data (unrivaled.basketball; runtime only, no key)
description: "Unrivaled (3-on-3) — Unrivaled page data (unrivaled.basketball; runtime only, no key) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 10
toc_max_heading_level: 2
---
# Unrivaled (3-on-3) — Unrivaled page data (unrivaled.basketball; runtime only, no key)

`sportsdataverse.basketball.unrivaled` — 9 endpoints.

> **Note:** Runtime only: each call reads one page of unrivaled.basketball. The site's terms do not allow bulk collection, so sdv-py publishes no data from it and ships no bulk tooling. Requests from one process are spaced at least half a second apart. No key.

> **Note:** Unrivaled is three-on-three: three seven-minute quarters, then a fourth played to a target score.

> **Note:** Ids are the site's own text ids. ESPN does not cover the league.

**See also** (this API family):

- [Unrivaled](https://www.unrivaled.basketball/schedule) — schedule, box scores and statistics

## unrivaled_schedule

A season's games: date, start time, venue, teams and scores.

**Endpoint URL:** `GET https://www.unrivaled.basketball/schedule`

**Valid URL:** [https://www.unrivaled.basketball/schedule?season=2026&games=All](https://www.unrivaled.basketball/schedule?season=2026&games=All)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  |  | `Y` | Season, named by the year it is played in (2026 is January to March 2026); omitted, the site's own choice. |
| `games` | `games` |  |  | `Y` | ``All`` for played and coming games; any other value, the coming ones. |

### Returns {#unrivaled_schedule-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it is played in. |
| `game_id` | String | Game id, the text id in the site's addresses. |
| `game_date` | Date | Date of the game, Eastern time. |
| `start_time` | Datetime | Scheduled start (UTC); missing once the game is played. |
| `event` | String | Round or special event the game belongs to; missing for a normal league night. |
| `venue` | String | Arena the game is played in. |
| `playoffs` | Boolean | True for a playoff game. |
| `away_team` | String | Club name of the away side. |
| `away_score` | Int64 | Points scored by the away side; missing before the game. |
| `home_team` | String | Club name of the home side. |
| `home_score` | Int64 | Points scored by the home side; missing before the game. |
| `final` | Boolean | True once the game is finished. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#unrivaled_schedule-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such game or player (HTTP 404), or parsed standings of a season that the site does not show. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or a page without its data. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#unrivaled_schedule-example}

```python
unrivaled_schedule(season=2026)
```

## unrivaled_player_stats

Every player's season statistics.

**Endpoint URL:** `GET https://www.unrivaled.basketball/stats/player`

**Valid URL:** [https://www.unrivaled.basketball/stats/player?season=2026](https://www.unrivaled.basketball/stats/player?season=2026)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  |  | `Y` | Season, named by the year it is played in (2026 is January to March 2026); omitted, the site's own choice. |

### Returns {#unrivaled_player_stats-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it is played in. |
| `player_id` | String | Player id, the text id in the site's addresses. |
| `player` | String | Name of the player. |
| `team` | String | Club name, such as Lunar Owls. |
| `games` | Int64 | Games played this season. |
| `seconds_played` | Int64 | Seconds played over the whole season. |
| `minutes` | Float64 | Minutes a game. |
| `points` | Float64 | Points scored a game. |
| `field_goals_made` | Float64 | Field goals made a game. |
| `field_goals_attempted` | Float64 | Field goals attempted a game. |
| `field_goal_pct` | Float64 | Field goal percentage, 0 to 100. |
| `three_pointers_made` | Float64 | Three-pointers made a game. |
| `three_pointers_attempted` | Float64 | Three-pointers attempted a game. |
| `three_point_pct` | Float64 | Three-point percentage, 0 to 100. |
| `free_throws_made` | Float64 | Free throws made a game. |
| `free_throws_attempted` | Float64 | Free throws attempted a game. |
| `free_throw_pct` | Float64 | Free throw percentage, 0 to 100. |
| `offensive_rebounds` | Float64 | Offensive rebounds a game. |
| `defensive_rebounds` | Float64 | Defensive rebounds a game. |
| `rebounds` | Float64 | Rebounds a game. |
| `assists` | Float64 | Assists per game played. |
| `steals` | Float64 | Steals per game played. |
| `blocks` | Float64 | Shots blocked a game. |
| `turnovers` | Float64 | Turnovers a game. |
| `fouls` | Float64 | Fouls committed a game. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#unrivaled_player_stats-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such game or player (HTTP 404), or parsed standings of a season that the site does not show. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or a page without its data. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#unrivaled_player_stats-example}

```python
unrivaled_player_stats(season=2026)
```

## unrivaled_team_stats

Every club's season statistics.

**Endpoint URL:** `GET https://www.unrivaled.basketball/stats/team`

**Valid URL:** [https://www.unrivaled.basketball/stats/team?season=2026](https://www.unrivaled.basketball/stats/team?season=2026)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  |  | `Y` | Season, named by the year it is played in (2026 is January to March 2026); omitted, the site's own choice. |

### Returns {#unrivaled_team_stats-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it is played in. |
| `team_id` | String | Club id, the site's own text id. |
| `team` | String | Club name, such as Lunar Owls. |
| `games` | Int64 | Games played this season. |
| `points` | Float64 | Points scored a game. |
| `offensive_rebounds` | Float64 | Offensive rebounds a game. |
| `defensive_rebounds` | Float64 | Defensive rebounds a game. |
| `rebounds` | Float64 | Rebounds a game. |
| `assists` | Float64 | Assists per game played. |
| `steals` | Float64 | Steals per game played. |
| `blocks` | Float64 | Shots blocked a game. |
| `turnovers` | Float64 | Turnovers a game. |
| `fouls` | Float64 | Fouls committed a game. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#unrivaled_team_stats-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such game or player (HTTP 404), or parsed standings of a season that the site does not show. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or a page without its data. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#unrivaled_team_stats-example}

```python
unrivaled_team_stats(season=2026)
```

## unrivaled_players

The current rosters: position, height, number and club.

**Endpoint URL:** `GET https://www.unrivaled.basketball/players`

**Valid URL:** [https://www.unrivaled.basketball/players](https://www.unrivaled.basketball/players)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#unrivaled_players-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `player_id` | String | Player id, the text id in the site's addresses. |
| `first_name` | String | First name of the player. |
| `last_name` | String | Last name of the player. |
| `position` | String | Position as a letter: G guard, W wing, F forward; missing where the site has none. |
| `height` | String | Height as feet and inches, such as 6-0. |
| `jersey` | String | Jersey number; missing where the site has none. |
| `team` | String | Club name, such as Lunar Owls. |
| `on_roster` | Boolean | True for a player on a club, False for one in the league's Player Pool. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#unrivaled_players-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such game or player (HTTP 404), or parsed standings of a season that the site does not show. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or a page without its data. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#unrivaled_players-example}

```python
unrivaled_players()
```

## unrivaled_standings

The standings of the season the site shows: record, games back, points for and against, streak.

**Endpoint URL:** `GET https://www.unrivaled.basketball/standings`

**Valid URL:** [https://www.unrivaled.basketball/standings?season=2026](https://www.unrivaled.basketball/standings?season=2026)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  |  | `Y` | Season, named by the year it is played in (2026 is January to March 2026); omitted, the season the site shows. The site shows one season only, and the parsed table of any other is refused. |

### Returns {#unrivaled_standings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it is played in. |
| `rank` | Int64 | Place in the standings. |
| `team` | String | Club name, such as Lunar Owls. |
| `wins` | Int64 | Games won this season. |
| `losses` | Int64 | Games lost this season. |
| `win_pct` | Float64 | Share of games won, 0 to 1. |
| `games_back` | Float64 | Games behind the leader. |
| `points_for` | Int64 | Points scored over the season. |
| `points_against` | Int64 | Points allowed over the season. |
| `point_differential` | Int64 | Points scored minus points allowed. |
| `streak` | String | Current run of results, such as W3 or L1. |
| `clinched_playoffs` | Boolean | True once the club has a playoff place. |
| `eliminated` | Boolean | True once the club can no longer reach the playoffs. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#unrivaled_standings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such game or player (HTTP 404), or parsed standings of a season that the site does not show. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or a page without its data. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#unrivaled_standings-example}

```python
unrivaled_standings(season=2026)
```

## unrivaled_box_score

A game's player box score.

**Endpoint URL:** `GET https://www.unrivaled.basketball/game/{game_id}/box-score`

**Valid URL:** [https://www.unrivaled.basketball/game/0ovi1o3gceaf/box-score](https://www.unrivaled.basketball/game/0ovi1o3gceaf/box-score)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `game_id` | `game_id` |  | `Y` |  | Game id, from ``unrivaled_schedule``. |

### Returns {#unrivaled_box_score-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Game id, the text id in the site's addresses. |
| `team` | String | Club name, such as Lunar Owls. |
| `player_id` | String | Player id, the text id in the site's addresses. |
| `player` | String | Name of the player. |
| `jersey` | String | Jersey number worn in the game. |
| `starter` | Boolean | True when the player started the game. |
| `played` | Boolean | False for a player who did not get into the game. |
| `minutes` | Float64 | Minutes played. |
| `points` | Int64 | Points scored in the game or season. |
| `field_goals_made` | Int64 | Field goals made, threes included. |
| `field_goals_attempted` | Int64 | Field goals attempted, threes included. |
| `three_pointers_made` | Int64 | Three-point shots made. |
| `three_pointers_attempted` | Int64 | Three-point shots attempted. |
| `free_throws_made` | Int64 | Free throws made. |
| `free_throws_attempted` | Int64 | Free throws attempted. |
| `rebounds` | Int64 | Total rebounds, offensive and defensive. |
| `offensive_rebounds` | Int64 | Offensive rebounds. |
| `defensive_rebounds` | Int64 | Defensive rebounds. |
| `assists` | Int64 | Assists credited to the player or club. |
| `steals` | Int64 | Steals credited to the player or club. |
| `blocks` | Int64 | Shots blocked by the player or club. |
| `turnovers` | Int64 | Turnovers committed. |
| `fouls` | Int64 | Personal fouls committed. |
| `plus_minus` | Int64 | Club's points minus the opponent's while the player was on court. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#unrivaled_box_score-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such game or player (HTTP 404), or parsed standings of a season that the site does not show. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or a page without its data. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#unrivaled_box_score-example}

```python
unrivaled_box_score(game_id='0ovi1o3gceaf')
```

## unrivaled_play_by_play

A game's play-by-play: quarter, clock, club, text and running score.

**Endpoint URL:** `GET https://www.unrivaled.basketball/game/{game_id}/play-by-play`

**Valid URL:** [https://www.unrivaled.basketball/game/0ovi1o3gceaf/play-by-play](https://www.unrivaled.basketball/game/0ovi1o3gceaf/play-by-play)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `game_id` | `game_id` |  | `Y` |  | Game id, from ``unrivaled_schedule``. |

### Returns {#unrivaled_play_by_play-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Game id, the text id in the site's addresses. |
| `play` | Int64 | Order of the play in the game, from 1. |
| `quarter` | Int64 | Quarter of the game, 1 to 4. |
| `clock` | String | Clock as shown: time left in quarters 1 to 3, time played in quarter 4. |
| `clock_counts_up` | Boolean | True in quarter 4, which is played to a target score. |
| `team` | String | Club the play belongs to; missing for a neutral event. On a block it is the shooter's club, not the blocker's. |
| `text` | String | Description of the play as published. |
| `away_score` | Int64 | Away side's score after the play. |
| `home_score` | Int64 | Home side's score after the play. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#unrivaled_play_by_play-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such game or player (HTTP 404), or parsed standings of a season that the site does not show. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or a page without its data. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#unrivaled_play_by_play-example}

```python
unrivaled_play_by_play(game_id='0ovi1o3gceaf')
```

## unrivaled_game_summary

A game's team line: points by quarter and the club's totals. Its rebounds and turnovers include the club's own, which no player is credited with, so they can exceed the box score's.

**Endpoint URL:** `GET https://www.unrivaled.basketball/game/{game_id}`

**Valid URL:** [https://www.unrivaled.basketball/game/0ovi1o3gceaf](https://www.unrivaled.basketball/game/0ovi1o3gceaf)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `game_id` | `game_id` |  | `Y` |  | Game id, from ``unrivaled_schedule``. |

### Returns {#unrivaled_game_summary-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Game id, the text id in the site's addresses. |
| `team` | String | Club name, such as Lunar Owls. |
| `home` | Boolean | True for the home club. |
| `quarter_1` | Int64 | Points scored in quarter 1. |
| `quarter_2` | Int64 | Points scored in quarter 2. |
| `quarter_3` | Int64 | Points scored in quarter 3. |
| `quarter_4` | Int64 | Points scored in quarter 4, played to a target score. |
| `points` | Int64 | Points scored in the game. |
| `field_goals_made` | Int64 | Field goals made, threes included. |
| `field_goals_attempted` | Int64 | Field goals attempted, threes included. |
| `field_goal_pct` | Float64 | Field goal percentage, 0 to 100. |
| `three_pointers_made` | Int64 | Three-point shots made. |
| `three_point_pct` | Float64 | Three-point percentage, 0 to 100. |
| `free_throws_made` | Int64 | Free throws made. |
| `free_throws_attempted` | Int64 | Free throws attempted. |
| `free_throw_pct` | Float64 | Free throw percentage, 0 to 100. |
| `rebounds` | Int64 | Total rebounds, offensive and defensive. |
| `offensive_rebounds` | Int64 | Offensive rebounds. |
| `defensive_rebounds` | Int64 | Defensive rebounds. |
| `assists` | Int64 | Assists credited to the player or club. |
| `steals` | Int64 | Steals credited to the player or club. |
| `blocks` | Int64 | Shots blocked by the player or club. |
| `turnovers` | Int64 | Turnovers committed. |
| `fouls` | Int64 | Personal fouls committed. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#unrivaled_game_summary-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such game or player (HTTP 404), or parsed standings of a season that the site does not show. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or a page without its data. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#unrivaled_game_summary-example}

```python
unrivaled_game_summary(game_id='0ovi1o3gceaf')
```

## unrivaled_player_games

A player's box score in every game of a season.

**Endpoint URL:** `GET https://www.unrivaled.basketball/player/{player}`

**Valid URL:** [https://www.unrivaled.basketball/player/monique-billings-3i2p8x364hv1?season=2026](https://www.unrivaled.basketball/player/monique-billings-3i2p8x364hv1?season=2026)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `player` | `player` |  | `Y` |  | Name and id as in a player link, such as ``monique-billings-3i2p8x364hv1``: the ``player_id`` of ``unrivaled_box_score``. |
| `season` | `season` |  |  | `Y` | Season, named by the year it is played in (2026 is January to March 2026); omitted, the site's own choice. |

### Returns {#unrivaled_player_games-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it is played in. |
| `player_id` | String | Player id, the text id in the site's addresses. |
| `game_id` | String | Game id, the text id in the site's addresses. |
| `game_date` | Date | Date of the game, Eastern time. |
| `away_team` | String | Club name of the away side. |
| `home_team` | String | Club name of the home side. |
| `minutes` | Float64 | Minutes played. |
| `points` | Int64 | Points scored in the game or season. |
| `field_goals_made` | Int64 | Field goals made, threes included. |
| `field_goals_attempted` | Int64 | Field goals attempted, threes included. |
| `three_pointers_made` | Int64 | Three-point shots made. |
| `three_pointers_attempted` | Int64 | Three-point shots attempted. |
| `free_throws_made` | Int64 | Free throws made. |
| `free_throws_attempted` | Int64 | Free throws attempted. |
| `rebounds` | Int64 | Total rebounds, offensive and defensive. |
| `offensive_rebounds` | Int64 | Offensive rebounds. |
| `defensive_rebounds` | Int64 | Defensive rebounds. |
| `assists` | Int64 | Assists credited to the player or club. |
| `steals` | Int64 | Steals credited to the player or club. |
| `blocks` | Int64 | Shots blocked by the player or club. |
| `turnovers` | Int64 | Turnovers committed. |
| `fouls` | Int64 | Personal fouls committed. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#unrivaled_player_games-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such game or player (HTTP 404), or parsed standings of a season that the site does not show. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or a page without its data. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#unrivaled_player_games-example}

```python
unrivaled_player_games(player='monique-billings-3i2p8x364hv1', season=2026)
```
