---
title: Women's Pro Baseball League — Women's Pro Baseball League stats feed (stats.womensprobaseballleague.com; runtime only, no key)
sidebar_label: Women's Pro Baseball League stats feed (stats.womensprobaseballleague.com; runtime only, no key)
description: "Women's Pro Baseball League — Women's Pro Baseball League stats feed (stats.womensprobaseballleague.com; runtime only, no key) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 10
toc_max_heading_level: 2
---
# Women's Pro Baseball League — Women's Pro Baseball League stats feed (stats.womensprobaseballleague.com; runtime only, no key)

`sportsdataverse.baseball.wpbl` — 15 endpoints.

> **Note:** Runtime only: each call reads the feed behind the league's own schedule, standings and box score pages, which is undocumented. sdv-py publishes no data from it and ships no bulk tooling. Calls from one process are spaced at least a second apart; a retry after a server error follows the package's usual backoff. No key.

> **Note:** `wpbl_line_score`, `wpbl_batting`, `wpbl_pitching`, `wpbl_fielding`, `wpbl_play_by_play` and `wpbl_pitches` read the same answer: with `return_parsed=False` one call gives all of it. A game that has not been played has a line score without runs, and no rows in the other five.

> **Note:** The feed has the league from its first season, 2026. Season, team, player and game ids are the feed's own text ids, not ESPN's, and a team or player has a second id in the playoffs.

> **Note:** Games are seven innings, and the feed's earned run average is per seven innings. A home run's `runs_scored` counts the batter, whom the feed leaves out, and is always an `is_scoring_play`.

**See also** (this API family):

- [Women's Pro Baseball League](https://www.womensprobaseballleague.com/) — schedule, standings and statistics
- [load_mlb_retrosheet_wpbl](https://py.sportsdataverse.org/docs/mlb/) — Retrosheet's edition of the 2026 season as a release: games, box scores and plays with Retrosheet's ids

## wpbl_seasons

The league's seasons, each one's playoffs on a row of their own.

**Endpoint URL:** `GET https://stats.womensprobaseballleague.com/v1/seasons`

**Valid URL:** [https://stats.womensprobaseballleague.com/v1/seasons](https://stats.womensprobaseballleague.com/v1/seasons)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#wpbl_seasons-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season_id` | String | Season id that the other functions take. |
| `season` | Int64 | Year of the season. |
| `season_name` | String | Name of the season as the league gives it. |
| `is_default` | Boolean | Whether this is the season the feed uses when none is asked for. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#wpbl_seasons-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The feed has no such season, team, player or game, or nobody on that leaderboard. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument the feed rejected (HTTP 400 or 422), such as a statistic it keeps no leaders of. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#wpbl_seasons-example}

```python
wpbl_seasons()
```

## wpbl_schedule

The games: start time, teams, score and status, for one season or all of them.

**Endpoint URL:** `GET https://stats.womensprobaseballleague.com/v1/games`

**Valid URL:** [https://stats.womensprobaseballleague.com/v1/games?season_id=c9sgab9f9yx00z75&limit=200](https://stats.womensprobaseballleague.com/v1/games?season_id=c9sgab9f9yx00z75&limit=200)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season_id` | `season_id` |  |  | `Y` | Season id from ``wpbl_seasons()``; omitted, every season. The playoffs are a season of their own. |

### Returns {#wpbl_schedule-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season_id` | String | Season id, as in wpbl_seasons(); the playoffs have their own. |
| `game_id` | String | Game id that the box score functions take. |
| `game_type` | String | Kind of game as the feed codes it: regularSeason or postSeason. |
| `start_time` | Datetime | Scheduled start, in UTC. |
| `status` | String | Status as the feed words it, such as Not Started or Final - 8 innings. |
| `is_final` | Boolean | Whether the game has been completed. |
| `innings` | Int64 | Innings played in a completed game; seven is regulation. |
| `away_team_id` | String | Team id of the away team. |
| `away_team` | String | Full name of the away team. |
| `away_score` | Int64 | Runs of the away team; null before the game. |
| `home_team_id` | String | Team id of the home team. |
| `home_team` | String | Full name of the home team. |
| `home_score` | Int64 | Runs of the home team; null before the game. |
| `counts_in_standings` | Boolean | Whether the game counts in the standings. |
| `is_weather_delay` | Boolean | Whether the feed marks the game as delayed by weather. |
| `completed_at` | Datetime | When the feed recorded the end of the game, in UTC. |
| `updated_at` | Datetime | When the feed last changed the game, in UTC. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#wpbl_schedule-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The feed has no such season, team, player or game, or nobody on that leaderboard. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument the feed rejected (HTTP 400 or 422), such as a statistic it keeps no leaders of. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#wpbl_schedule-example}

```python
wpbl_schedule(season_id='c9sgab9f9yx00z75')
```

## wpbl_standings

A season's table: record, runs for and against, home and away splits and streak.

**Endpoint URL:** `GET https://stats.womensprobaseballleague.com/v1/seasons/{season_id}/standings`

**Valid URL:** [https://stats.womensprobaseballleague.com/v1/seasons/c9sgab9f9yx00z75/standings](https://stats.womensprobaseballleague.com/v1/seasons/c9sgab9f9yx00z75/standings)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season_id` | `season_id` |  | `Y` |  | Season id from ``wpbl_seasons()``. The playoffs are a season of their own. |

### Returns {#wpbl_standings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season_id` | String | Season id, as in wpbl_seasons(); the playoffs have their own. |
| `rank` | Int64 | Place in the table. |
| `is_tied` | Boolean | Whether the place is shared. |
| `team_id` | String | Team id, as in wpbl_teams(); another one in the playoffs. |
| `team` | String | Full name of the team. |
| `games_played` | Int64 | Games played by the team. |
| `wins` | Int64 | Games won by the team. |
| `losses` | Int64 | Games lost by the team. |
| `ties` | Int64 | Games tied by the team. |
| `winning_percentage` | Float64 | Share of games won. |
| `games_behind` | Float64 | Games behind the leader. |
| `runs_for` | Int64 | Runs scored by the team. |
| `runs_against` | Int64 | Runs allowed by the team. |
| `run_differential` | Int64 | Runs scored less runs allowed. |
| `hits` | Int64 | Hits by the team. |
| `errors` | Int64 | Errors by the team. |
| `left_on_base` | Int64 | Runners the team left on base. |
| `home_wins` | Int64 | Games won at home. |
| `home_losses` | Int64 | Games lost at home. |
| `away_wins` | Int64 | Games won on the road. |
| `away_losses` | Int64 | Games lost on the road. |
| `last_ten_wins` | Int64 | Wins in the last ten games. |
| `last_ten_losses` | Int64 | Losses in the last ten games. |
| `streak_type` | String | Kind of the current streak as the feed codes it. |
| `streak_length` | Int64 | Games in the current streak. |
| `logo_url` | String | Address of the team's logo. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#wpbl_standings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The feed has no such season, team, player or game, or nobody on that leaderboard. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument the feed rejected (HTTP 400 or 422), such as a statistic it keeps no leaders of. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#wpbl_standings-example}

```python
wpbl_standings(season_id='c9sgab9f9yx00z75')
```

## wpbl_leaders

A season's leaderboard for one statistic.

**Endpoint URL:** `GET https://stats.womensprobaseballleague.com/v1/seasons/{season_id}/leaders`

**Valid URL:** [https://stats.womensprobaseballleague.com/v1/seasons/c9sgab9f9yx00z75/leaders?stat=era&limit=25](https://stats.womensprobaseballleague.com/v1/seasons/c9sgab9f9yx00z75/leaders?stat=era&limit=25)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season_id` | `season_id` |  | `Y` |  | Season id from ``wpbl_seasons()``. The playoffs are a season of their own. |
| `stat` | `stat` |  |  | `Y` | Statistic to rank by: ``home_runs``, ``runs``, ``hits``, ``rbi``, ``stolen_bases``, ``era``, ``strikeouts`` (by pitchers), ``wins``, ``saves``, ``fielding_percentage`` or ``errors``. |
| `limit` | `limit` |  |  | `Y` | Most players to return. |

### Returns {#wpbl_leaders-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season_id` | String | Season id, as in wpbl_seasons(); the playoffs have their own. |
| `stat` | String | Statistic the board ranks by. |
| `rank` | Int64 | Place on the board; ties share one. |
| `is_tied` | Boolean | Whether the place is shared. |
| `player_id` | String | Player id, as in wpbl_roster(); another one in the playoffs. |
| `player` | String | Full name of the player. |
| `team_ids` | List | Ids of the teams the player appeared for. |
| `value` | Float64 | Value of the ranked statistic. |
| `games_played` | Int64 | Games the player played. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#wpbl_leaders-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The feed has no such season, team, player or game, or nobody on that leaderboard. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument the feed rejected (HTTP 400 or 422), such as a statistic it keeps no leaders of. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#wpbl_leaders-example}

```python
wpbl_leaders(season_id='c9sgab9f9yx00z75', stat='era')
```

## wpbl_teams

A season's teams, with their ids and logos.

**Endpoint URL:** `GET https://stats.womensprobaseballleague.com/v1/teams`

**Valid URL:** [https://stats.womensprobaseballleague.com/v1/teams?season_id=c9sgab9f9yx00z75](https://stats.womensprobaseballleague.com/v1/teams?season_id=c9sgab9f9yx00z75)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season_id` | `season_id` |  |  | `Y` | Season id from ``wpbl_seasons()``; omitted, every season. The playoffs are a season of their own. |

### Returns {#wpbl_teams-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season_id` | String | Season id, as in wpbl_seasons(); the playoffs have their own. |
| `team_id` | String | Team id that the roster and statistics functions take. |
| `team` | String | Full name of the team. |
| `team_code` | String | Code of the team, the same in the playoffs. |
| `team_url` | String | Team's page on the league's website. |
| `logo_url` | String | Address of the team's logo. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#wpbl_teams-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The feed has no such season, team, player or game, or nobody on that leaderboard. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument the feed rejected (HTTP 400 or 422), such as a statistic it keeps no leaders of. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#wpbl_teams-example}

```python
wpbl_teams(season_id='c9sgab9f9yx00z75')
```

## wpbl_roster

A team's players: position, uniform, and batting and throwing hand.

**Endpoint URL:** `GET https://stats.womensprobaseballleague.com/v1/teams/{team_id}/players`

**Valid URL:** [https://stats.womensprobaseballleague.com/v1/teams/9f08or2mffx81409/players](https://stats.womensprobaseballleague.com/v1/teams/9f08or2mffx81409/players)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `team_id` | `team_id` |  | `Y` |  | Team id from ``wpbl_teams()``. A team has another id in the playoffs. |

### Returns {#wpbl_roster-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `team_id` | String | Team id, as in wpbl_teams(); another one in the playoffs. |
| `player_id` | String | Player id, as in wpbl_roster(); another one in the playoffs. |
| `player` | String | Full name of the player. |
| `first_name` | String | First name of the player. |
| `last_name` | String | Last name of the player. |
| `position` | String | Listed position, such as SS or P. |
| `uniform` | String | Uniform number, as text. |
| `bats` | String | Batting hand: L, R or S for both. |
| `throws` | String | Throwing hand: L or R. |
| `is_active` | Boolean | Whether the feed lists the player as active. |
| `player_status` | String | Roster status as the feed words it, such as ACTIVE. |
| `profile_url` | String | Player's page on the league's website. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#wpbl_roster-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The feed has no such season, team, player or game, or nobody on that leaderboard. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument the feed rejected (HTTP 400 or 422), such as a statistic it keeps no leaders of. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#wpbl_roster-example}

```python
wpbl_roster(team_id='9f08or2mffx81409')
```

## wpbl_player

One player: team, position, uniform, and batting and throwing hand.

**Endpoint URL:** `GET https://stats.womensprobaseballleague.com/v1/players/{player_id}`

**Valid URL:** [https://stats.womensprobaseballleague.com/v1/players/ow19tkcctx9fd643](https://stats.womensprobaseballleague.com/v1/players/ow19tkcctx9fd643)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `player_id` | `player_id` |  | `Y` |  | Player id from ``wpbl_roster()``. A player has another id in the playoffs. |

### Returns {#wpbl_player-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `team_id` | String | Team id, as in wpbl_teams(); another one in the playoffs. |
| `player_id` | String | Player id, as in wpbl_roster(); another one in the playoffs. |
| `player` | String | Full name of the player. |
| `first_name` | String | First name of the player. |
| `last_name` | String | Last name of the player. |
| `position` | String | Listed position, such as SS or P. |
| `uniform` | String | Uniform number, as text. |
| `bats` | String | Batting hand: L, R or S for both. |
| `throws` | String | Throwing hand: L or R. |
| `is_active` | Boolean | Whether the feed lists the player as active. |
| `player_status` | String | Roster status as the feed words it, such as ACTIVE. |
| `profile_url` | String | Player's page on the league's website. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#wpbl_player-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The feed has no such season, team, player or game, or nobody on that leaderboard. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument the feed rejected (HTTP 400 or 422), such as a statistic it keeps no leaders of. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#wpbl_player-example}

```python
wpbl_player(player_id='ow19tkcctx9fd643')
```

## wpbl_player_stats

A player's season totals: batting, pitching and fielding in one row.

**Endpoint URL:** `GET https://stats.womensprobaseballleague.com/v1/players/{player_id}/stats`

**Valid URL:** [https://stats.womensprobaseballleague.com/v1/players/ow19tkcctx9fd643/stats?season_id=c9sgab9f9yx00z75](https://stats.womensprobaseballleague.com/v1/players/ow19tkcctx9fd643/stats?season_id=c9sgab9f9yx00z75)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `player_id` | `player_id` |  | `Y` |  | Player id from ``wpbl_roster()``. A player has another id in the playoffs. |
| `season_id` | `season_id` |  | `Y` |  | Season id from ``wpbl_seasons()``. The playoffs are a season of their own. |

### Returns {#wpbl_player_stats-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season_id` | String | Season id, as in wpbl_seasons(); the playoffs have their own. |
| `player_id` | String | Player id, as in wpbl_roster(); another one in the playoffs. |
| `player` | String | Full name of the player. |
| `team_ids` | List | Ids of the teams the player appeared for. |
| `batting_games` | Int64 | Games counted in the batting totals. |
| `plate_appearances` | Int64 | Plate appearances: at-bats, walks, hit by pitch and sacrifices added up. |
| `at_bats` | Int64 | Official at-bats. |
| `runs` | Int64 | Runs scored by the player or team. |
| `hits` | Int64 | Hits of any kind. |
| `doubles` | Int64 | Hits good for two bases. |
| `triples` | Int64 | Hits good for three bases. |
| `home_runs` | Int64 | Home runs hit at bat. |
| `rbi` | Int64 | Runs batted in. |
| `walks` | Int64 | Walks drawn, intentional ones included. |
| `hit_by_pitch` | Int64 | Times hit by a pitch. |
| `strikeouts` | Int64 | Times struck out batting. |
| `sacrifice_hits` | Int64 | Sacrifice bunts. |
| `sacrifice_flies` | Int64 | Sacrifice flies hit. |
| `stolen_bases` | Int64 | Bases stolen as a runner. |
| `caught_stealing` | Int64 | Times caught stealing. |
| `total_bases` | Int64 | Total bases: one for a single up to four for a home run. |
| `batting_average` | Float64 | Hits per at-bat; null without an at-bat. |
| `on_base_percentage` | Float64 | On-base percentage; null without a plate appearance. |
| `slugging_percentage` | Float64 | Total bases per at-bat, worked out here because the feed sends 0. |
| `ops` | Float64 | On-base plus slugging percentage, worked out here because the feed leaves slugging out. |
| `pitching_games` | Int64 | Games pitched in. |
| `pitching_games_started` | Int64 | Games started as the pitcher. |
| `outs_pitched` | Int64 | Outs recorded while pitching. |
| `innings_pitched` | String | Innings pitched as text: 4.2 is four innings and two outs. |
| `hits_allowed` | Int64 | Hits allowed by the pitcher or staff. |
| `runs_allowed` | Int64 | Runs allowed, earned or not. |
| `earned_runs` | Int64 | Earned runs allowed. |
| `era` | Float64 | Earned runs allowed per seven innings; null without an out. |
| `walks_allowed` | Int64 | Walks allowed by the pitcher or staff. |
| `pitching_strikeouts` | Int64 | Strikeouts by the pitcher or staff. |
| `home_runs_allowed` | Int64 | Home runs allowed. |
| `batters_faced` | Int64 | Batters faced by the pitcher or staff. |
| `pitch_count` | Int64 | Pitches thrown. |
| `pitching_wins` | Int64 | Wins credited to the pitcher or staff. |
| `pitching_losses` | Int64 | Losses charged to the pitcher or staff. |
| `saves` | Int64 | Saves credited. |
| `fielding_games` | Int64 | Games counted in the fielding totals. |
| `putouts` | Int64 | Putouts made in the field. |
| `assists` | Int64 | Assists on outs. |
| `errors` | Int64 | Fielding errors made. |
| `total_chances` | Int64 | Putouts, assists and errors added up. |
| `passed_balls` | Int64 | Passed balls by the catcher. |
| `fielding_percentage` | Float64 | Share of total chances handled without an error; null without a chance. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#wpbl_player_stats-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The feed has no such season, team, player or game, or nobody on that leaderboard. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument the feed rejected (HTTP 400 or 422), such as a statistic it keeps no leaders of. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#wpbl_player_stats-example}

```python
wpbl_player_stats(player_id='ow19tkcctx9fd643', season_id='c9sgab9f9yx00z75')
```

## wpbl_team_stats

A team's record and season totals: batting, pitching and fielding in one row.

**Endpoint URL:** `GET https://stats.womensprobaseballleague.com/v1/teams/{team_id}/stats`

**Valid URL:** [https://stats.womensprobaseballleague.com/v1/teams/9f08or2mffx81409/stats?season_id=c9sgab9f9yx00z75](https://stats.womensprobaseballleague.com/v1/teams/9f08or2mffx81409/stats?season_id=c9sgab9f9yx00z75)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `team_id` | `team_id` |  | `Y` |  | Team id from ``wpbl_teams()``. A team has another id in the playoffs. |
| `season_id` | `season_id` |  | `Y` |  | Season id from ``wpbl_seasons()``. The playoffs are a season of their own. |

### Returns {#wpbl_team_stats-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season_id` | String | Season id, as in wpbl_seasons(); the playoffs have their own. |
| `team_id` | String | Team id, as in wpbl_teams(); another one in the playoffs. |
| `team` | String | Full name of the team. |
| `wins` | Int64 | Games won by the team. |
| `losses` | Int64 | Games lost by the team. |
| `ties` | Int64 | Games tied by the team. |
| `batting_games` | Int64 | Games counted in the batting totals. |
| `plate_appearances` | Int64 | Plate appearances: at-bats, walks, hit by pitch and sacrifices added up. |
| `at_bats` | Int64 | Official at-bats. |
| `runs` | Int64 | Runs scored by the player or team. |
| `hits` | Int64 | Hits of any kind. |
| `doubles` | Int64 | Hits good for two bases. |
| `triples` | Int64 | Hits good for three bases. |
| `home_runs` | Int64 | Home runs hit at bat. |
| `rbi` | Int64 | Runs batted in. |
| `walks` | Int64 | Walks drawn, intentional ones included. |
| `hit_by_pitch` | Int64 | Times hit by a pitch. |
| `strikeouts` | Int64 | Times struck out batting. |
| `sacrifice_hits` | Int64 | Sacrifice bunts. |
| `sacrifice_flies` | Int64 | Sacrifice flies hit. |
| `stolen_bases` | Int64 | Bases stolen as a runner. |
| `caught_stealing` | Int64 | Times caught stealing. |
| `total_bases` | Int64 | Total bases: one for a single up to four for a home run. |
| `batting_average` | Float64 | Hits per at-bat; null without an at-bat. |
| `on_base_percentage` | Float64 | On-base percentage; null without a plate appearance. |
| `slugging_percentage` | Float64 | Total bases per at-bat, worked out here because the feed sends 0. |
| `ops` | Float64 | On-base plus slugging percentage, worked out here because the feed leaves slugging out. |
| `pitching_games` | Int64 | Games pitched in. |
| `pitching_games_started` | Int64 | Games started as the pitcher. |
| `outs_pitched` | Int64 | Outs recorded while pitching. |
| `innings_pitched` | String | Innings pitched as text: 4.2 is four innings and two outs. |
| `hits_allowed` | Int64 | Hits allowed by the pitcher or staff. |
| `runs_allowed` | Int64 | Runs allowed, earned or not. |
| `earned_runs` | Int64 | Earned runs allowed. |
| `era` | Float64 | Earned runs allowed per seven innings; null without an out. |
| `walks_allowed` | Int64 | Walks allowed by the pitcher or staff. |
| `pitching_strikeouts` | Int64 | Strikeouts by the pitcher or staff. |
| `home_runs_allowed` | Int64 | Home runs allowed. |
| `batters_faced` | Int64 | Batters faced by the pitcher or staff. |
| `pitch_count` | Int64 | Pitches thrown. |
| `pitching_wins` | Int64 | Wins credited to the pitcher or staff. |
| `pitching_losses` | Int64 | Losses charged to the pitcher or staff. |
| `saves` | Int64 | Saves credited. |
| `fielding_games` | Int64 | Games counted in the fielding totals. |
| `putouts` | Int64 | Putouts made in the field. |
| `assists` | Int64 | Assists on outs. |
| `errors` | Int64 | Fielding errors made. |
| `total_chances` | Int64 | Putouts, assists and errors added up. |
| `passed_balls` | Int64 | Passed balls by the catcher. |
| `fielding_percentage` | Float64 | Share of total chances handled without an error; null without a chance. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#wpbl_team_stats-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The feed has no such season, team, player or game, or nobody on that leaderboard. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument the feed rejected (HTTP 400 or 422), such as a statistic it keeps no leaders of. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#wpbl_team_stats-example}

```python
wpbl_team_stats(team_id='9f08or2mffx81409', season_id='c9sgab9f9yx00z75')
```

## wpbl_line_score

A game's line score: runs by inning, and runs, hits, errors and runners left on base.

**Endpoint URL:** `GET https://stats.womensprobaseballleague.com/v1/games/{game_id}/boxscore`

**Valid URL:** [https://stats.womensprobaseballleague.com/v1/games/8alsgvzc90ypwphl/boxscore](https://stats.womensprobaseballleague.com/v1/games/8alsgvzc90ypwphl/boxscore)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `game_id` | `game_id` |  | `Y` |  | Game id from ``wpbl_schedule()``. |

### Returns {#wpbl_line_score-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Game id, as in wpbl_schedule(). |
| `team_id` | String | Team id, as in wpbl_teams(); another one in the playoffs. |
| `team` | String | Full name of the team. |
| `is_home` | Boolean | Whether this is the home team. |
| `record` | String | Team's record as the feed gives it with the game, wins then losses. |
| `runs_by_inning` | List | Runs in each inning, in order; null for a half that was not played. |
| `runs` | Int64 | Runs in the game. |
| `hits` | Int64 | Hits in the game. |
| `errors` | Int64 | Errors in the game. |
| `left_on_base` | Int64 | Runners left on base. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#wpbl_line_score-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The feed has no such season, team, player or game, or nobody on that leaderboard. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument the feed rejected (HTTP 400 or 422), such as a statistic it keeps no leaders of. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#wpbl_line_score-example}

```python
wpbl_line_score(game_id='8alsgvzc90ypwphl')
```

## wpbl_batting

A game's batting lines, one row per player who had a place in the order.

**Endpoint URL:** `GET https://stats.womensprobaseballleague.com/v1/games/{game_id}/boxscore`

**Valid URL:** [https://stats.womensprobaseballleague.com/v1/games/8alsgvzc90ypwphl/boxscore](https://stats.womensprobaseballleague.com/v1/games/8alsgvzc90ypwphl/boxscore)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `game_id` | `game_id` |  | `Y` |  | Game id from ``wpbl_schedule()``. |

### Returns {#wpbl_batting-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Game id, as in wpbl_schedule(). |
| `team_id` | String | Team id, as in wpbl_teams(); another one in the playoffs. |
| `team` | String | Full name of the team. |
| `is_home` | Boolean | Whether this is the home team. |
| `player_id` | String | Player id, as in wpbl_roster(); another one in the playoffs. |
| `player` | String | Full name of the player. |
| `uniform` | String | Uniform number, as text. |
| `position` | String | Position played, such as ss or p; several joined by a slash in the order played. |
| `is_starter` | Boolean | Whether the player started the game. |
| `batting_order` | Int64 | Place in the batting order, 1 to 9; a substitute has the place of the player replaced. |
| `bats` | String | Batting hand: L, R or S for both. |
| `plate_appearances` | Int64 | Plate appearances: at-bats, walks, hit by pitch and sacrifices added up. |
| `at_bats` | Int64 | Official at-bats. |
| `runs` | Int64 | Runs scored by the player or team. |
| `hits` | Int64 | Hits of any kind. |
| `doubles` | Int64 | Hits good for two bases. |
| `triples` | Int64 | Hits good for three bases. |
| `home_runs` | Int64 | Home runs hit at bat. |
| `total_bases` | Int64 | Total bases: one for a single up to four for a home run. |
| `rbi` | Int64 | Runs batted in. |
| `walks` | Int64 | Walks drawn, intentional ones included. |
| `intentional_walks` | Int64 | Intentional walks drawn. |
| `strikeouts` | Int64 | Times struck out batting. |
| `strikeouts_looking` | Int64 | Strikeouts on a called third strike. |
| `hit_by_pitch` | Int64 | Times hit by a pitch. |
| `sacrifice_hits` | Int64 | Sacrifice bunts. |
| `sacrifice_flies` | Int64 | Sacrifice flies hit. |
| `stolen_bases` | Int64 | Bases stolen as a runner. |
| `caught_stealing` | Int64 | Times caught stealing. |
| `picked_off` | Int64 | Times picked off base. |
| `hit_into_double_plays` | Int64 | Double plays hit into. |
| `grounded_into_double_plays` | Int64 | Double plays grounded into. |
| `ground_outs` | Int64 | Ground outs made at bat. |
| `fly_outs` | Int64 | Fly outs made at bat. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#wpbl_batting-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The feed has no such season, team, player or game, or nobody on that leaderboard. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument the feed rejected (HTTP 400 or 422), such as a statistic it keeps no leaders of. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#wpbl_batting-example}

```python
wpbl_batting(game_id='8alsgvzc90ypwphl')
```

## wpbl_pitching

A game's pitching lines, one row per pitcher.

**Endpoint URL:** `GET https://stats.womensprobaseballleague.com/v1/games/{game_id}/boxscore`

**Valid URL:** [https://stats.womensprobaseballleague.com/v1/games/8alsgvzc90ypwphl/boxscore](https://stats.womensprobaseballleague.com/v1/games/8alsgvzc90ypwphl/boxscore)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `game_id` | `game_id` |  | `Y` |  | Game id from ``wpbl_schedule()``. |

### Returns {#wpbl_pitching-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Game id, as in wpbl_schedule(). |
| `team_id` | String | Team id, as in wpbl_teams(); another one in the playoffs. |
| `team` | String | Full name of the team. |
| `is_home` | Boolean | Whether this is the home team. |
| `player_id` | String | Player id, as in wpbl_roster(); another one in the playoffs. |
| `player` | String | Full name of the player. |
| `uniform` | String | Uniform number, as text. |
| `position` | String | Position played, such as ss or p; several joined by a slash in the order played. |
| `is_starter` | Boolean | Whether the player started the game. |
| `throws` | String | Throwing hand: L or R. |
| `decision` | String | Decision credited: W, L or S; null without one. |
| `innings_pitched` | String | Innings pitched as text: 4.2 is four innings and two outs. |
| `outs_pitched` | Int64 | Outs recorded while pitching. |
| `batters_faced` | Int64 | Batters faced by the pitcher or staff. |
| `at_bats` | Int64 | Official at-bats against the pitcher. |
| `hits` | Int64 | Hits allowed by the pitcher or staff. |
| `runs` | Int64 | Runs allowed, earned or not. |
| `earned_runs` | Int64 | Earned runs allowed. |
| `walks` | Int64 | Walks allowed, intentional ones included. |
| `intentional_walks` | Int64 | Intentional walks given. |
| `strikeouts` | Int64 | Batters struck out. |
| `strikeouts_looking` | Int64 | Strikeouts on a called third strike. |
| `home_runs` | Int64 | Home runs allowed. |
| `doubles` | Int64 | Doubles allowed. |
| `triples` | Int64 | Triples allowed. |
| `hit_batters` | Int64 | Batters hit by a pitch. |
| `wild_pitches` | Int64 | Wild pitches thrown. |
| `balks` | Int64 | Balks committed. |
| `sacrifice_hits` | Int64 | Sacrifice bunts allowed. |
| `sacrifice_flies` | Int64 | Sacrifice flies allowed. |
| `pickoffs` | Int64 | Runners picked off. |
| `ground_outs` | Int64 | Outs on the ground. |
| `fly_outs` | Int64 | Outs in the air. |
| `pitches` | Int64 | Pitches thrown. |
| `strikes` | Int64 | Strikes thrown, balls put in play included. |
| `is_complete_game` | Boolean | Whether the pitcher pitched the whole game. |
| `is_shutout` | Boolean | Whether the pitcher is credited with a shutout. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#wpbl_pitching-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The feed has no such season, team, player or game, or nobody on that leaderboard. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument the feed rejected (HTTP 400 or 422), such as a statistic it keeps no leaders of. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#wpbl_pitching-example}

```python
wpbl_pitching(game_id='8alsgvzc90ypwphl')
```

## wpbl_fielding

A game's fielding lines, one row per player who played.

**Endpoint URL:** `GET https://stats.womensprobaseballleague.com/v1/games/{game_id}/boxscore`

**Valid URL:** [https://stats.womensprobaseballleague.com/v1/games/8alsgvzc90ypwphl/boxscore](https://stats.womensprobaseballleague.com/v1/games/8alsgvzc90ypwphl/boxscore)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `game_id` | `game_id` |  | `Y` |  | Game id from ``wpbl_schedule()``. |

### Returns {#wpbl_fielding-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Game id, as in wpbl_schedule(). |
| `team_id` | String | Team id, as in wpbl_teams(); another one in the playoffs. |
| `team` | String | Full name of the team. |
| `is_home` | Boolean | Whether this is the home team. |
| `player_id` | String | Player id, as in wpbl_roster(); another one in the playoffs. |
| `player` | String | Full name of the player. |
| `uniform` | String | Uniform number, as text. |
| `position` | String | Position played, such as ss or p; several joined by a slash in the order played. |
| `is_starter` | Boolean | Whether the player started the game. |
| `putouts` | Int64 | Putouts made in the field. |
| `assists` | Int64 | Assists on outs. |
| `errors` | Int64 | Fielding errors made. |
| `double_plays` | Int64 | Double plays taken part in. |
| `stolen_bases_allowed` | Int64 | Bases stolen against the player as pitcher or catcher. |
| `caught_stealing` | Int64 | Runners caught stealing with the player as pitcher or catcher. |
| `passed_balls` | Int64 | Passed balls by the catcher. |
| `catcher_interference` | Int64 | Times called for catcher's interference. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#wpbl_fielding-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The feed has no such season, team, player or game, or nobody on that leaderboard. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument the feed rejected (HTTP 400 or 422), such as a statistic it keeps no leaders of. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#wpbl_fielding-example}

```python
wpbl_fielding(game_id='8alsgvzc90ypwphl')
```

## wpbl_play_by_play

A game's plays in order: situation, batter, pitcher, result, runs and pitch sequence.

**Endpoint URL:** `GET https://stats.womensprobaseballleague.com/v1/games/{game_id}/boxscore`

**Valid URL:** [https://stats.womensprobaseballleague.com/v1/games/8alsgvzc90ypwphl/boxscore](https://stats.womensprobaseballleague.com/v1/games/8alsgvzc90ypwphl/boxscore)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `game_id` | `game_id` |  | `Y` |  | Game id from ``wpbl_schedule()``. |

### Returns {#wpbl_play_by_play-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Game id, as in wpbl_schedule(). |
| `play` | Int64 | Number of the play within the game, from 1. |
| `inning` | Int64 | Inning of the play, from 1. |
| `half` | String | Half of the inning: top or bottom. |
| `batting_team_id` | String | Team id of the side at bat. |
| `batting_team` | String | Full name of the side at bat. |
| `outs` | Int64 | Outs before the play. |
| `runner_on_first` | String | Name of the runner on first before the play. |
| `runner_on_second` | String | Name of the runner on second before the play. |
| `runner_on_third` | String | Name of the runner on third before the play. |
| `batter_id` | String | Player id of the batter; null where the feed names nobody. |
| `batter` | String | Full name of the batter. |
| `pitcher_id` | String | Player id of the pitcher. |
| `pitcher` | String | Full name of the pitcher. |
| `event_type` | String | Result of the play, such as single or groundout; read from the text where the feed says unknown. |
| `is_hit` | Boolean | Whether the play is a hit. |
| `is_scoring_play` | Boolean | Whether a run scored on the play. |
| `runs_scored` | Int64 | Runs scored on the play, the batter of a home run included. |
| `balls` | Int64 | Balls on the batter once the play is over: 4 after a walk. |
| `strikes` | Int64 | Strikes on the batter once the play is over: 3 after a strikeout. |
| `pitches` | Int64 | Pitches thrown during the play. |
| `pitch_sequence` | String | Codes of the pitches in order; wpbl_pitches() has one row for each. |
| `description` | String | Text of the play as the scorer wrote it. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#wpbl_play_by_play-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The feed has no such season, team, player or game, or nobody on that leaderboard. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument the feed rejected (HTTP 400 or 422), such as a statistic it keeps no leaders of. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#wpbl_play_by_play-example}

```python
wpbl_play_by_play(game_id='8alsgvzc90ypwphl')
```

## wpbl_pitches

A game's pitches in order, with the count each was thrown at.

**Endpoint URL:** `GET https://stats.womensprobaseballleague.com/v1/games/{game_id}/boxscore`

**Valid URL:** [https://stats.womensprobaseballleague.com/v1/games/8alsgvzc90ypwphl/boxscore](https://stats.womensprobaseballleague.com/v1/games/8alsgvzc90ypwphl/boxscore)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `game_id` | `game_id` |  | `Y` |  | Game id from ``wpbl_schedule()``. |

### Returns {#wpbl_pitches-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Game id, as in wpbl_schedule(). |
| `play` | Int64 | Number of the play within the game, from 1. |
| `inning` | Int64 | Inning of the play, from 1. |
| `half` | String | Half of the inning: top or bottom. |
| `batting_team_id` | String | Team id of the side at bat. |
| `outs` | Int64 | Outs before the play. |
| `batter_id` | String | Player id of the batter; null where the feed names nobody. |
| `batter` | String | Full name of the batter. |
| `pitcher_id` | String | Player id of the pitcher. |
| `pitcher` | String | Full name of the pitcher. |
| `pitch_number` | Int64 | Number of the pitch within the play, from 1. |
| `balls` | Int64 | Balls before the pitch. |
| `strikes` | Int64 | Strikes before the pitch. |
| `pitch_code` | String | Code of the pitch: B, K, S, F, P or H. |
| `pitch_result` | String | What the code means: ball, called_strike, swinging_strike, foul, in_play or hit_by_pitch. |
| `is_strike` | Boolean | Whether the pitch counts as a strike, a ball put in play included. |
| `is_last_pitch` | Boolean | Whether the pitch ended the play. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#wpbl_pitches-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The feed has no such season, team, player or game, or nobody on that leaderboard. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An argument the feed rejected (HTTP 400 or 422), such as a statistic it keeps no leaders of. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#wpbl_pitches-example}

```python
wpbl_pitches(game_id='8alsgvzc90ypwphl')
```
