---
title: KLS (Serbia) — KLS statistics site (kss-live.com, Serbia)
sidebar_label: KLS statistics site (kss-live.com, Serbia)
description: "KLS (Serbia) — KLS statistics site (kss-live.com, Serbia) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 10
toc_max_heading_level: 2
---
# KLS (Serbia) — KLS statistics site (kss-live.com, Serbia)

`sportsdataverse.basketball.kls` — 10 endpoints.

> **Note:** Unofficial and unsupported: these are the pages kss-live.com serves to the league's own site, kls.rs. The robots.txt of kss-live.com asks automated clients to stay out. `kls_runtime` spaces requests at least 1 s apart. Payloads are not redistributed as release assets.

> **Note:** `game_id` is unique over all seasons. `team_id` and `player_id` are not: the site numbers teams and players anew in each season and in each phase, so join them on `season` and `phase` too. Only names carry a player or a team from one season or phase to the next, and team names change with their sponsors.

> **Note:** A team's or a player's page has the name but not the id asked for, so `kls_team_games`, `kls_player_season_stats` and `kls_player_games` cannot check that it is the right one: compare the name.

> **Note:** Seasons 2024 (2023-24) on. Five or six clubs a season, Partizan among them, are in the playoffs only.

> **Note:** The site has no list of the playoff games: `kls_schedule` opens their box score pages one after the other, so a whole season takes two requests plus one a playoff game (12 to 15 so far) plus two. The site gives no date for them.

> **Note:** The plays have no clock, only the minute of the game each play falls in. There are no shot coordinates, only the number of the court zone.

> **Note:** `kls_pbp` takes two requests, because only the box score has the players' ids. Fetch it once with `return_parsed=False` and hand the record to the parsers of kls_game, kls_periods, kls_box_players, kls_box_teams and kls_pbp. In the same way one team page feeds kls_team_games and kls_player_season_stats.

> **Note:** The site shows no 2026 (2025-26) table: that address holds the next season's teams, so `kls_standings` raises `AssetFetchError` (seen on 2026-12-26).

**See also** (this API family):

- [Košarkaška liga Srbije](https://kls.rs) — the league's own site
- [hoopR](https://hoopR.sportsdataverse.org) — SportsDataverse men's basketball (R)

## kls_schedule

Every game of a season, played or not: regular season and playoffs.

**Endpoint URL:** `GET https://kss-live.com/{season}/rezultati.php`

**Valid URL:** [https://kss-live.com/2026/rezultati.php](https://kss-live.com/2026/rezultati.php)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season END year (2026 = 2025-26). The first season on the site is 2024. |

### Returns {#kls_schedule-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | END year, phase and the site's game number, e.g. 2026-2-10; unique over all seasons. |
| `season` | Int64 | Season END year (2026 = 2025-26). |
| `phase` | Int64 | 1 for the regular season, 2 for the playoffs. |
| `game_number` | Int64 | The site's number of the game; it starts at 1 in each season and phase. |
| `round` | Int64 | Round (kolo) of the regular season; null in the playoffs. |
| `game_date` | Date | Local (Serbian) calendar date of the game; null for a postponed game without a new date, and in the playoffs, for which the site gives none. |
| `tipoff_local` | Datetime | Scheduled start in Serbian local time, without a time zone; null while the site gives no hour, and in the playoffs. |
| `is_postponed` | Boolean | Whether the calendar shows the game as postponed (odloženo), without a new date; null in the playoffs, which have no calendar. |
| `home_team_id` | Int64 | The site's id of the home team, numbered anew in each season and phase, so join on season and phase too. |
| `home_team` | String | Home team name as the site writes it, in capitals and with the sponsor. |
| `away_team_id` | Int64 | The site's id of the away team, numbered anew in each season and phase, so join on season and phase too. |
| `away_team` | String | Away team name as the site writes it, in capitals and with the sponsor. |
| `home_score` | Int64 | Points of the home team; null until the game is played. While a regular-season game is played it may be the running score. |
| `away_score` | Int64 | Points of the away team; null until the game is played. While a regular-season game is played it may be the running score. |

**`return_parsed=False`** — the raw record (`dict`): `{'rows': <rows, or a page's parts>, '_request': {...}}`.

### Raises {#kls_schedule-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (HTTP 404, a game the season does not have, a game that has not been played). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed, the page is not the one asked for, or the game has not ended. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. A season, phase or id that is not one, or a request the site rejects (HTTP 400 or 422). |
| `TypeError` | A query in `params`, or an unsupported keyword argument. |

### Example {#kls_schedule-example}

```python
kls_schedule(season=2026)
```

## kls_game

One game: teams, final score, attendance and officials.

**Endpoint URL:** `GET https://kss-live.com/{game_id}/box.php`

**Valid URL:** [https://kss-live.com/2026-2-10/box.php](https://kss-live.com/2026-2-10/box.php)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `game_id` | `game_id` |  | `Y` |  | ``game_id`` of ``kls_schedule``: END year, phase and game number, e.g. ``2026-2-10``. |

### Returns {#kls_game-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | END year, phase and the site's game number, e.g. 2026-2-10; unique over all seasons. |
| `season` | Int64 | Season END year (2026 = 2025-26). |
| `phase` | Int64 | 1 for the regular season, 2 for the playoffs. |
| `game_number` | Int64 | The site's number of the game; it starts at 1 in each season and phase. |
| `home_team_id` | Int64 | The site's id of the home team, numbered anew in each season and phase, so join on season and phase too. |
| `home_team` | String | Home team name as the site writes it, in capitals and with the sponsor. |
| `away_team_id` | Int64 | The site's id of the away team, numbered anew in each season and phase, so join on season and phase too. |
| `away_team` | String | Away team name as the site writes it, in capitals and with the sponsor. |
| `home_score` | Int64 | Points of the home team. |
| `away_score` | Int64 | Points of the away team. |
| `status` | String | final, or awarded for a result without a played game (such a game has no box score and no plays). |
| `attendance` | Int64 | Number of spectators; 0 when the site has none. |
| `officials` | String | The referees, last name first, joined with a semicolon. |
| `delegate` | String | The league's delegate (commissioner) at the game, last name first. |

**`return_parsed=False`** — the raw record (`dict`): `{'rows': <rows, or a page's parts>, '_request': {...}}`.

### Raises {#kls_game-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (HTTP 404, a game the season does not have, a game that has not been played). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed, the page is not the one asked for, or the game has not ended. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. A season, phase or id that is not one, or a request the site rejects (HTTP 400 or 422). |
| `TypeError` | A query in `params`, or an unsupported keyword argument. |

### Example {#kls_game-example}

```python
kls_game(game_id='2026-2-10')
```

## kls_periods

Points by period of one game.

**Endpoint URL:** `GET https://kss-live.com/{game_id}/box.php`

**Valid URL:** [https://kss-live.com/2026-2-10/box.php](https://kss-live.com/2026-2-10/box.php)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `game_id` | `game_id` |  | `Y` |  | ``game_id`` of ``kls_schedule``: END year, phase and game number, e.g. ``2026-2-10``. |

### Returns {#kls_periods-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | END year, phase and the site's game number, e.g. 2026-2-10; unique over all seasons. |
| `season` | Int64 | Season END year (2026 = 2025-26). |
| `phase` | Int64 | 1 for the regular season, 2 for the playoffs. |
| `period` | Int64 | Period number: 1 to 4 for quarters, 5 for overtime (the site has one column for it). |
| `home_team_id` | Int64 | The site's id of the home team, numbered anew in each season and phase, so join on season and phase too. |
| `away_team_id` | Int64 | The site's id of the away team, numbered anew in each season and phase, so join on season and phase too. |
| `home_score` | Int64 | Points the home team scored in the period. |
| `away_score` | Int64 | Points the away team scored in the period. |

**`return_parsed=False`** — the raw record (`dict`): `{'rows': <rows, or a page's parts>, '_request': {...}}`.

### Raises {#kls_periods-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (HTTP 404, a game the season does not have, a game that has not been played). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed, the page is not the one asked for, or the game has not ended. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. A season, phase or id that is not one, or a request the site rejects (HTTP 400 or 422). |
| `TypeError` | A query in `params`, or an unsupported keyword argument. |

### Example {#kls_periods-example}

```python
kls_periods(game_id='2026-2-10')
```

## kls_box_players

Box score of one game by player.

**Endpoint URL:** `GET https://kss-live.com/{game_id}/box.php`

**Valid URL:** [https://kss-live.com/2026-2-10/box.php](https://kss-live.com/2026-2-10/box.php)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `game_id` | `game_id` |  | `Y` |  | ``game_id`` of ``kls_schedule``: END year, phase and game number, e.g. ``2026-2-10``. |

### Returns {#kls_box_players-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | END year, phase and the site's game number, e.g. 2026-2-10; unique over all seasons. |
| `season` | Int64 | Season END year (2026 = 2025-26). |
| `phase` | Int64 | 1 for the regular season, 2 for the playoffs. |
| `team_id` | Int64 | The site's id of the team, numbered anew in each season and phase, so join on season and phase too. |
| `team` | String | Team name as the site writes it, in capitals and with the sponsor. |
| `is_home` | Boolean | Whether the row's team is the home team; null on rows that belong to neither team. |
| `player_id` | Int64 | The site's id of the player, numbered anew in each season and phase, so join on season and phase too. |
| `player_name` | String | Player's name as the site writes it, last name first. |
| `jersey_number` | String | Shirt number as text. |
| `is_starter` | Boolean | Whether the player was in the starting five. |
| `minutes` | Int64 | Minutes played, whole; five players' minutes added up for a team. |
| `points` | Int64 | Points scored by the player in the game. |
| `fg2_made` | Int64 | Two-point field goals made. |
| `fg2_attempted` | Int64 | Two-point field goals attempted. |
| `fg3_made` | Int64 | Three-point field goals made. |
| `fg3_attempted` | Int64 | Three-point field goals attempted. |
| `ft_made` | Int64 | Free throws made. |
| `ft_attempted` | Int64 | Free throws attempted. |
| `offensive_rebounds` | Int64 | Offensive rebounds by players; team rebounds are in the plays only. |
| `defensive_rebounds` | Int64 | Defensive rebounds by players; team rebounds are in the plays only. |
| `assists` | Int64 | Assists credited to the player in the game. |
| `steals` | Int64 | Steals credited to the player in the game. |
| `turnovers` | Int64 | Turnovers committed by the player in the game. |
| `blocks` | Int64 | Opponents' shots blocked by the player in the game. |
| `shots_blocked_against` | Int64 | Own shots blocked by the opponent. |
| `fouls` | Int64 | Fouls committed, a player's technical fouls included. |
| `fouls_drawn` | Int64 | Opponents' fouls committed on the player in the game. |
| `efficiency` | Int64 | The site's efficiency index (Ind.). |

**`return_parsed=False`** — the raw record (`dict`): `{'rows': <rows, or a page's parts>, '_request': {...}}`.

### Raises {#kls_box_players-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (HTTP 404, a game the season does not have, a game that has not been played). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed, the page is not the one asked for, or the game has not ended. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. A season, phase or id that is not one, or a request the site rejects (HTTP 400 or 422). |
| `TypeError` | A query in `params`, or an unsupported keyword argument. |

### Example {#kls_box_players-example}

```python
kls_box_players(game_id='2026-2-10')
```

## kls_box_teams

Box score of one game by team.

**Endpoint URL:** `GET https://kss-live.com/{game_id}/box.php`

**Valid URL:** [https://kss-live.com/2026-2-10/box.php](https://kss-live.com/2026-2-10/box.php)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `game_id` | `game_id` |  | `Y` |  | ``game_id`` of ``kls_schedule``: END year, phase and game number, e.g. ``2026-2-10``. |

### Returns {#kls_box_teams-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | END year, phase and the site's game number, e.g. 2026-2-10; unique over all seasons. |
| `season` | Int64 | Season END year (2026 = 2025-26). |
| `phase` | Int64 | 1 for the regular season, 2 for the playoffs. |
| `team_id` | Int64 | The site's id of the team, numbered anew in each season and phase, so join on season and phase too. |
| `team` | String | Team name as the site writes it, in capitals and with the sponsor. |
| `is_home` | Boolean | Whether the row's team is the home team; null on rows that belong to neither team. |
| `minutes` | Int64 | Minutes played, whole; five players' minutes added up for a team. |
| `points` | Int64 | Points scored by the team in the game. |
| `fg2_made` | Int64 | Two-point field goals made. |
| `fg2_attempted` | Int64 | Two-point field goals attempted. |
| `fg3_made` | Int64 | Three-point field goals made. |
| `fg3_attempted` | Int64 | Three-point field goals attempted. |
| `ft_made` | Int64 | Free throws made. |
| `ft_attempted` | Int64 | Free throws attempted. |
| `offensive_rebounds` | Int64 | Offensive rebounds by players; team rebounds are in the plays only. |
| `defensive_rebounds` | Int64 | Defensive rebounds by players; team rebounds are in the plays only. |
| `assists` | Int64 | Assists credited to the team in the game. |
| `steals` | Int64 | Steals credited to the team in the game. |
| `turnovers` | Int64 | Turnovers committed by the team in the game. |
| `blocks` | Int64 | Opponents' shots blocked by the team in the game. |
| `shots_blocked_against` | Int64 | Own shots blocked by the opponent. |
| `fouls` | Int64 | Fouls committed, a player's technical fouls included. |
| `fouls_drawn` | Int64 | Opponents' fouls committed on the team's players in the game. |
| `efficiency` | Int64 | The site's efficiency index (Ind.). |

**`return_parsed=False`** — the raw record (`dict`): `{'rows': <rows, or a page's parts>, '_request': {...}}`.

### Raises {#kls_box_teams-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (HTTP 404, a game the season does not have, a game that has not been played). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed, the page is not the one asked for, or the game has not ended. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. A season, phase or id that is not one, or a request the site rejects (HTTP 400 or 422). |
| `TypeError` | A query in `params`, or an unsupported keyword argument. |

### Example {#kls_box_teams-example}

```python
kls_box_teams(game_id='2026-2-10')
```

## kls_pbp

Play-by-play of one game, with players and the court zone of each shot.

**Endpoint URL:** `GET https://kss-live.com/{game_id}/play_by_play.php`

**Valid URL:** [https://kss-live.com/2026-2-10/play_by_play.php](https://kss-live.com/2026-2-10/play_by_play.php)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `game_id` | `game_id` |  | `Y` |  | ``game_id`` of ``kls_schedule``: END year, phase and game number, e.g. ``2026-2-10``. |

### Returns {#kls_pbp-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | END year, phase and the site's game number, e.g. 2026-2-10; unique over all seasons. |
| `season` | Int64 | Season END year (2026 = 2025-26). |
| `phase` | Int64 | 1 for the regular season, 2 for the playoffs. |
| `event_index` | Int64 | Position of the play in the game, from 1, oldest first. |
| `period` | Int64 | Period number: 1 to 4 for quarters, 5 on for overtimes. |
| `minute` | Int64 | Minute of the game the play falls in, from 1 (41 to 45 is the first overtime). 0 for the starters. A substitution in a break has the last minute played. Null on the rows that start or end a period or the game. |
| `team_id` | Int64 | The site's id of the team, numbered anew in each season and phase, so join on season and phase too. |
| `team` | String | Team name as the site writes it, in capitals and with the sponsor. |
| `is_home` | Boolean | Whether the row's team is the home team; null on rows that belong to neither team. |
| `event_type` | String | Kind of play: field_goal_made, field_goal_missed, free_throw_made, free_throw_missed, offensive_rebound, defensive_rebound, assist, steal, turnover, block, foul, technical_foul, bench_technical_foul, substitution, timeout, starter, game_start, period_end or game_end. |
| `description` | String | The site's own words, in Serbian. |
| `player_id` | Int64 | The site's id of the player, numbered anew in each season and phase, so join on season and phase too. Null on team rows. |
| `player_name` | String | Player's name as the site writes it, last name first. |
| `jersey_number` | String | Shirt number as text. |
| `other_player_id` | Int64 | The second player's id: who was fouled, whose shot was blocked, or who left the court; numbered anew in each season and phase, so join on season and phase too. |
| `other_player_name` | String | The second player's name, last name first. |
| `other_jersey_number` | String | The second player's shirt number as text. |
| `shot_value` | Int64 | Points the attempt is worth: 1, 2 or 3; null on rows that are no attempt. |
| `shot_made` | Boolean | Whether the attempt went in; null on rows that are no attempt. |
| `shot_zone` | Int64 | The site's number (1 to 6) of the court zone a field goal was tried from. The site has no key to the numbers; about 85% of the two-pointers in 30 games are from 5, and no three-pointer is. In a 2023-24 game all two-pointers are from 5 and all but one of the threes from 1, which looks like a default. |
| `points` | Int64 | Points the play scored: 0 for a miss, null on rows that are no attempt. |
| `turnover_type` | String | The site's Serbian word for the turnover, e.g. koraci (traveling) or loše dodavanje (bad pass). |
| `home_score` | Int64 | Home score after the play; null on the rows that start or end a period or the game. |
| `away_score` | Int64 | Away score after the play; null on the rows that start or end a period or the game. |

**`return_parsed=False`** — the raw record (`dict`): `{'rows': <rows, or a page's parts>, '_request': {...}}`.

### Raises {#kls_pbp-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (HTTP 404, a game the season does not have, a game that has not been played). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed, the page is not the one asked for, or the game has not ended. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. A season, phase or id that is not one, or a request the site rejects (HTTP 400 or 422). |
| `TypeError` | A query in `params`, or an unsupported keyword argument. |

### Example {#kls_pbp-example}

```python
kls_pbp(game_id='2026-2-10')
```

## kls_standings

The regular season's table.

**Endpoint URL:** `GET https://kss-live.com/{season}/tabela.php`

**Valid URL:** [https://kss-live.com/2027/tabela.php](https://kss-live.com/2027/tabela.php)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season END year (2026 = 2025-26). The first season on the site is 2024. |

### Returns {#kls_standings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season END year (2026 = 2025-26). |
| `position` | Int64 | Place in the table. |
| `team_id` | Int64 | The site's id of the team, numbered anew in each season and phase, so join on season and phase too. |
| `team` | String | Team name as the site writes it, in capitals and with the sponsor. |
| `games` | Int64 | Games the team has played in this table. |
| `wins` | Int64 | Games the team has won in this table. |
| `losses` | Int64 | Games the team has lost in this table. |
| `points_for` | Int64 | Points the team has scored in all games of this table. |
| `points_against` | Int64 | Points allowed. |
| `points` | Int64 | Table points: two for a win, one for a loss. |

**`return_parsed=False`** — the raw record (`dict`): `{'rows': <rows, or a page's parts>, '_request': {...}}`.

### Raises {#kls_standings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (HTTP 404, a game the season does not have, a game that has not been played). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed, the page is not the one asked for, or the game has not ended. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. A season, phase or id that is not one, or a request the site rejects (HTTP 400 or 422). |
| `TypeError` | A query in `params`, or an unsupported keyword argument. |

### Example {#kls_standings-example}

```python
kls_standings(season=2027)
```

## kls_team_games

One team's totals in each game of a season's phase.

**Endpoint URL:** `GET https://kss-live.com/{season}/{phase}/{team_id}/tim_podaci.php`

**Valid URL:** [https://kss-live.com/2026/2/5/tim_podaci.php](https://kss-live.com/2026/2/5/tim_podaci.php)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season END year (2026 = 2025-26). The first season on the site is 2024. |
| `phase` | `phase` |  | `Y` |  | ``1`` for the regular season, ``2`` for the playoffs. One of: 1, 2. |
| `team_id` | `team_id` |  | `Y` |  | The team's id in that season and phase. |

### Returns {#kls_team_games-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | END year, phase and the site's game number, e.g. 2026-2-10; unique over all seasons. |
| `season` | Int64 | Season END year (2026 = 2025-26). |
| `phase` | Int64 | 1 for the regular season, 2 for the playoffs. |
| `matchup` | String | The two teams' three-letter codes, home team first, e.g. PAR-SLO. |
| `team_id` | Int64 | The site's id of the team, numbered anew in each season and phase, so join on season and phase too. |
| `team` | String | Team name as the site writes it, in capitals and with the sponsor. |
| `points` | Int64 | Points scored by the team in the game. |
| `fg2_made` | Int64 | Two-point field goals made. |
| `fg2_attempted` | Int64 | Two-point field goals attempted. |
| `fg3_made` | Int64 | Three-point field goals made. |
| `fg3_attempted` | Int64 | Three-point field goals attempted. |
| `ft_made` | Int64 | Free throws made. |
| `ft_attempted` | Int64 | Free throws attempted. |
| `offensive_rebounds` | Int64 | Offensive rebounds by players; team rebounds are in the plays only. |
| `defensive_rebounds` | Int64 | Defensive rebounds by players; team rebounds are in the plays only. |
| `assists` | Int64 | Assists credited to the team in the game. |
| `steals` | Int64 | Steals credited to the team in the game. |
| `turnovers` | Int64 | Turnovers committed by the team in the game. |
| `blocks` | Int64 | Opponents' shots blocked by the team in the game. |
| `shots_blocked_against` | Int64 | Own shots blocked by the opponent. |
| `fouls` | Int64 | Fouls committed, a player's technical fouls included. |
| `fouls_drawn` | Int64 | Opponents' fouls committed on the team's players in the game. |
| `efficiency` | Int64 | The site's efficiency index (Ind.). |

**`return_parsed=False`** — the raw record (`dict`): `{'rows': <rows, or a page's parts>, '_request': {...}}`.

### Raises {#kls_team_games-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (HTTP 404, a game the season does not have, a game that has not been played). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed, the page is not the one asked for, or the game has not ended. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. A season, phase or id that is not one, or a request the site rejects (HTTP 400 or 422). |
| `TypeError` | A query in `params`, or an unsupported keyword argument. |

### Example {#kls_team_games-example}

```python
kls_team_games(phase=2, season=2026, team_id=5)
```

## kls_player_season_stats

Season totals of one team's players in a season's phase.

**Endpoint URL:** `GET https://kss-live.com/{season}/{phase}/{team_id}/tim_podaci.php`

**Valid URL:** [https://kss-live.com/2026/2/5/tim_podaci.php](https://kss-live.com/2026/2/5/tim_podaci.php)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season END year (2026 = 2025-26). The first season on the site is 2024. |
| `phase` | `phase` |  | `Y` |  | ``1`` for the regular season, ``2`` for the playoffs. One of: 1, 2. |
| `team_id` | `team_id` |  | `Y` |  | The team's id in that season and phase. |

### Returns {#kls_player_season_stats-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season END year (2026 = 2025-26). |
| `phase` | Int64 | 1 for the regular season, 2 for the playoffs. |
| `team_id` | Int64 | The site's id of the team, numbered anew in each season and phase, so join on season and phase too. |
| `team` | String | Team name as the site writes it, in capitals and with the sponsor. |
| `player_id` | Int64 | The site's id of the player, numbered anew in each season and phase, so join on season and phase too. |
| `player_name` | String | Player's name as the site writes it, last name first. |
| `games` | Int64 | Games played by the player over the season's phase. |
| `minutes` | Int64 | Minutes played, whole. |
| `points` | Int64 | Points scored by the player over the season's phase. |
| `fg2_made` | Int64 | Two-point field goals made. |
| `fg2_attempted` | Int64 | Two-point field goals attempted. |
| `fg3_made` | Int64 | Three-point field goals made. |
| `fg3_attempted` | Int64 | Three-point field goals attempted. |
| `ft_made` | Int64 | Free throws made. |
| `ft_attempted` | Int64 | Free throws attempted. |
| `offensive_rebounds` | Int64 | Offensive rebounds by players; team rebounds are in the plays only. |
| `defensive_rebounds` | Int64 | Defensive rebounds by players; team rebounds are in the plays only. |
| `assists` | Int64 | Assists credited to the player over the season's phase. |
| `steals` | Int64 | Steals credited to the player over the season's phase. |
| `turnovers` | Int64 | Turnovers committed by the player over the season's phase. |
| `blocks` | Int64 | Opponents' shots blocked by the player over the season's phase. |
| `shots_blocked_against` | Int64 | Own shots blocked by the opponent. |
| `fouls` | Int64 | Fouls committed, a player's technical fouls included. |
| `fouls_drawn` | Int64 | Opponents' fouls committed on the player over the season's phase. |
| `efficiency` | Int64 | The site's efficiency index (Ind.). |

**`return_parsed=False`** — the raw record (`dict`): `{'rows': <rows, or a page's parts>, '_request': {...}}`.

### Raises {#kls_player_season_stats-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (HTTP 404, a game the season does not have, a game that has not been played). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed, the page is not the one asked for, or the game has not ended. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. A season, phase or id that is not one, or a request the site rejects (HTTP 400 or 422). |
| `TypeError` | A query in `params`, or an unsupported keyword argument. |

### Example {#kls_player_season_stats-example}

```python
kls_player_season_stats(phase=2, season=2026, team_id=5)
```

## kls_player_games

One player's line in each game of a season's phase.

**Endpoint URL:** `GET https://kss-live.com/{season}/{phase}/{player_id}/igrac_stat.php`

**Valid URL:** [https://kss-live.com/2026/2/25/igrac_stat.php](https://kss-live.com/2026/2/25/igrac_stat.php)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season END year (2026 = 2025-26). The first season on the site is 2024. |
| `phase` | `phase` |  | `Y` |  | ``1`` for the regular season, ``2`` for the playoffs. One of: 1, 2. |
| `player_id` | `player_id` |  | `Y` |  | The player's id in that season and phase. |

### Returns {#kls_player_games-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | END year, phase and the site's game number, e.g. 2026-2-10; unique over all seasons. |
| `season` | Int64 | Season END year (2026 = 2025-26). |
| `phase` | Int64 | 1 for the regular season, 2 for the playoffs. |
| `matchup` | String | The two teams' three-letter codes, home team first, e.g. PAR-SLO. |
| `player_id` | Int64 | The site's id of the player, numbered anew in each season and phase, so join on season and phase too. |
| `player` | String | Player's name, last name first, with the team in brackets. |
| `minutes` | Int64 | Minutes played, whole. |
| `points` | Int64 | Points scored by the player in the game. |
| `fg2_made` | Int64 | Two-point field goals made. |
| `fg2_attempted` | Int64 | Two-point field goals attempted. |
| `fg3_made` | Int64 | Three-point field goals made. |
| `fg3_attempted` | Int64 | Three-point field goals attempted. |
| `ft_made` | Int64 | Free throws made. |
| `ft_attempted` | Int64 | Free throws attempted. |
| `offensive_rebounds` | Int64 | Offensive rebounds by players; team rebounds are in the plays only. |
| `defensive_rebounds` | Int64 | Defensive rebounds by players; team rebounds are in the plays only. |
| `assists` | Int64 | Assists credited to the player in the game. |
| `steals` | Int64 | Steals credited to the player in the game. |
| `turnovers` | Int64 | Turnovers committed by the player in the game. |
| `blocks` | Int64 | Opponents' shots blocked by the player in the game. |
| `shots_blocked_against` | Int64 | Own shots blocked by the opponent. |
| `fouls` | Int64 | Fouls committed, a player's technical fouls included. |
| `fouls_drawn` | Int64 | Opponents' fouls committed on the player in the game. |
| `efficiency` | Int64 | The site's efficiency index (Ind.). |

**`return_parsed=False`** — the raw record (`dict`): `{'rows': <rows, or a page's parts>, '_request': {...}}`.

### Raises {#kls_player_games-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (HTTP 404, a game the season does not have, a game that has not been played). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed, the page is not the one asked for, or the game has not ended. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. A season, phase or id that is not one, or a request the site rejects (HTTP 400 or 422). |
| `TypeError` | A query in `params`, or an unsupported keyword argument. |

### Example {#kls_player_games-example}

```python
kls_player_games(phase=2, player_id=25, season=2026)
```
