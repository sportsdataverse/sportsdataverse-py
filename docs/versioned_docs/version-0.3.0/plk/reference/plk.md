---
title: Polish Basketball League — PLK site (plk.pl, Poland)
sidebar_label: PLK site (plk.pl, Poland)
description: "Polish Basketball League — PLK site (plk.pl, Poland) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 10
toc_max_heading_level: 2
---
# Polish Basketball League — PLK site (plk.pl, Poland)

`sportsdataverse.basketball.plk` — 8 endpoints.

> **Note:** Unofficial and unsupported: these are the pages and the game route of the league's own site, plk.pl. The site has no robots.txt. `plk_runtime` spaces requests at least 1 s apart. Payloads are not redistributed as release assets.

> **Note:** Coverage by season (END year): schedules, box scores and players from 2004; play-by-play from 2006, with quarter and clock from 2011; shot positions from 2013. Shots of 2013 to 2017 games are missing for the fourth quarter, or for every overtime when there is one, because the site files each period's shots one period late.

> **Note:** The site's own play lists miss baskets in most games of 2006 and 2007 and in about one in twenty of 2008: there the points of plk_pbp add up to less than the final score. About one game in twenty is a few points off in 2011 and 2012 as well.

> **Note:** Before 2013 players can appear in the plays under another id than in the box score, without a name, or without an id. Team sums hold; sums by player can fall short.

> **Note:** One game body feeds plk_game, plk_box_players, plk_box_teams, plk_pbp and plk_shots: fetch it once with `return_parsed=False` and hand it to the five parsers.

> **Note:** Club and arena phone numbers, e-mail and street addresses and the teams' hotel are dropped from every body.

**See also** (this API family):

- [PLK](https://plk.pl) — the league site these wrappers read
- [hoopR](https://hoopR.sportsdataverse.org) — SportsDataverse men's basketball (R)

## plk_games

A season's schedule and results: every league, Polish Cup and Supercup game, playoffs included (2003-04 on).

**Endpoint URL:** `GET https://plk.pl/archiwum/{season}/terminarz`

**Valid URL:** [https://plk.pl/archiwum/2026/terminarz](https://plk.pl/archiwum/2026/terminarz)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Required. Season END year (2026 = 2025-26). The site lists 2004 (2003-04) on; an earlier year raises NoDataError. ``plk_runtime`` sends the site's own season id, so the example URL shows the year. |

### Returns {#plk_games-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | The site's game id, the key of every game wrapper. |
| `season` | Int64 | Season END year (2026 = 2025-26). |
| `competition_id` | Int64 | Competition: 2 = the league (PLK), 22 = Polish Cup, 29 = Supercup, 32 = All-Star Game. |
| `competition` | String | Competition name with its sponsor, in Polish. |
| `stage_id` | Int64 | The site's id of the phase, e.g. 1 = regular season. |
| `stage` | String | Phase in Polish: Runda Zasadnicza (regular season), Ćwierćfinały (quarterfinals), Finał (final) ... |
| `round` | String | Round within the phase in Polish, e.g. 11 kolejka (round 11) or 2 mecz (game 2 of a series). |
| `game_number` | String | The league's game number within the season, zero-padded. |
| `game_date` | Date | Local (Polish) calendar date of the game. |
| `tipoff_local` | Datetime | Scheduled start in Polish local time, without a time zone. |
| `tipoff_utc` | Datetime | Scheduled start in UTC. |
| `is_finished` | Boolean | Whether the site marks the game as finished. |
| `home_team_id` | Int64 | The site's team id of the home team. |
| `home_team` | String | Home team name of that season. |
| `away_team_id` | Int64 | The site's team id of the away team. |
| `away_team` | String | Away team name of that season. |
| `home_score` | Int64 | Final points of the home team. |
| `away_score` | Int64 | Final points of the away team. |
| `period_scores` | String | Points by period as home:away, joined with a semicolon; overtimes can be missing. |
| `slug` | String | Last part of the page's URL on plk.pl. |

**`return_parsed=False`** — the raw record (`dict`): `{'rows': <games, table rows, players or the game object>, '_request': {...}}`.

### Raises {#plk_games-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (HTTP 404, a season before 2003-04, a page that lists nothing). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (a page for another season, another game, a game that is not finished, an unreadable body). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. A season or game id that is not an integer. |
| `TypeError` | A query in `params`, or an unsupported keyword argument. |

### Example {#plk_games-example}

```python
plk_games(season=2026)
```

## plk_standings

A season's league table (2004-05 on).

**Endpoint URL:** `GET https://plk.pl/archiwum/{season}/tabele`

**Valid URL:** [https://plk.pl/archiwum/2026/tabele](https://plk.pl/archiwum/2026/tabele)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Required. Season END year (2026 = 2025-26). The site lists 2004 (2003-04) on; an earlier year raises NoDataError. ``plk_runtime`` sends the site's own season id, so the example URL shows the year. |

### Returns {#plk_standings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season END year (2026 = 2025-26). |
| `position` | Int64 | Place in the league table. |
| `team_id` | Int64 | The site's team id, stable across seasons and sponsor names; joins every plk table. |
| `team` | String | Team name of that season, sponsor included. |
| `games` | Int64 | Games the team has played in this table. |
| `points` | Int64 | League points: 2 for a win, 1 for a loss. |
| `wins` | Int64 | Games the team has won in this table. |
| `losses` | Int64 | Games the team has lost in this table. |
| `home_wins` | Int64 | Home games won. |
| `home_losses` | Int64 | Home games lost. |
| `away_wins` | Int64 | Away games won. |
| `away_losses` | Int64 | Away games lost. |
| `points_for` | Int64 | Points scored over the season. |
| `points_against` | Int64 | Points allowed over the season. |
| `points_for_average` | Float64 | Points scored per game. |
| `points_against_average` | Float64 | Points allowed per game. |
| `points_for_max` | Int64 | Most points scored in one game. |
| `points_against_max` | Int64 | Most points allowed in one game. |
| `points_ratio` | Float64 | Points scored divided by points allowed. |

**`return_parsed=False`** — the raw record (`dict`): `{'rows': <games, table rows, players or the game object>, '_request': {...}}`.

### Raises {#plk_standings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (HTTP 404, a season before 2003-04, a page that lists nothing). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (a page for another season, another game, a game that is not finished, an unreadable body). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. A season or game id that is not an integer. |
| `TypeError` | A query in `params`, or an unsupported keyword argument. |

### Example {#plk_standings-example}

```python
plk_standings(season=2026)
```

## plk_players

A season's players with club, birth date, height, nationality and positions (2003-04 on).

**Endpoint URL:** `GET https://plk.pl/archiwum/{season}/zawodnicy`

**Valid URL:** [https://plk.pl/archiwum/2026/zawodnicy](https://plk.pl/archiwum/2026/zawodnicy)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Required. Season END year (2026 = 2025-26). The site lists 2004 (2003-04) on; an earlier year raises NoDataError. ``plk_runtime`` sends the site's own season id, so the example URL shows the year. |

### Returns {#plk_players-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season END year (2026 = 2025-26). |
| `player_id` | Int64 | The site's player id, stable across seasons and clubs; joins plk_players. In plays it is null when the name fits no player of the game or more than one; before 2012-13 it can also differ from the box score's. |
| `first_name` | String | Player's first name. |
| `last_name` | String | Player's last name. |
| `player_name` | String | Player's first and last name; the initial and last name when the play names a player the game's roster does not list, null when it names nobody. |
| `birth_date` | Date | Player's date of birth, as the league publishes it. |
| `height_cm` | Int64 | Player's height in centimeters; null when the site has none. |
| `nationality` | String | Country of the player's passport for the league, in Polish. |
| `positions` | String | Playing positions in Polish, joined with a semicolon. |
| `team_id` | Int64 | The site's team id, stable across seasons and sponsor names; joins every plk table. |
| `team` | String | Team name of that season, sponsor included. |
| `has_left_league` | Boolean | Whether the player left the league during the season. |
| `slug` | String | Last part of the page's URL on plk.pl. |
| `photo_url` | String | URL of the player's photo. |

**`return_parsed=False`** — the raw record (`dict`): `{'rows': <games, table rows, players or the game object>, '_request': {...}}`.

### Raises {#plk_players-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (HTTP 404, a season before 2003-04, a page that lists nothing). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (a page for another season, another game, a game that is not finished, an unreadable body). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. A season or game id that is not an integer. |
| `TypeError` | A query in `params`, or an unsupported keyword argument. |

### Example {#plk_players-example}

```python
plk_players(season=2026)
```

## plk_game

One game's header: teams, score, attendance, arena, coaches and referees.

**Endpoint URL:** `GET https://plk.pl/api/webpage/game/{game_id}`

**Valid URL:** [https://plk.pl/api/webpage/game/200474](https://plk.pl/api/webpage/game/200474)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `game_id` | `game_id` |  | `Y` |  | Required. The site's game id (``game_id`` in plk_games), e.g. 200474. The game must be finished. |

### Returns {#plk_game-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | The site's game id, the key of every game wrapper. |
| `season` | Int64 | Season END year (2026 = 2025-26). |
| `competition_id` | Int64 | Competition: 2 = the league (PLK), 22 = Polish Cup, 29 = Supercup, 32 = All-Star Game. |
| `competition` | String | Competition name with its sponsor, in Polish. |
| `stage_id` | Int64 | The site's id of the phase, e.g. 1 = regular season. |
| `stage` | String | Phase in Polish: Runda Zasadnicza (regular season), Ćwierćfinały (quarterfinals), Finał (final) ... |
| `round` | String | Round within the phase in Polish, e.g. 11 kolejka (round 11) or 2 mecz (game 2 of a series). |
| `game_number` | String | The league's game number within the season, zero-padded. |
| `game_date` | Date | Local (Polish) calendar date of the game. |
| `tipoff_local` | Datetime | Scheduled start in Polish local time, without a time zone. |
| `tipoff_utc` | Datetime | Scheduled start in UTC. |
| `is_finished` | Boolean | Whether the site marks the game as finished. |
| `home_team_id` | Int64 | The site's team id of the home team. |
| `home_team` | String | Home team name of that season. |
| `away_team_id` | Int64 | The site's team id of the away team. |
| `away_team` | String | Away team name of that season. |
| `home_score` | Int64 | Final points of the home team. |
| `away_score` | Int64 | Final points of the away team. |
| `period_scores` | String | Points by period as home:away, joined with a semicolon; overtimes can be missing. |
| `slug` | String | Last part of the page's URL on plk.pl. |
| `attendance` | Int64 | Attendance; null when the site has 0 (unknown or closed doors). |
| `venue_id` | Int64 | The site's arena id. |
| `venue` | String | Name of the arena where the game is played. |
| `venue_city` | String | City of the arena. |
| `home_coaches` | String | Home team's coaches, head coach first, joined with a semicolon. |
| `away_coaches` | String | Away team's coaches, head coach first, joined with a semicolon. |
| `referees` | String | Names of the referees, joined with a semicolon. |

**`return_parsed=False`** — the raw record (`dict`): `{'rows': <games, table rows, players or the game object>, '_request': {...}}`.

### Raises {#plk_game-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (HTTP 404, a season before 2003-04, a page that lists nothing). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (a page for another season, another game, a game that is not finished, an unreadable body). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. A season or game id that is not an integer. |
| `TypeError` | A query in `params`, or an unsupported keyword argument. |

### Example {#plk_game-example}

```python
plk_game(game_id=200474)
```

## plk_box_players

One game's player box score (2003-04 on).

**Endpoint URL:** `GET https://plk.pl/api/webpage/game/{game_id}`

**Valid URL:** [https://plk.pl/api/webpage/game/200474](https://plk.pl/api/webpage/game/200474)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `game_id` | `game_id` |  | `Y` |  | Required. The site's game id (``game_id`` in plk_games), e.g. 200474. The game must be finished. |

### Returns {#plk_box_players-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | The site's game id, the key of every game wrapper. |
| `season` | Int64 | Season END year (2026 = 2025-26). |
| `team_id` | Int64 | The site's team id, stable across seasons and sponsor names; joins every plk table. |
| `team` | String | Team name of that season, sponsor included. |
| `is_home` | Boolean | Whether the row's team is the home team; null on rows that belong to neither team, and on a few plays before 2012-13 whose team the site does not say. |
| `player_id` | Int64 | The site's player id, stable across seasons and clubs; joins plk_players. In plays it is null when the name fits no player of the game or more than one; before 2012-13 it can also differ from the box score's. |
| `player_name` | String | Player's first and last name; the initial and last name when the play names a player the game's roster does not list, null when it names nobody. |
| `jersey_number` | String | Shirt number as text (0 and 00 differ). |
| `is_starter` | Boolean | Whether the player was in the starting five; null when the site marks no starter of the team. |
| `seconds_played` | Int64 | Time on court in seconds; the sum over the players on a team row. |
| `points` | Int64 | Points scored by the player in the game. |
| `two_points_made` | Int64 | Two-point field goals made. |
| `two_points_attempted` | Int64 | Two-point field goals attempted. |
| `three_points_made` | Int64 | Three-point field goals made. |
| `three_points_attempted` | Int64 | Three-point field goals attempted. |
| `field_goals_made` | Int64 | Field goals made, twos and threes. |
| `field_goals_attempted` | Int64 | Field goals attempted, twos and threes. |
| `free_throws_made` | Int64 | Free throws made. |
| `free_throws_attempted` | Int64 | Free throws attempted. |
| `offensive_rebounds` | Int64 | Offensive rebounds. |
| `defensive_rebounds` | Int64 | Defensive rebounds. |
| `rebounds` | Int64 | Offensive and defensive rebounds together. |
| `assists` | Int64 | Assists credited. |
| `turnovers` | Int64 | Turnovers committed. |
| `steals` | Int64 | Steals credited. |
| `blocks` | Int64 | Opponents' shots blocked by the player in the game. |
| `blocks_received` | Int64 | Own shots blocked by the opponent; 0 before 2007-08, when it was not scored. |
| `personal_fouls` | Int64 | Personal fouls committed. |
| `fouls_drawn` | Int64 | Fouls drawn; 0 before 2007-08, when it was not scored. |
| `technical_fouls` | Int64 | Technical fouls; 0 before 2017-18, when they were not scored. |
| `unsportsmanlike_fouls` | Int64 | Unsportsmanlike fouls; 0 before 2017-18, when they were not scored. |
| `disqualifying_fouls` | Int64 | Disqualifying fouls; 0 before 2017-18, when they were not scored. |
| `plus_minus` | Int64 | Points scored minus points allowed while on court, as the site reports it; null before 2010-11 and in a few games of 2010-11 and 2011-12, where the site has none. |
| `evaluation` | Int64 | The league's evaluation index (EVAL). |

**`return_parsed=False`** — the raw record (`dict`): `{'rows': <games, table rows, players or the game object>, '_request': {...}}`.

### Raises {#plk_box_players-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (HTTP 404, a season before 2003-04, a page that lists nothing). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (a page for another season, another game, a game that is not finished, an unreadable body). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. A season or game id that is not an integer. |
| `TypeError` | A query in `params`, or an unsupported keyword argument. |

### Example {#plk_box_players-example}

```python
plk_box_players(game_id=200474)
```

## plk_box_teams

One game's team box score, with points by source from the end of 2019-20.

**Endpoint URL:** `GET https://plk.pl/api/webpage/game/{game_id}`

**Valid URL:** [https://plk.pl/api/webpage/game/200474](https://plk.pl/api/webpage/game/200474)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `game_id` | `game_id` |  | `Y` |  | Required. The site's game id (``game_id`` in plk_games), e.g. 200474. The game must be finished. |

### Returns {#plk_box_teams-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | The site's game id, the key of every game wrapper. |
| `season` | Int64 | Season END year (2026 = 2025-26). |
| `team_id` | Int64 | The site's team id, stable across seasons and sponsor names; joins every plk table. |
| `team` | String | Team name of that season, sponsor included. |
| `is_home` | Boolean | Whether the row's team is the home team; null on rows that belong to neither team, and on a few plays before 2012-13 whose team the site does not say. |
| `seconds_played` | Int64 | Time on court in seconds; the sum over the players on a team row. |
| `points` | Int64 | Points scored by the team in the game. |
| `two_points_made` | Int64 | Two-point field goals made. |
| `two_points_attempted` | Int64 | Two-point field goals attempted. |
| `three_points_made` | Int64 | Three-point field goals made. |
| `three_points_attempted` | Int64 | Three-point field goals attempted. |
| `field_goals_made` | Int64 | Field goals made, twos and threes. |
| `field_goals_attempted` | Int64 | Field goals attempted, twos and threes. |
| `free_throws_made` | Int64 | Free throws made. |
| `free_throws_attempted` | Int64 | Free throws attempted. |
| `offensive_rebounds` | Int64 | Offensive rebounds. |
| `defensive_rebounds` | Int64 | Defensive rebounds. |
| `rebounds` | Int64 | Offensive and defensive rebounds together. |
| `assists` | Int64 | Assists credited. |
| `turnovers` | Int64 | Turnovers committed. |
| `steals` | Int64 | Steals credited. |
| `blocks` | Int64 | Opponents' shots blocked by the team in the game. |
| `blocks_received` | Int64 | Own shots blocked by the opponent; 0 before 2007-08, when it was not scored. |
| `personal_fouls` | Int64 | Personal fouls committed. |
| `fouls_drawn` | Int64 | Fouls drawn; 0 before 2007-08, when it was not scored. |
| `technical_fouls` | Int64 | Technical fouls; 0 before 2017-18, when they were not scored. |
| `unsportsmanlike_fouls` | Int64 | Unsportsmanlike fouls; 0 before 2017-18, when they were not scored. |
| `disqualifying_fouls` | Int64 | Disqualifying fouls; 0 before 2017-18, when they were not scored. |
| `plus_minus` | Int64 | Sum of the players' plus-minus: five times the final margin; null where the players have none. |
| `evaluation` | Int64 | The league's evaluation index (EVAL). |
| `team_offensive_rebounds` | Int64 | Offensive rebounds credited to the team rather than to a player; 0 in most seasons before 2010-11, when they were not scored. |
| `team_defensive_rebounds` | Int64 | Defensive rebounds credited to the team rather than to a player. |
| `team_turnovers` | Int64 | Turnovers charged to the team rather than to a player. |
| `points_from_turnovers` | Int64 | Points scored after opponent turnovers. |
| `points_in_the_paint` | Int64 | Points scored in the paint. |
| `points_in_the_paint_made` | Int64 | Field goals made in the paint. |
| `points_in_the_paint_attempted` | Int64 | Field goals attempted in the paint. |
| `second_chance_points` | Int64 | Points scored after offensive rebounds. |
| `fast_break_points` | Int64 | Points scored on fast breaks. |
| `bench_points` | Int64 | Points scored by players who did not start. |
| `biggest_lead` | Int64 | Largest lead in points. |
| `biggest_scoring_run` | Int64 | Longest run of unanswered points. |
| `lead_changes` | Int64 | Lead changes in the game. |
| `times_level` | Int64 | Times the score was level. |
| `seconds_leading` | Int64 | Seconds the team was ahead. |

**`return_parsed=False`** — the raw record (`dict`): `{'rows': <games, table rows, players or the game object>, '_request': {...}}`.

### Raises {#plk_box_teams-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (HTTP 404, a season before 2003-04, a page that lists nothing). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (a page for another season, another game, a game that is not finished, an unreadable body). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. A season or game id that is not an integer. |
| `TypeError` | A query in `params`, or an unsupported keyword argument. |

### Example {#plk_box_teams-example}

```python
plk_box_teams(game_id=200474)
```

## plk_pbp

One game's play-by-play, one row per event (2005-06 on).

**Endpoint URL:** `GET https://plk.pl/api/webpage/game/{game_id}`

**Valid URL:** [https://plk.pl/api/webpage/game/200474](https://plk.pl/api/webpage/game/200474)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `game_id` | `game_id` |  | `Y` |  | Required. The site's game id (``game_id`` in plk_games), e.g. 200474. The game must be finished. |

### Returns {#plk_pbp-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | The site's game id, the key of every game wrapper. |
| `season` | Int64 | Season END year (2026 = 2025-26). |
| `event_index` | Int64 | Row number in playing order, from 1; with game_id it identifies the row. |
| `event_number` | Int64 | The site's play number. One 2012-13 to 2016-17 play can fill several rows (see event_part). |
| `event_part` | Int64 | Position of the event within its play, from 1. |
| `action_number` | Int64 | The scoring software's action number; joins plk_shots from 2017-18. |
| `period` | Int64 | Period number: 1 to 4 for quarters, 5 on for overtimes. Null before 2010-11, when plays carry none. |
| `clock` | String | Time left in the period as MM:SS. Null before 2010-11. |
| `seconds_remaining` | Float64 | Seconds left in the period, with hundredths from 2017-18. Null before 2010-11. |
| `team_id` | Int64 | The site's team id, stable across seasons and sponsor names; joins every plk table. |
| `team` | String | Team name of that season, sponsor included. |
| `is_home` | Boolean | Whether the row's team is the home team; null on rows that belong to neither team, and on a few plays before 2012-13 whose team the site does not say. |
| `player_id` | Int64 | The site's player id, stable across seasons and clubs; joins plk_players. In plays it is null when the name fits no player of the game or more than one; before 2012-13 it can also differ from the box score's. |
| `player_name` | String | Player's first and last name; the initial and last name when the play names a player the game's roster does not list, null when it names nobody. |
| `event_type` | String | Event in English: shot, free_throw, offensive_rebound, defensive_rebound, team_rebound, assist, steal, block, block_received, turnover, foul, foul_drawn, substitution_in, substitution_out, timeout, jump_ball, starter, game_start, game_end, period_start, period_end, cancellation or other. |
| `event_text` | String | The site's own Polish text of the event, without the player's name. |
| `shot_value` | Int64 | Points the attempt is worth: 1, 2 or 3; null when the row is not an attempt. |
| `shot_made` | Boolean | Whether the attempt went in; null when the row is not an attempt. |
| `points` | Int64 | Points the event scored; 0 on a miss, null on a canceled attempt and on other events. |
| `home_score` | Int64 | Home score after the basket; null on rows that do not change the score. |
| `away_score` | Int64 | Away score after the basket; null on rows that do not change the score. |
| `is_canceled` | Boolean | Whether the scorers took the play back; true on the cancellation too. Before 2012-13 only. |

**`return_parsed=False`** — the raw record (`dict`): `{'rows': <games, table rows, players or the game object>, '_request': {...}}`.

### Raises {#plk_pbp-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (HTTP 404, a season before 2003-04, a page that lists nothing). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (a page for another season, another game, a game that is not finished, an unreadable body). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. A season or game id that is not an integer. |
| `TypeError` | A query in `params`, or an unsupported keyword argument. |

### Example {#plk_pbp-example}

```python
plk_pbp(game_id=200474)
```

## plk_shots

One game's field-goal attempts with court position (2012-13 on).

**Endpoint URL:** `GET https://plk.pl/api/webpage/game/{game_id}`

**Valid URL:** [https://plk.pl/api/webpage/game/200474](https://plk.pl/api/webpage/game/200474)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `game_id` | `game_id` |  | `Y` |  | Required. The site's game id (``game_id`` in plk_games), e.g. 200474. The game must be finished. |

### Returns {#plk_shots-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | The site's game id, the key of every game wrapper. |
| `season` | Int64 | Season END year (2026 = 2025-26). |
| `shot_index` | Int64 | Row number within the game, from 1. |
| `action_number` | Int64 | The scoring software's action number, the join to plk_pbp; null before 2017-18. |
| `period` | Int64 | Period number: 1 to 4 for quarters, 5 on for overtimes. Null before 2010-11, when plays carry none. |
| `clock` | String | Time left in the period as MM:SS. Null before 2010-11. |
| `seconds_remaining` | Float64 | Seconds left in the period, with hundredths from 2017-18. Null before 2010-11. |
| `team_id` | Int64 | The site's team id, stable across seasons and sponsor names; joins every plk table. |
| `team` | String | Team name of that season, sponsor included. |
| `is_home` | Boolean | Whether the row's team is the home team; null on rows that belong to neither team, and on a few plays before 2012-13 whose team the site does not say. |
| `player_id` | Int64 | The site's player id, stable across seasons and clubs; joins plk_players. In plays it is null when the name fits no player of the game or more than one; before 2012-13 it can also differ from the box score's. |
| `player_name` | String | Player's first and last name; the initial and last name when the play names a player the game's roster does not list, null when it names nobody. |
| `event_text` | String | The play's Polish text (shot type); null when no play matches the shot. |
| `shot_value` | Int64 | Points the attempt is worth, 2 or 3; null when no play matches the shot. |
| `shot_made` | Boolean | Whether the attempt went in; null when no play matches the shot. |
| `x` | Float64 | Horizontal position: 0-100 along the court from 2017-18, pixels before; null when not placed. |
| `y` | Float64 | Vertical position: 0-100 across the court from 2017-18, pixels before; null when not placed. |
| `side` | String | Half of the court the shot was taken in, left or right, from x; null before 2017-18. |
| `coordinate_system` | String | court_percent (whole court, 0-100, from 2017-18) or half_court_pixels (one basket near x 750, y 150, 2012-13 to 2016-17). |

**`return_parsed=False`** — the raw record (`dict`): `{'rows': <games, table rows, players or the game object>, '_request': {...}}`.

### Raises {#plk_shots-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (HTTP 404, a season before 2003-04, a page that lists nothing). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (a page for another season, another game, a game that is not finished, an unreadable body). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. A season or game id that is not an integer. |
| `TypeError` | A query in `params`, or an unsupported keyword argument. |

### Example {#plk_shots-example}

```python
plk_shots(game_id=200474)
```
