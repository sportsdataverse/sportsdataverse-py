---
title: Ultimate (UFA) — Ultimate Frisbee Association stats API (docs.ufastats.com; runtime only, no key)
sidebar_label: Ultimate Frisbee Association stats API (docs.ufastats.com; runtime only, no key)
description: "Ultimate (UFA) — Ultimate Frisbee Association stats API (docs.ufastats.com; runtime only, no key) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 10
toc_max_heading_level: 2
---
# Ultimate (UFA) — Ultimate Frisbee Association stats API (docs.ufastats.com; runtime only, no key)

`sportsdataverse.ultimate` — 6 endpoints.

> **Note:** Data from the Ultimate Frisbee Association's documented stats API (the league was the AUDL until 2024). No key. sdv-py publishes no data from it: each call reads the API when you run it.

> **Note:** Seasons start in 2012. Team, player and game ids are the league's own short texts.

**See also** (this API family):

- [UFA API reference](https://docs.ufastats.com/) — the league's documentation, with every event type

## ufa_teams

Professional ultimate teams by season, with division, record and standing.

**Endpoint URL:** `GET https://www.backend.ufastats.com/api/v1/teams`

**Valid URL:** [https://www.backend.ufastats.com/api/v1/teams?years=2026](https://www.backend.ufastats.com/api/v1/teams?years=2026)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `years` | `season` |  | `Y` |  | Season (YYYY), several separated by commas, or ``all``. |
| `teamIDs` | `team_id` |  |  | `Y` | Team id, such as spiders, or several separated by commas. |
| `divisionIDs` | `division_id` |  |  | `Y` | Division id, or several separated by commas. |

### Returns {#ufa_teams-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `team_id` | String | Id of the team, a short name such as spiders that a team keeps when it moves. |
| `season` | Int64 | Season year, such as 2026. |
| `city` | String | City the team plays in. |
| `name` | String | Nickname of the team. |
| `full_name` | String | City and nickname of the team. |
| `abbreviation` | String | Two or three letter code of the team. |
| `division_id` | String | Id of the team's division. |
| `division` | String | Name of the team's division. |
| `wins` | Int64 | Games the team won in the season. |
| `losses` | Int64 | Games the team lost in the season. |
| `ties` | Int64 | Games the team tied in the season. |
| `standing` | Int64 | Place of the team in its division. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#ufa_teams-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#ufa_teams-example}

```python
ufa_teams(season=2026)
```

## ufa_players

Players and the teams that rostered them, by season.

**Endpoint URL:** `GET https://www.backend.ufastats.com/api/v1/players`

**Valid URL:** [https://www.backend.ufastats.com/api/v1/players?years=2026&teamIDs=spiders](https://www.backend.ufastats.com/api/v1/players?years=2026&teamIDs=spiders)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `years` | `season` |  | `Y` |  | Season (YYYY), several separated by commas, or ``all``. |
| `teamIDs` | `team_id` |  |  | `Y` | Team id, such as spiders, or several separated by commas. |
| `playerIDs` | `player_id` |  |  | `Y` | Player id, such as bjagt, or several separated by commas. |

### Returns {#ufa_players-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `player_id` | String | Id of the player, a short text such as bjagt. |
| `first_name` | String | First name of the player. |
| `last_name` | String | Last name of the player. |
| `season` | Int64 | Season year, such as 2026. |
| `team_id` | String | Id of the team, a short name such as spiders that a team keeps when it moves. |
| `jersey_number` | String | Jersey number as text, so 0 and 00 stay apart. |
| `active` | Boolean | False for a player who changed teams or is a practice player. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#ufa_players-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#ufa_players-example}

```python
ufa_players(season=2026, team_id='spiders')
```

## ufa_games

Games with teams, score, status, week, start time and place. Give `date` or `game_id`.

**Endpoint URL:** `GET https://www.backend.ufastats.com/api/v1/games`

**Valid URL:** [https://www.backend.ufastats.com/api/v1/games?date=2026-08](https://www.backend.ufastats.com/api/v1/games?date=2026-08)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `date` | `date` |  |  | `Y` | A date, month or year (2026-08), or a range (2026-06:2026-07). |
| `gameIDs` | `game_id` |  |  | `Y` | Game id, or several separated by commas. |
| `teamIDs` | `team_id` |  |  | `Y` | Team id, such as spiders, or several separated by commas. |
| `statuses` | `status` |  |  | `Y` | ``Upcoming``, ``Live`` or ``Final``, or several separated by commas. |
| `weeks` | `week` |  |  | `Y` | Week, such as week-16, or several separated by commas. |

### Returns {#ufa_games-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Id of the game: date, away team and home team. |
| `week` | String | Week of the season, such as week-16. |
| `status` | String | State of the game, such as Upcoming, Halftime or Final. |
| `start_time` | Datetime | Scheduled start of the game, UTC. |
| `timezone` | String | Time zone the game is played in, such as CDT. |
| `home_team_id` | String | Id of the home team. |
| `home_score` | Int64 | Goals scored by the home team. |
| `away_team_id` | String | Id of the away team. |
| `away_score` | Int64 | Goals scored by the away team. |
| `location` | String | Name of the venue; null where the league gives none. |
| `streaming_url` | String | Address of the game's stream or replay. |
| `updated_at` | Datetime | When any statistic of the game last changed, UTC. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#ufa_games-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#ufa_games-example}

```python
ufa_games(date='2026-08')
```

## ufa_game_events

Every event of a game with field coordinates: passes, goals, blocks, pulls and turnovers.

**Endpoint URL:** `GET https://www.backend.ufastats.com/api/v1/gameEvents`

**Valid URL:** [https://www.backend.ufastats.com/api/v1/gameEvents?gameID=2026-08-28-MIN-OAK](https://www.backend.ufastats.com/api/v1/gameEvents?gameID=2026-08-28-MIN-OAK)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `gameID` | `game_id` |  | `Y` |  | Game id from ``ufa_games()``, such as 2026-08-28-MIN-OAK. |

### Returns {#ufa_game_events-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Id of the game: date, away team and home team. |
| `recorded_by` | String | Team whose statistician recorded the event, home or away. Both record the whole game. |
| `sequence` | Int64 | Order of the event in that team's record, from 1. |
| `event_type_id` | Int64 | Number of the event type, 1 to 35. |
| `event_type` | String | What the event is, seen from the recording team. |
| `timestamp` | Datetime | When the event was recorded, UTC. |
| `period_seconds` | Int64 | Seconds into the period, on the events that start a point. |
| `line` | List | Player ids on the field, on the events that start a point or change the line. |
| `thrower_id` | String | Id of the player who threw. |
| `thrower_x` | Float64 | Where the throw left, across the field; 0 is the middle. |
| `thrower_y` | Float64 | Where the throw left, up the field; the end zone attacked is from 100 to 120. |
| `receiver_id` | String | Id of the player who caught or dropped the throw. |
| `receiver_x` | Float64 | Where the catch or drop was, across the field; 0 is the middle. |
| `receiver_y` | Float64 | Where the catch or drop was, up the field; the end zone attacked is from 100 to 120. |
| `turnover_x` | Float64 | Where a turned over throw came down, across the field. |
| `turnover_y` | Float64 | Where a turned over throw came down, up the field. |
| `defender_id` | String | Id of the player with the block or the callahan. |
| `puller_id` | String | Id of the player who pulled. |
| `pull_x` | Float64 | Where the pull was brought into play, across the field. |
| `pull_y` | Float64 | Where the pull was brought into play, up the field. |
| `pull_milliseconds` | Int64 | Time from the pull to when it was brought into play, in milliseconds. |
| `penalized_player_id` | String | Id of the player with a misconduct foul or an ejection. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#ufa_game_events-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#ufa_game_events-example}

```python
ufa_game_events(game_id='2026-08-28-MIN-OAK')
```

## ufa_player_game_stats

Each player's statistics in a game.

**Endpoint URL:** `GET https://www.backend.ufastats.com/api/v1/playerGameStats`

**Valid URL:** [https://www.backend.ufastats.com/api/v1/playerGameStats?gameID=2026-08-28-MIN-OAK](https://www.backend.ufastats.com/api/v1/playerGameStats?gameID=2026-08-28-MIN-OAK)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `gameID` | `game_id` |  | `Y` |  | Game id from ``ufa_games()``, such as 2026-08-28-MIN-OAK. |

### Returns {#ufa_player_game_stats-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Id of the game: date, away team and home team. |
| `team_id` | String | Id of the team, a short name such as spiders that a team keeps when it moves. |
| `player_id` | String | Id of the player, a short text such as bjagt. |
| `first_name` | String | First name of the player. |
| `last_name` | String | Last name of the player. |
| `jersey_number` | String | Jersey number as text, so 0 and 00 stay apart. |
| `assists` | Int64 | Assists: throws caught for a goal. |
| `goals` | Int64 | Goals caught by the player. |
| `hockey_assists` | Int64 | Hockey assists: the pass before the assist. |
| `completions` | Int64 | Completed throws by the player. |
| `throw_attempts` | Int64 | Throws the player attempted. |
| `throwaways` | Int64 | Throws by the player that were turned over. |
| `stalls` | Int64 | Times the player was stalled holding the disc. |
| `callahans_thrown` | Int64 | Throws the other team caught in the end zone for a goal; each is a throwaway too. |
| `yards_received` | Int64 | Yards gained by catches, up the field only. |
| `yards_thrown` | Int64 | Yards gained by throws, up the field only. |
| `hucks_attempted` | Int64 | Throws of more than 40 yards up the field attempted. |
| `hucks_completed` | Int64 | Throws of more than 40 yards up the field completed. |
| `catches` | Int64 | Catches made by the player. |
| `drops` | Int64 | Throws the player dropped. |
| `blocks` | Int64 | Throws of the other team the player blocked. |
| `callahans` | Int64 | Callahans caught: interceptions in the end zone, each a goal and a block too. |
| `pulls` | Int64 | Pulls (throws that start a point) by the player. |
| `out_of_bounds_pulls` | Int64 | Pulls by the player that landed out of bounds. |
| `recorded_pulls` | Int64 | Pulls by the player with a recorded hang time. |
| `recorded_pulls_hangtime` | Int64 | Hang time of the recorded pulls added up, in milliseconds. |
| `o_points_played` | Int64 | Points the player started on offense. |
| `o_points_scored` | Int64 | Of those points, the ones the team scored. |
| `d_points_played` | Int64 | Points the player started on defense. |
| `d_points_scored` | Int64 | Of those points, the ones the team scored. |
| `seconds_played` | Int64 | Seconds the player was on the field. |
| `o_opportunities` | Int64 | Possessions the player was on the field for on offense. |
| `o_opportunity_scores` | Int64 | Of those possessions, the ones the team scored on. |
| `d_opportunities` | Int64 | Possessions the player was on the field for on defense. |
| `d_opportunity_stops` | Int64 | Of those possessions, the ones the other team did not score on. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#ufa_player_game_stats-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#ufa_player_game_stats-example}

```python
ufa_player_game_stats(game_id='2026-08-28-MIN-OAK')
```

## ufa_player_stats

Players' statistics by season.

**Endpoint URL:** `GET https://www.backend.ufastats.com/api/v1/playerStats`

**Valid URL:** [https://www.backend.ufastats.com/api/v1/playerStats?playerIDs=bjagt](https://www.backend.ufastats.com/api/v1/playerStats?playerIDs=bjagt)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `playerIDs` | `player_id` |  | `Y` |  | Player id, such as bjagt, or up to 100 separated by commas. |
| `years` | `season` |  |  | `Y` | Season (YYYY), or several separated by commas; omitted, every season. |

### Returns {#ufa_player_stats-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `player_id` | String | Id of the player, a short text such as bjagt. |
| `first_name` | String | First name of the player. |
| `last_name` | String | Last name of the player. |
| `assists` | Int64 | Assists: throws caught for a goal. |
| `goals` | Int64 | Goals caught by the player. |
| `hockey_assists` | Int64 | Hockey assists: the pass before the assist. |
| `completions` | Int64 | Completed throws by the player. |
| `throw_attempts` | Int64 | Throws the player attempted. |
| `throwaways` | Int64 | Throws by the player that were turned over. |
| `stalls` | Int64 | Times the player was stalled holding the disc. |
| `callahans_thrown` | Int64 | Throws the other team caught in the end zone for a goal; each is a throwaway too. |
| `yards_received` | Int64 | Yards gained by catches, up the field only. |
| `yards_thrown` | Int64 | Yards gained by throws, up the field only. |
| `hucks_attempted` | Int64 | Throws of more than 40 yards up the field attempted. |
| `hucks_completed` | Int64 | Throws of more than 40 yards up the field completed. |
| `catches` | Int64 | Catches made by the player. |
| `drops` | Int64 | Throws the player dropped. |
| `blocks` | Int64 | Throws of the other team the player blocked. |
| `callahans` | Int64 | Callahans caught: interceptions in the end zone, each a goal and a block too. |
| `pulls` | Int64 | Pulls (throws that start a point) by the player. |
| `out_of_bounds_pulls` | Int64 | Pulls by the player that landed out of bounds. |
| `recorded_pulls` | Int64 | Pulls by the player with a recorded hang time. |
| `recorded_pulls_hangtime` | Int64 | Hang time of the recorded pulls added up, in milliseconds. |
| `o_points_played` | Int64 | Points the player started on offense. |
| `o_points_scored` | Int64 | Of those points, the ones the team scored. |
| `d_points_played` | Int64 | Points the player started on defense. |
| `d_points_scored` | Int64 | Of those points, the ones the team scored. |
| `seconds_played` | Int64 | Seconds the player was on the field. |
| `o_opportunities` | Int64 | Possessions the player was on the field for on offense. |
| `o_opportunity_scores` | Int64 | Of those possessions, the ones the team scored on. |
| `d_opportunities` | Int64 | Possessions the player was on the field for on defense. |
| `d_opportunity_stops` | Int64 | Of those possessions, the ones the other team did not score on. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#ufa_player_stats-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#ufa_player_stats-example}

```python
ufa_player_stats(player_id='bjagt')
```
