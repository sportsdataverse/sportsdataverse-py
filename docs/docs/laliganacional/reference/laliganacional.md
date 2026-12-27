---
title: Liga Nacional (Argentina) — La Liga Nacional site (laliganacional.com.ar, Argentina)
sidebar_label: La Liga Nacional site (laliganacional.com.ar, Argentina)
description: "Liga Nacional (Argentina) — La Liga Nacional site (laliganacional.com.ar, Argentina) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 10
toc_max_heading_level: 2
---
# Liga Nacional (Argentina) — La Liga Nacional site (laliganacional.com.ar, Argentina)

`sportsdataverse.basketball.laliganacional` — 11 endpoints.

> **Note:** Unofficial and unsupported: these are the pages of the leagues' own site, laliganacional.com.ar. Its robots.txt is open to general clients, shuts out a list of AI crawlers and states `ai-train=no`: don't train AI models on what it serves. `laliganacional_runtime` spaces requests at least 1 s apart. Payloads are not redistributed as release assets.

> **Note:** The site lists the current season only (checked for 2026-27; earlier seasons came back empty).

> **Note:** `game_id` is made of the date and both team ids. The site's own `game_token` differs on every request, so use it to open a game and never to join or store one. A game moved to another day gets another `game_id`.

> **Note:** One game page feeds laliganacional_game, laliganacional_periods, laliganacional_box_players, laliganacional_box_teams, laliganacional_pbp and laliganacional_shots: fetch it once with `return_parsed=False` and hand it to the six parsers.

> **Note:** A game, a table or a roster of another league or team than the one asked for raises an error. A table does not name its phase and group, so those two can't be checked.

**See also** (this API family):

- [La Liga Nacional](https://www.laliganacional.com.ar) — the league site these wrappers read
- [hoopR](https://hoopR.sportsdataverse.org) — SportsDataverse men's basketball (R)
- [wehoop](https://wehoop.sportsdataverse.org) — SportsDataverse women's basketball (R)

## laliganacional_schedule

The current season's games, played or not, with the token that opens each game.

**Endpoint URL:** `GET https://www.laliganacional.com.ar/api/fixture/{league}`

**Valid URL:** [https://www.laliganacional.com.ar/api/fixture/laliga](https://www.laliganacional.com.ar/api/fixture/laliga)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ``laliga`` for the men's Liga Nacional, ``lfb`` for the women's Liga Femenina. |

### Returns {#laliganacional_schedule-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `league` | String | The league: laliga (men) or lfb (women). |
| `game_id` | String | Date and both team ids, e.g. 20261203-112566-114607; joins the tables of a game. Null for a game without a date. |
| `season` | Int64 | Season END year (2027 = 2026-27). |
| `game_date` | Date | Local (Argentine) calendar date of the game. |
| `tipoff_local` | Datetime | Scheduled start in Argentine local time, without a time zone; null while the site shows 00:00. |
| `home_club_id` | Int64 | The site's id of the home club; home_team_id is its team of this season. |
| `home_team_id` | Int64 | The site's id of the home team in this season. |
| `home_team` | String | Name of the home team as the site writes it. |
| `away_club_id` | Int64 | The site's id of the away club; away_team_id is its team of this season. |
| `away_team_id` | Int64 | The site's id of the away team in this season. |
| `away_team` | String | Name of the away team as the site writes it. |
| `home_score` | Int64 | Points of the home team; null until the game has a score. The list has no status, so this may be a running score while a game is played. |
| `away_score` | Int64 | Points of the away team; null until the game has a score, and like home_score otherwise. |
| `tv_channels` | String | Broadcasters, joined with a semicolon; null when none is listed. |
| `game_token` | String | The site's token for the game page, to pass as game_token; a new one on every request, so no key. |

**`return_parsed=False`** — the raw record (`dict`): `{'rows': <rows, or a game's parts>, '_request': {...}}`.

### Raises {#laliganacional_schedule-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (HTTP 404, an empty list, a phase that is a bracket, a game that is not finished). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the page is not the one asked for. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown league, an id that is not an integer, or a malformed token. |
| `TypeError` | A query in `params`, or an unsupported keyword argument. |

### Example {#laliganacional_schedule-example}

```python
laliganacional_schedule(league='laliga')
```

## laliganacional_game

One game: date, arena, teams, coaches and final score.

**Endpoint URL:** `GET https://www.laliganacional.com.ar/{league}/partido/{game_token}`

**Valid URL:** [https://www.laliganacional.com.ar/laliga/partido/v2niTV_bwQtiWN3fGJT6-CpMLRcPrCIE46jDpn5L-pzWX5prWCknf4vw==](https://www.laliganacional.com.ar/laliga/partido/v2niTV_bwQtiWN3fGJT6-CpMLRcPrCIE46jDpn5L-pzWX5prWCknf4vw==)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ``laliga`` for the men's Liga Nacional, ``lfb`` for the women's Liga Femenina. |
| `game_token` | `game_token` |  | `Y` |  | The game's token from ``laliganacional_schedule``. The site makes a new one on every request; an earlier one still opens the game. |

### Returns {#laliganacional_game-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `league` | String | The league: laliga (men) or lfb (women). |
| `game_id` | String | Date and both team ids, e.g. 20261203-112566-114607; joins the schedule and the tables of a game. |
| `season` | Int64 | Season END year (2027 = 2026-27). |
| `game_date` | Date | Local (Argentine) calendar date of the game. |
| `tipoff_local` | Datetime | Scheduled start in Argentine local time, without a time zone; null while the site shows 00:00. |
| `venue` | String | Name of the arena where the game is played. |
| `home_club_id` | Int64 | The site's id of the home club; home_team_id is its team of this season. |
| `home_team_id` | Int64 | The site's id of the home team in this season. |
| `home_team` | String | Name of the home team as the site writes it. |
| `away_club_id` | Int64 | The site's id of the away club; away_team_id is its team of this season. |
| `away_team_id` | Int64 | The site's id of the away team in this season. |
| `away_team` | String | Name of the away team as the site writes it. |
| `home_score` | Int64 | Points of the home team. |
| `away_score` | Int64 | Points of the away team. |
| `home_coach` | String | Head coach of the home team, last name first. |
| `away_coach` | String | Head coach of the away team, last name first. |

**`return_parsed=False`** — the raw record (`dict`): `{'rows': <rows, or a game's parts>, '_request': {...}}`.

### Raises {#laliganacional_game-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (HTTP 404, an empty list, a phase that is a bracket, a game that is not finished). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the page is not the one asked for. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown league, an id that is not an integer, or a malformed token. |
| `TypeError` | A query in `params`, or an unsupported keyword argument. |

### Example {#laliganacional_game-example}

```python
laliganacional_game(game_token='v2niTV_bwQtiWN3fGJT6-CpMLRcPrCIE46jDpn5L-pzWX5prWCknf4vw==', league='laliga')
```

## laliganacional_periods

Points by period of one game.

**Endpoint URL:** `GET https://www.laliganacional.com.ar/{league}/partido/{game_token}`

**Valid URL:** [https://www.laliganacional.com.ar/laliga/partido/v2niTV_bwQtiWN3fGJT6-CpMLRcPrCIE46jDpn5L-pzWX5prWCknf4vw==](https://www.laliganacional.com.ar/laliga/partido/v2niTV_bwQtiWN3fGJT6-CpMLRcPrCIE46jDpn5L-pzWX5prWCknf4vw==)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ``laliga`` for the men's Liga Nacional, ``lfb`` for the women's Liga Femenina. |
| `game_token` | `game_token` |  | `Y` |  | The game's token from ``laliganacional_schedule``. The site makes a new one on every request; an earlier one still opens the game. |

### Returns {#laliganacional_periods-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Date and both team ids, e.g. 20261203-112566-114607; joins the schedule and the tables of a game. |
| `season` | Int64 | Season END year (2027 = 2026-27). |
| `period` | Int64 | Period number: 1 to 4 for quarters, 5 on for overtimes. |
| `home_team_id` | Int64 | The site's id of the home team in this season. |
| `away_team_id` | Int64 | The site's id of the away team in this season. |
| `home_score` | Int64 | Points the home team scored in the period. |
| `away_score` | Int64 | Points the away team scored in the period. |

**`return_parsed=False`** — the raw record (`dict`): `{'rows': <rows, or a game's parts>, '_request': {...}}`.

### Raises {#laliganacional_periods-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (HTTP 404, an empty list, a phase that is a bracket, a game that is not finished). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the page is not the one asked for. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown league, an id that is not an integer, or a malformed token. |
| `TypeError` | A query in `params`, or an unsupported keyword argument. |

### Example {#laliganacional_periods-example}

```python
laliganacional_periods(game_token='v2niTV_bwQtiWN3fGJT6-CpMLRcPrCIE46jDpn5L-pzWX5prWCknf4vw==', league='laliga')
```

## laliganacional_box_players

Box score of one game by player.

**Endpoint URL:** `GET https://www.laliganacional.com.ar/{league}/partido/{game_token}`

**Valid URL:** [https://www.laliganacional.com.ar/laliga/partido/v2niTV_bwQtiWN3fGJT6-CpMLRcPrCIE46jDpn5L-pzWX5prWCknf4vw==](https://www.laliganacional.com.ar/laliga/partido/v2niTV_bwQtiWN3fGJT6-CpMLRcPrCIE46jDpn5L-pzWX5prWCknf4vw==)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ``laliga`` for the men's Liga Nacional, ``lfb`` for the women's Liga Femenina. |
| `game_token` | `game_token` |  | `Y` |  | The game's token from ``laliganacional_schedule``. The site makes a new one on every request; an earlier one still opens the game. |

### Returns {#laliganacional_box_players-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Date and both team ids, e.g. 20261203-112566-114607; joins the schedule and the tables of a game. |
| `season` | Int64 | Season END year (2027 = 2026-27). |
| `team_id` | Int64 | The site's id of the team in this season. |
| `team` | String | Name of the team as the site writes it. |
| `is_home` | Boolean | Whether the row's team is the home team; null on rows that belong to neither team. |
| `player_id` | Int64 | The site's player id. |
| `player_name` | String | Player's name, last name first. |
| `jersey_number` | String | Shirt number as text (0 and 00 differ). |
| `is_starter` | Boolean | Whether the player was in the starting five. |
| `minutes` | Float64 | Minutes played, seconds as a fraction; five players' minutes added up for a team. |
| `points` | Int64 | Points scored by the player in the game. |
| `fg2_made` | Int64 | Two-point field goals made. |
| `fg2_attempted` | Int64 | Two-point field goals attempted. |
| `fg3_made` | Int64 | Three-point field goals made. |
| `fg3_attempted` | Int64 | Three-point field goals attempted. |
| `ft_made` | Int64 | Free throws made. |
| `ft_attempted` | Int64 | Free throws attempted. |
| `offensive_rebounds` | Int64 | Offensive rebounds. |
| `defensive_rebounds` | Int64 | Defensive rebounds. |
| `rebounds` | Int64 | Total rebounds. |
| `assists` | Int64 | Assists credited to the player in the game. |
| `steals` | Int64 | Steals credited to the player in the game. |
| `turnovers` | Int64 | Turnovers committed by the player in the game. |
| `blocks` | Int64 | Opponents' shots blocked by the player in the game. |
| `shots_blocked_against` | Int64 | Own shots blocked by the opponent. |
| `fouls` | Int64 | Fouls committed. |
| `fouls_drawn` | Int64 | Opponents' fouls committed on the player in the game. |
| `efficiency` | Int64 | The site's efficiency rating (valoración). |
| `plus_minus` | Int64 | Point difference while the player was on the court. |

**`return_parsed=False`** — the raw record (`dict`): `{'rows': <rows, or a game's parts>, '_request': {...}}`.

### Raises {#laliganacional_box_players-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (HTTP 404, an empty list, a phase that is a bracket, a game that is not finished). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the page is not the one asked for. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown league, an id that is not an integer, or a malformed token. |
| `TypeError` | A query in `params`, or an unsupported keyword argument. |

### Example {#laliganacional_box_players-example}

```python
laliganacional_box_players(game_token='v2niTV_bwQtiWN3fGJT6-CpMLRcPrCIE46jDpn5L-pzWX5prWCknf4vw==', league='laliga')
```

## laliganacional_box_teams

Box score of one game by team.

**Endpoint URL:** `GET https://www.laliganacional.com.ar/{league}/partido/{game_token}`

**Valid URL:** [https://www.laliganacional.com.ar/laliga/partido/v2niTV_bwQtiWN3fGJT6-CpMLRcPrCIE46jDpn5L-pzWX5prWCknf4vw==](https://www.laliganacional.com.ar/laliga/partido/v2niTV_bwQtiWN3fGJT6-CpMLRcPrCIE46jDpn5L-pzWX5prWCknf4vw==)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ``laliga`` for the men's Liga Nacional, ``lfb`` for the women's Liga Femenina. |
| `game_token` | `game_token` |  | `Y` |  | The game's token from ``laliganacional_schedule``. The site makes a new one on every request; an earlier one still opens the game. |

### Returns {#laliganacional_box_teams-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Date and both team ids, e.g. 20261203-112566-114607; joins the schedule and the tables of a game. |
| `season` | Int64 | Season END year (2027 = 2026-27). |
| `team_id` | Int64 | The site's id of the team in this season. |
| `team` | String | Name of the team as the site writes it. |
| `is_home` | Boolean | Whether the row's team is the home team; null on rows that belong to neither team. |
| `minutes` | Float64 | Minutes played, seconds as a fraction; five players' minutes added up for a team. |
| `points` | Int64 | Points scored by the team in the game. |
| `fg2_made` | Int64 | Two-point field goals made. |
| `fg2_attempted` | Int64 | Two-point field goals attempted. |
| `fg3_made` | Int64 | Three-point field goals made. |
| `fg3_attempted` | Int64 | Three-point field goals attempted. |
| `ft_made` | Int64 | Free throws made. |
| `ft_attempted` | Int64 | Free throws attempted. |
| `offensive_rebounds` | Int64 | Offensive rebounds. |
| `defensive_rebounds` | Int64 | Defensive rebounds. |
| `rebounds` | Int64 | Total rebounds. |
| `assists` | Int64 | Assists credited to the team in the game. |
| `steals` | Int64 | Steals credited to the team in the game. |
| `turnovers` | Int64 | Turnovers committed by the team in the game. |
| `blocks` | Int64 | Opponents' shots blocked by the team in the game. |
| `shots_blocked_against` | Int64 | Own shots blocked by the opponent. |
| `fouls` | Int64 | Fouls committed. |
| `fouls_drawn` | Int64 | Opponents' fouls committed on the team's players in the game. |
| `efficiency` | Int64 | The site's efficiency rating (valoración). |

**`return_parsed=False`** — the raw record (`dict`): `{'rows': <rows, or a game's parts>, '_request': {...}}`.

### Raises {#laliganacional_box_teams-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (HTTP 404, an empty list, a phase that is a bracket, a game that is not finished). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the page is not the one asked for. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown league, an id that is not an integer, or a malformed token. |
| `TypeError` | A query in `params`, or an unsupported keyword argument. |

### Example {#laliganacional_box_teams-example}

```python
laliganacional_box_teams(game_token='v2niTV_bwQtiWN3fGJT6-CpMLRcPrCIE46jDpn5L-pzWX5prWCknf4vw==', league='laliga')
```

## laliganacional_pbp

Play-by-play of one game, with clock and players.

**Endpoint URL:** `GET https://www.laliganacional.com.ar/{league}/partido/{game_token}`

**Valid URL:** [https://www.laliganacional.com.ar/laliga/partido/v2niTV_bwQtiWN3fGJT6-CpMLRcPrCIE46jDpn5L-pzWX5prWCknf4vw==](https://www.laliganacional.com.ar/laliga/partido/v2niTV_bwQtiWN3fGJT6-CpMLRcPrCIE46jDpn5L-pzWX5prWCknf4vw==)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ``laliga`` for the men's Liga Nacional, ``lfb`` for the women's Liga Femenina. |
| `game_token` | `game_token` |  | `Y` |  | The game's token from ``laliganacional_schedule``. The site makes a new one on every request; an earlier one still opens the game. |

### Returns {#laliganacional_pbp-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Date and both team ids, e.g. 20261203-112566-114607; joins the schedule and the tables of a game. |
| `season` | Int64 | Season END year (2027 = 2026-27). |
| `event_index` | Int64 | Position of the play in the game, from 1, oldest first. |
| `action_number` | Int64 | The scoring software's number of the action; unique in a game, with gaps. |
| `period` | Int64 | Period number: 1 to 4 for quarters, 5 on for overtimes; null on the rows that start the game. |
| `clock` | String | Time left in the period as MM:SS; null on the rows that start or end a period or the game. |
| `seconds_remaining` | Int64 | Seconds left in the period; null where clock is. |
| `wall_clock` | String | Local time of day as HH:MM:SS; only on the rows that start or end a period or the game. |
| `team_id` | Int64 | The site's id of the team in this season. |
| `team` | String | Name of the team as the site writes it. |
| `is_home` | Boolean | Whether the row's team is the home team; null on rows that belong to neither team. |
| `player_id` | Int64 | The site's player id; null on team rows and on fouls of the bench. |
| `player_name` | String | Player's name, last name first. |
| `jersey_number` | String | Shirt number as text (0 and 00 differ). |
| `coach_id` | Int64 | The site's id of the coach a bench foul is called on; null on every other row. |
| `event_type` | String | The site's Spanish code: CANASTA-2P (two-pointer made), TIRO2-FALLADO (missed), ASISTENCIA (assist), REBOTE-DEFENSIVO (defensive rebound), PERDIDA (turnover), FALTA-COMETIDA (foul) and others. The site's list has one to three fouls fewer than its box score in the games checked. |
| `shot_value` | Int64 | Points the attempt is worth: 1, 2 or 3; null on rows that are no attempt. |
| `shot_made` | Boolean | Whether the attempt went in; null on rows that are no attempt. |
| `points` | Int64 | Points the play scored: 0 for a miss, null on rows that are no attempt. |
| `home_score` | Int64 | Home score after a basket; null on other rows. |
| `away_score` | Int64 | Away score after a basket; null on other rows. |

**`return_parsed=False`** — the raw record (`dict`): `{'rows': <rows, or a game's parts>, '_request': {...}}`.

### Raises {#laliganacional_pbp-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (HTTP 404, an empty list, a phase that is a bracket, a game that is not finished). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the page is not the one asked for. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown league, an id that is not an integer, or a malformed token. |
| `TypeError` | A query in `params`, or an unsupported keyword argument. |

### Example {#laliganacional_pbp-example}

```python
laliganacional_pbp(game_token='v2niTV_bwQtiWN3fGJT6-CpMLRcPrCIE46jDpn5L-pzWX5prWCknf4vw==', league='laliga')
```

## laliganacional_shots

Field goal attempts of one game with their positions.

**Endpoint URL:** `GET https://www.laliganacional.com.ar/{league}/partido/{game_token}`

**Valid URL:** [https://www.laliganacional.com.ar/laliga/partido/v2niTV_bwQtiWN3fGJT6-CpMLRcPrCIE46jDpn5L-pzWX5prWCknf4vw==](https://www.laliganacional.com.ar/laliga/partido/v2niTV_bwQtiWN3fGJT6-CpMLRcPrCIE46jDpn5L-pzWX5prWCknf4vw==)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ``laliga`` for the men's Liga Nacional, ``lfb`` for the women's Liga Femenina. |
| `game_token` | `game_token` |  | `Y` |  | The game's token from ``laliganacional_schedule``. The site makes a new one on every request; an earlier one still opens the game. |

### Returns {#laliganacional_shots-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Date and both team ids, e.g. 20261203-112566-114607; joins the schedule and the tables of a game. |
| `season` | Int64 | Season END year (2027 = 2026-27). |
| `shot_index` | Int64 | Position of the attempt in the game, from 1, oldest first. |
| `action_number` | Int64 | The action's number, the join to laliganacional_pbp; null when the site's plays and shots differ. |
| `period` | Int64 | Period number: 1 to 4 for quarters, 5 on for overtimes. |
| `clock` | String | Time left in the period as MM:SS; null when the site's plays and shots differ. |
| `seconds_remaining` | Int64 | Seconds left in the period; null when the site's plays and shots differ. |
| `team_id` | Int64 | The site's id of the team in this season. |
| `team` | String | Name of the team as the site writes it. |
| `is_home` | Boolean | Whether the row's team is the home team; null on rows that belong to neither team. |
| `player_id` | Int64 | The site's player id. |
| `player_name` | String | Player's name, last name first; null when the site's plays and shots differ. |
| `jersey_number` | String | Shirt number as text (0 and 00 differ). |
| `shot_value` | Int64 | Points the attempt is worth, 2 or 3. |
| `shot_made` | Boolean | Whether the attempt went in. |
| `zone` | String | The site's code of the court zone, e.g. Z2-IZ (IZ = left, DE = right). |
| `x_percent` | Float64 | Position along the court's length in percent of the site's chart; the home team shoots at the left basket and the away team at the right one, all game. |
| `y_percent` | Float64 | Position across the court's width in percent of the site's chart, from the top. |

**`return_parsed=False`** — the raw record (`dict`): `{'rows': <rows, or a game's parts>, '_request': {...}}`.

### Raises {#laliganacional_shots-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (HTTP 404, an empty list, a phase that is a bracket, a game that is not finished). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the page is not the one asked for. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown league, an id that is not an integer, or a malformed token. |
| `TypeError` | A query in `params`, or an unsupported keyword argument. |

### Example {#laliganacional_shots-example}

```python
laliganacional_shots(game_token='v2niTV_bwQtiWN3fGJT6-CpMLRcPrCIE46jDpn5L-pzWX5prWCknf4vw==', league='laliga')
```

## laliganacional_phases

The current season's phases that have a table.

**Endpoint URL:** `GET https://www.laliganacional.com.ar/{league}`

**Valid URL:** [https://www.laliganacional.com.ar/lfb](https://www.laliganacional.com.ar/lfb)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ``laliga`` for the men's Liga Nacional, ``lfb`` for the women's Liga Femenina. |

### Returns {#laliganacional_phases-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `league` | String | The league: laliga (men) or lfb (women). |
| `phase_id` | Int64 | The site's id of the phase. |
| `phase` | String | Phase name in Spanish, e.g. APERTURA \| SERIE REGULAR. |

**`return_parsed=False`** — the raw record (`dict`): `{'rows': <rows, or a game's parts>, '_request': {...}}`.

### Raises {#laliganacional_phases-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (HTTP 404, an empty list, a phase that is a bracket, a game that is not finished). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the page is not the one asked for. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown league, an id that is not an integer, or a malformed token. |
| `TypeError` | A query in `params`, or an unsupported keyword argument. |

### Example {#laliganacional_phases-example}

```python
laliganacional_phases(league='lfb')
```

## laliganacional_groups

The groups (conferences) of one phase.

**Endpoint URL:** `GET https://www.laliganacional.com.ar/api/clasificacion/{phase_id}/grupos`

**Valid URL:** [https://www.laliganacional.com.ar/api/clasificacion/21913/grupos](https://www.laliganacional.com.ar/api/clasificacion/21913/grupos)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `phase_id` | `phase_id` |  | `Y` |  | Phase id from ``laliganacional_phases``. |

### Returns {#laliganacional_groups-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `phase_id` | Int64 | The site's id of the phase. |
| `group_id` | Int64 | The site's id of the group. |
| `group` | String | Group name in Spanish, e.g. CONFERENCIA NORTE. |

**`return_parsed=False`** — the raw record (`dict`): `{'rows': <rows, or a game's parts>, '_request': {...}}`.

### Raises {#laliganacional_groups-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (HTTP 404, an empty list, a phase that is a bracket, a game that is not finished). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the page is not the one asked for. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown league, an id that is not an integer, or a malformed token. |
| `TypeError` | A query in `params`, or an unsupported keyword argument. |

### Example {#laliganacional_groups-example}

```python
laliganacional_groups(phase_id=21913)
```

## laliganacional_standings

The table of one group of a phase.

**Endpoint URL:** `GET https://www.laliganacional.com.ar/{league}/clasificacion/{phase_id}/{group_id}`

**Valid URL:** [https://www.laliganacional.com.ar/laliga/clasificacion/21871/41209](https://www.laliganacional.com.ar/laliga/clasificacion/21871/41209)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ``laliga`` for the men's Liga Nacional, ``lfb`` for the women's Liga Femenina. |
| `phase_id` | `phase_id` |  | `Y` |  | Phase id from ``laliganacional_phases``. |
| `group_id` | `group_id` |  | `Y` |  | Group id from ``laliganacional_groups``. |

### Returns {#laliganacional_standings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `league` | String | The league: laliga (men) or lfb (women). |
| `phase_id` | Int64 | The site's id of the phase. |
| `group_id` | Int64 | The site's id of the group. |
| `position` | Int64 | Place in the table. |
| `club_id` | Int64 | The site's id of the club; team_id is its team of this season. |
| `team_id` | Int64 | The site's id of the team in this season. |
| `team` | String | Name of the team as the site writes it. |
| `games` | Int64 | Games the team has played in this table. |
| `wins` | Int64 | Games the team has won in this table. |
| `losses` | Int64 | Games the team has lost in this table. |
| `points_for` | Int64 | Points the team has scored in all games of this table. |
| `points_against` | Int64 | Points allowed. |
| `points` | Int64 | Table points: two for a win, one for a loss. |
| `win_percentage` | Float64 | Share of games won, in percent. |

**`return_parsed=False`** — the raw record (`dict`): `{'rows': <rows, or a game's parts>, '_request': {...}}`.

### Raises {#laliganacional_standings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (HTTP 404, an empty list, a phase that is a bracket, a game that is not finished). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the page is not the one asked for. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown league, an id that is not an integer, or a malformed token. |
| `TypeError` | A query in `params`, or an unsupported keyword argument. |

### Example {#laliganacional_standings-example}

```python
laliganacional_standings(group_id=41209, league='laliga', phase_id=21871)
```

## laliganacional_roster

The players on one team's page.

**Endpoint URL:** `GET https://www.laliganacional.com.ar/{league}/equipo/{club_id}/{team_id}/roster`

**Valid URL:** [https://www.laliganacional.com.ar/laliga/equipo/46/112566/roster](https://www.laliganacional.com.ar/laliga/equipo/46/112566/roster)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ``laliga`` for the men's Liga Nacional, ``lfb`` for the women's Liga Femenina. |
| `club_id` | `club_id` |  | `Y` |  | Club id, e.g. ``home_club_id`` of the schedule. |
| `team_id` | `team_id` |  | `Y` |  | Team id of the season, e.g. ``home_team_id``. |

### Returns {#laliganacional_roster-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `league` | String | The league: laliga (men) or lfb (women). |
| `club_id` | Int64 | The site's id of the club; team_id is its team of this season. |
| `team_id` | Int64 | The site's id of the team in this season. |
| `player_id` | Int64 | The site's player id. |
| `player_name` | String | Player's name, last name first. |

**`return_parsed=False`** — the raw record (`dict`): `{'rows': <rows, or a game's parts>, '_request': {...}}`.

### Raises {#laliganacional_roster-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (HTTP 404, an empty list, a phase that is a bracket, a game that is not finished). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the page is not the one asked for. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown league, an id that is not an integer, or a malformed token. |
| `TypeError` | A query in `params`, or an unsupported keyword argument. |

### Example {#laliganacional_roster-example}

```python
laliganacional_roster(club_id=46, league='laliga', team_id=112566)
```
