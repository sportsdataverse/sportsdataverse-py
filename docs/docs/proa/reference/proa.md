---
title: ProA (Germany) — BARMER 2. Basketball Bundesliga ProA site (2basketballbundesliga.de, Germany)
sidebar_label: BARMER 2. Basketball Bundesliga ProA site (2basketballbundesliga.de, Germany)
description: "ProA (Germany) — BARMER 2. Basketball Bundesliga ProA site (2basketballbundesliga.de, Germany) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 10
toc_max_heading_level: 2
---
# ProA (Germany) — BARMER 2. Basketball Bundesliga ProA site (2basketballbundesliga.de, Germany)

`sportsdataverse.basketball.proa` — 12 endpoints.

> **Note:** The site's schedules, box scores, plays and shots go back to 2014-15.

> **Note:** A game wrapper reads one game with six requests, at least 2 seconds apart on each host. To get several frames of one game, call one wrapper with `return_parsed=False` and give the raw game to the other `parse_proa_*` functions.

> **Note:** `proa_roster` and `proa_team_players` read the same page, and so do `proa_player` and `proa_player_games`.

> **Note:** The game wrappers also take a ProB game id; the ProB schedule and standings are not covered.

**See also** (this API family):

- [BARMER 2. Basketball Bundesliga](https://www.2basketballbundesliga.de) — the league site these wrappers read
- [hoopR](https://hoopR.sportsdataverse.org) — SportsDataverse men's basketball (R)

## proa_game

The header of one finished ProA game: teams, final score, date, coaches, venue.

**Endpoint URL:** `GET https://live.2basketballbundesliga.de/init/{game_id}`

**Valid URL:** [https://live.2basketballbundesliga.de/init/2005820](https://live.2basketballbundesliga.de/init/2005820)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `game_id` | `game_id` |  | `Y` |  | Required. The site's game id, e.g. 2005820: ``game_id`` in proa_schedule. |

### Returns {#proa_game-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | The site's game id, one number range for ProA, ProB and BBL-Pokal games. |
| `season` | Int64 | Season END year (2027 = 2026-27). |
| `league` | String | Competition as the site labels it: ProA, BBL-Pokal, or ProB Nord / ProB Süd for a ProB game id. |
| `round` | String | Competition round as the site labels it, in German (Hauptrunde = regular season). |
| `round_no` | Int64 | Matchday within the round. |
| `date` | Date | Date of the game in Germany. |
| `time` | String | Tip-off, German local time, HH:MM. |
| `home_team_id` | Int64 | The site's id of the home team. |
| `home_team` | String | Name of the home team. |
| `home_abbr` | String | Three-letter code of the home team. |
| `home_score` | Int64 | Points of the home team, overtime included. |
| `away_team_id` | Int64 | The site's id of the away team. |
| `away_team` | String | Name of the away team. |
| `away_abbr` | String | Three-letter code of the away team. |
| `away_score` | Int64 | Points of the away team, overtime included. |
| `periods` | Int64 | Periods played: 4, plus one for each overtime. |
| `home_coach_id` | Int64 | The site's person id of the home head coach. |
| `home_coach` | String | Home head coach's name. |
| `away_coach_id` | Int64 | The site's person id of the away head coach. |
| `away_coach` | String | Away head coach's name. |
| `venue_id` | Int64 | The site's id of the arena; null before 2025-26. |
| `venue` | String | Arena name; null before 2025-26. |
| `city` | String | City of the arena; null before 2025-26. |
| `capacity` | Int64 | Seats and standing places of the arena; null before 2025-26. |
| `officials` | String | Names of the game's officials, separated by semicolons; null before 2025-26. |

**`return_parsed=False`** — the raw record (`dict`): for a game `{'game_id', 'init', 'info', 'history'}`, the site's two JSON answers and its list of event arrays; for a page its rows as text and numbers.

### Raises {#proa_game-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (an unknown id, a season it does not offer, a game without live data, a team without a roster that season). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (another game, season, team or player, an unfinished game, a history cut short, layout drift). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#proa_game-example}

```python
proa_game(game_id=2005820)
```

## proa_periods

Points per period of one finished ProA game.

**Endpoint URL:** `GET https://live.2basketballbundesliga.de/init/{game_id}`

**Valid URL:** [https://live.2basketballbundesliga.de/init/2005820](https://live.2basketballbundesliga.de/init/2005820)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `game_id` | `game_id` |  | `Y` |  | Required. The site's game id, e.g. 2005820: ``game_id`` in proa_schedule. |

### Returns {#proa_periods-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | The site's game id, one number range for ProA, ProB and BBL-Pokal games. |
| `season` | Int64 | Season END year (2027 = 2026-27). |
| `league` | String | Competition as the site labels it: ProA, BBL-Pokal, or ProB Nord / ProB Süd for a ProB game id. |
| `period` | Int64 | Period number: 1-4 are quarters, 5 and up overtimes. |
| `home_points` | Int64 | Points of the home team in the period (not cumulative). |
| `away_points` | Int64 | Points of the away team in the period (not cumulative). |

**`return_parsed=False`** — the raw record (`dict`): for a game `{'game_id', 'init', 'info', 'history'}`, the site's two JSON answers and its list of event arrays; for a page its rows as text and numbers.

### Raises {#proa_periods-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (an unknown id, a season it does not offer, a game without live data, a team without a roster that season). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (another game, season, team or player, an unfinished game, a history cut short, layout drift). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#proa_periods-example}

```python
proa_periods(game_id=2005820)
```

## proa_box_players

The player box score of one finished ProA game.

**Endpoint URL:** `GET https://live.2basketballbundesliga.de/init/{game_id}`

**Valid URL:** [https://live.2basketballbundesliga.de/init/2005820](https://live.2basketballbundesliga.de/init/2005820)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `game_id` | `game_id` |  | `Y` |  | Required. The site's game id, e.g. 2005820: ``game_id`` in proa_schedule. |

### Returns {#proa_box_players-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | The site's game id, one number range for ProA, ProB and BBL-Pokal games. |
| `season` | Int64 | Season END year (2027 = 2026-27). |
| `league` | String | Competition as the site labels it: ProA, BBL-Pokal, or ProB Nord / ProB Süd for a ProB game id. |
| `side` | String | Team's side in the game: home or away. |
| `team_id` | Int64 | The site's team id, the same in every season. |
| `player_id` | Int64 | The site's player id, the same in every season and on every page. Null when the site credits no player. |
| `player_name` | String | Player's full name. |
| `jersey` | Int64 | Jersey number, as the site lists it. |
| `starter` | Boolean | Whether the player was in the first five; null where the site lists no full five for the team. |
| `minutes` | String | Playing time, mm:ss. |
| `seconds` | Int64 | Playing time in seconds; 0 for a player who did not play. |
| `points` | Int64 | Points scored in the game. |
| `fg_made` | Int64 | Field goals made (twos and threes). |
| `fg_att` | Int64 | Field goals attempted (twos and threes). |
| `fg2_made` | Int64 | Two-pointers made. |
| `fg2_att` | Int64 | Two-pointers attempted. |
| `fg2_pct` | Float64 | Two-point percentage, 0-100, as the site rounds it; null without an attempt. |
| `fg3_made` | Int64 | Three-pointers made. |
| `fg3_att` | Int64 | Three-pointers attempted. |
| `fg3_pct` | Float64 | Three-point percentage, 0-100, as the site rounds it; null without an attempt. |
| `ft_made` | Int64 | Free throws made. |
| `ft_att` | Int64 | Free throws attempted. |
| `ft_pct` | Float64 | Free-throw percentage, 0-100, as the site rounds it; null without an attempt. |
| `reb_def` | Int64 | Defensive rebounds; null in 2014-15 and 2015-16. |
| `reb_off` | Int64 | Offensive rebounds; null in 2014-15 and 2015-16. |
| `reb_tot` | Int64 | Total rebounds. |
| `assists` | Int64 | Assists credited. |
| `steals` | Int64 | Steals credited. |
| `turnovers` | Int64 | Turnovers, offensive fouls included. |
| `blocks` | Int64 | Opponents' shots blocked. |
| `fouls` | Int64 | Fouls committed. |

**`return_parsed=False`** — the raw record (`dict`): for a game `{'game_id', 'init', 'info', 'history'}`, the site's two JSON answers and its list of event arrays; for a page its rows as text and numbers.

### Raises {#proa_box_players-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (an unknown id, a season it does not offer, a game without live data, a team without a roster that season). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (another game, season, team or player, an unfinished game, a history cut short, layout drift). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#proa_box_players-example}

```python
proa_box_players(game_id=2005820)
```

## proa_box_teams

The team box score of one finished ProA game.

**Endpoint URL:** `GET https://live.2basketballbundesliga.de/init/{game_id}`

**Valid URL:** [https://live.2basketballbundesliga.de/init/2005820](https://live.2basketballbundesliga.de/init/2005820)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `game_id` | `game_id` |  | `Y` |  | Required. The site's game id, e.g. 2005820: ``game_id`` in proa_schedule. |

### Returns {#proa_box_teams-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | The site's game id, one number range for ProA, ProB and BBL-Pokal games. |
| `season` | Int64 | Season END year (2027 = 2026-27). |
| `league` | String | Competition as the site labels it: ProA, BBL-Pokal, or ProB Nord / ProB Süd for a ProB game id. |
| `side` | String | Team's side in the game: home or away. |
| `team_id` | Int64 | The site's team id, the same in every season. |
| `team` | String | Team name as the site writes it for that season. |
| `points` | Int64 | Points scored in the game. |
| `fg_made` | Int64 | Field goals made (twos and threes). |
| `fg_att` | Int64 | Field goals attempted (twos and threes). |
| `fg2_made` | Int64 | Two-pointers made. |
| `fg2_att` | Int64 | Two-pointers attempted. |
| `fg2_pct` | Float64 | Two-point percentage, 0-100, as the site rounds it; null without an attempt. |
| `fg3_made` | Int64 | Three-pointers made. |
| `fg3_att` | Int64 | Three-pointers attempted. |
| `fg3_pct` | Float64 | Three-point percentage, 0-100, as the site rounds it; null without an attempt. |
| `ft_made` | Int64 | Free throws made. |
| `ft_att` | Int64 | Free throws attempted. |
| `ft_pct` | Float64 | Free-throw percentage, 0-100, as the site rounds it; null without an attempt. |
| `reb_def` | Int64 | Defensive rebounds, team rebounds included. |
| `reb_off` | Int64 | Offensive rebounds, team rebounds included. |
| `reb_tot` | Int64 | Total rebounds, team rebounds included. |
| `assists` | Int64 | Assists, summed over the team's players (the site sends no team figure). |
| `steals` | Int64 | Steals credited. |
| `turnovers` | Int64 | Turnovers, offensive fouls and team turnovers included. |
| `blocks` | Int64 | Opponents' shots blocked. |
| `fouls` | Int64 | Fouls committed, technical fouls of the coach and bench included. |

**`return_parsed=False`** — the raw record (`dict`): for a game `{'game_id', 'init', 'info', 'history'}`, the site's two JSON answers and its list of event arrays; for a page its rows as text and numbers.

### Raises {#proa_box_teams-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (an unknown id, a season it does not offer, a game without live data, a team without a roster that season). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (another game, season, team or player, an unfinished game, a history cut short, layout drift). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#proa_box_teams-example}

```python
proa_box_teams(game_id=2005820)
```

## proa_pbp

The play-by-play of one finished ProA game, with the points of every play.

**Endpoint URL:** `GET https://live.2basketballbundesliga.de/init/{game_id}`

**Valid URL:** [https://live.2basketballbundesliga.de/init/2005820](https://live.2basketballbundesliga.de/init/2005820)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `game_id` | `game_id` |  | `Y` |  | Required. The site's game id, e.g. 2005820: ``game_id`` in proa_schedule. |

### Returns {#proa_pbp-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | The site's game id, one number range for ProA, ProB and BBL-Pokal games. |
| `season` | Int64 | Season END year (2027 = 2026-27). |
| `league` | String | Competition as the site labels it: ProA, BBL-Pokal, or ProB Nord / ProB Süd for a ProB game id. |
| `seq` | Int64 | Order of the row within the game, from 1, as the site sends the plays. |
| `play_id` | Int64 | The site's number of the play within the game; numbers of plays it took back are missing, and a period mark can have the number of a play. |
| `period` | Int64 | Period number: 1-4 are quarters, 5 and up overtimes. |
| `clock` | String | Time left in the period, mm:ss. |
| `seconds_left` | Int64 | Seconds left in the period, counting down from 600 (300 in overtime). |
| `home_score` | Int64 | Home team's running score after the play, as the site gives it. |
| `away_score` | Int64 | Away team's running score after the play, as the site gives it. |
| `side` | String | home or away; null on a period mark and on a play of no team. |
| `team_id` | Int64 | The site's team id, the same in every season. |
| `player_id` | Int64 | The site's player id, the same in every season and on every page. Null when the site credits no player. |
| `player_name` | String | Player's full name. |
| `event` | String | Typed event, e.g. two_made, free_throw_missed, rebound_defensive, turnover, substitution, period_end. Null on a play that the site left without a kind. |
| `qualifier` | String | Detail of the event: shot type, free-throw number, turnover or foul kind, or team. |
| `points` | Int64 | Points the play scored: 1, 2 or 3 for a made shot, else 0. |
| `related_player_id` | Int64 | Second player: the passer on a made field goal or free throw, the player coming in on a substitution, at times a teammate on a jump ball won. |
| `related_player_name` | String | Name of the second player. |
| `free_throws_awarded` | Int64 | Free throws the foul gave the other team; null on other events. |
| `info1` | Int64 | The site's first detail code of the play, raw (named in qualifier where the meaning is known). |
| `info2` | Int64 | The site's second detail code of the play, raw. |
| `info3` | Int64 | The site's third detail code of the play, raw; the running team-foul count on a foul. |

**`return_parsed=False`** — the raw record (`dict`): for a game `{'game_id', 'init', 'info', 'history'}`, the site's two JSON answers and its list of event arrays; for a page its rows as text and numbers.

### Raises {#proa_pbp-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (an unknown id, a season it does not offer, a game without live data, a team without a roster that season). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (another game, season, team or player, an unfinished game, a history cut short, layout drift). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#proa_pbp-example}

```python
proa_pbp(game_id=2005820)
```

## proa_shots

Every field-goal attempt of one finished ProA game with its position, except a play the site left without a kind.

**Endpoint URL:** `GET https://live.2basketballbundesliga.de/init/{game_id}`

**Valid URL:** [https://live.2basketballbundesliga.de/init/2005820](https://live.2basketballbundesliga.de/init/2005820)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `game_id` | `game_id` |  | `Y` |  | Required. The site's game id, e.g. 2005820: ``game_id`` in proa_schedule. |

### Returns {#proa_shots-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | The site's game id, one number range for ProA, ProB and BBL-Pokal games. |
| `season` | Int64 | Season END year (2027 = 2026-27). |
| `league` | String | Competition as the site labels it: ProA, BBL-Pokal, or ProB Nord / ProB Süd for a ProB game id. |
| `play_id` | Int64 | The site's number of the play within the game; numbers of plays it took back are missing, and a period mark can have the number of a play. |
| `period` | Int64 | Period number: 1-4 are quarters, 5 and up overtimes. |
| `clock` | String | Time left in the period, mm:ss. |
| `seconds_left` | Int64 | Seconds left in the period, counting down from 600 (300 in overtime). |
| `side` | String | Team's side in the game: home or away; null on a missed shot that the site gives no valid team. |
| `team_id` | Int64 | The site's team id, the same in every season. |
| `player_id` | Int64 | The site's player id, the same in every season and on every page. Null when the site credits no player. |
| `player_name` | String | Player's full name. |
| `shot_value` | Int64 | Points the shot is worth: 2 or 3. |
| `shot_type` | String | jump_shot, layup, dunk, alley_oop or tip_in; null when the site names none. |
| `made` | Boolean | Whether the shot went in. |
| `blocked` | Boolean | Whether the missed shot was blocked. |
| `assist_player_id` | Int64 | The site's id of the passer on a made shot; null when unassisted. |
| `assist_player_name` | String | Name of the passer on a made shot. |
| `x` | Int64 | Position along the baseline, in the units of the drawing the shot was entered on. |
| `y` | Int64 | Distance from the baseline, in the units of the drawing the shot was entered on. |
| `canvas_width` | Int64 | Width of that drawing, 280 or 470, worked out per game from where the threes lie; 15 m of floor. |

**`return_parsed=False`** — the raw record (`dict`): for a game `{'game_id', 'init', 'info', 'history'}`, the site's two JSON answers and its list of event arrays; for a page its rows as text and numbers.

### Raises {#proa_shots-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (an unknown id, a season it does not offer, a game without live data, a team without a roster that season). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (another game, season, team or player, an unfinished game, a history cut short, layout drift). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#proa_shots-example}

```python
proa_shots(game_id=2005820)
```

## proa_schedule

The games the site lists for one ProA season with ids and scores, playoffs and BBL-Pokal games included. A game that was awarded or never played can be missing.

**Endpoint URL:** `POST https://www.2basketballbundesliga.de/spielplan/`

**Example request:** `curl -X POST 'https://www.2basketballbundesliga.de/spielplan/' -d 'season=2027'`

| API Parameter | Python | In | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|:---:|---|
| `season` | `season` | body |  | `Y` |  | Required. Season END year (2027 = 2026-27). The site's first season is 2014-15 (``season=2015``). |

### Returns {#proa_schedule-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | The site's game id for the game wrappers; null for a game without a result. |
| `season` | Int64 | Season END year (2027 = 2026-27). |
| `stage` | String | regular, playoffs or cup (a BBL-Pokal game listed with the ProA season). |
| `round` | String | Round or matchday heading as the site writes it, in German. |
| `group` | String | Group of the game where the site has groups (the 2020-21 season), else null. |
| `date` | Date | Date of the game in Germany; null when none is set. |
| `time` | String | Tip-off, German local time, HH:MM. |
| `home_team_id` | Int64 | The site's id of the home team. |
| `home_team` | String | Name of the home team. |
| `home_score` | Int64 | Points of the home team; null without a result. |
| `away_team_id` | Int64 | The site's id of the away team. |
| `away_team` | String | Name of the away team. |
| `away_score` | Int64 | Points of the away team; null without a result. |

**`return_parsed=False`** — the raw record (`dict`): for a game `{'game_id', 'init', 'info', 'history'}`, the site's two JSON answers and its list of event arrays; for a page its rows as text and numbers.

### Raises {#proa_schedule-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (an unknown id, a season it does not offer, a game without live data, a team without a roster that season). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (another game, season, team or player, an unfinished game, a history cut short, layout drift). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#proa_schedule-example}

```python
proa_schedule(season=2027)
```

## proa_standings

The ProA standings of one season.

**Endpoint URL:** `POST https://www.2basketballbundesliga.de/tabelle-proa/`

**Example request:** `curl -X POST 'https://www.2basketballbundesliga.de/tabelle-proa/' -d 'season=2027'`

| API Parameter | Python | In | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|:---:|---|
| `season` | `season` | body |  | `Y` |  | Required. Season END year (2027 = 2026-27). The site's first season is 2014-15 (``season=2015``). |

### Returns {#proa_standings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season END year (2027 = 2026-27). |
| `table` | String | Heading of the table, in German (Hauptrunde = regular season). |
| `rank` | Int64 | Place in the table. |
| `team_id` | Int64 | The site's team id, the same in every season. |
| `team` | String | Team name as the site writes it for that season. |
| `marked` | Boolean | Whether the site puts an asterisk after the team's name (a note on its table points). |
| `games` | Int64 | Games played, the site's own figure; it can differ from wins plus losses (30 for every team in 2020-21). |
| `wins` | Int64 | Number of games won. |
| `losses` | Int64 | Number of games lost. |
| `table_points` | Int64 | Table points; null where the table has no such column. |
| `points_for` | Int64 | Points scored in all games. |
| `points_against` | Int64 | Points allowed in all games. |
| `point_diff` | Int64 | Points scored minus points allowed. |
| `home_record` | String | Home record, wins-losses. |
| `away_record` | String | Away record, wins-losses. |
| `last_10` | String | Record in the last ten games, wins-losses. |
| `streak` | Int64 | Current streak: positive for wins, negative for losses. |

**`return_parsed=False`** — the raw record (`dict`): for a game `{'game_id', 'init', 'info', 'history'}`, the site's two JSON answers and its list of event arrays; for a page its rows as text and numbers.

### Raises {#proa_standings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (an unknown id, a season it does not offer, a game without live data, a team without a roster that season). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (another game, season, team or player, an unfinished game, a history cut short, layout drift). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#proa_standings-example}

```python
proa_standings(season=2027)
```

## proa_roster

The players and coaches of one ProA team in one season.

**Endpoint URL:** `POST https://www.2basketballbundesliga.de/teams/kader/{team_id}/`

**Example request:** `curl -X POST 'https://www.2basketballbundesliga.de/teams/kader/421/' -d 'season=2027'`

| API Parameter | Python | In | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|:---:|---|
| `team_id` | `team_id` | path |  | `Y` |  | Required. The site's team id, e.g. 421 (GIESSEN 46ers): a team id in proa_schedule or proa_standings. |
| `season` | `season` | body |  | `Y` |  | Required. Season END year (2027 = 2026-27). The site's first season is 2014-15 (``season=2015``). |

### Returns {#proa_roster-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season END year (2027 = 2026-27). |
| `team_id` | Int64 | The site's team id, the same in every season. |
| `role` | String | player or staff (a coach). |
| `player_id` | Int64 | The site's person id; coaches have ids of the same kind. |
| `jersey` | Int64 | Jersey number, as the site lists it. |
| `first_name` | String | Given name or names. |
| `last_name` | String | Family name, without the site's asterisk. |
| `position` | String | Position as the site writes it (PG, SG, SF, PF, C); a coach's role for staff. |
| `birth_date` | Date | Birth date of the person. |
| `height_cm` | Int64 | Height in centimeters. |
| `nationality` | String | Nationality as a German country name. |
| `nationality_code` | String | Two-letter country code of the nationality's flag. |
| `marked` | Boolean | Whether the site puts an asterisk after the name. |
| `last_club` | String | The person's previous club as the site gives it. |

**`return_parsed=False`** — the raw record (`dict`): for a game `{'game_id', 'init', 'info', 'history'}`, the site's two JSON answers and its list of event arrays; for a page its rows as text and numbers.

### Raises {#proa_roster-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (an unknown id, a season it does not offer, a game without live data, a team without a roster that season). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (another game, season, team or player, an unfinished game, a history cut short, layout drift). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#proa_roster-example}

```python
proa_roster(season=2027, team_id=421)
```

## proa_team_players

Season totals of one ProA team's players (regular season).

**Endpoint URL:** `POST https://www.2basketballbundesliga.de/teams/kader/{team_id}/`

**Example request:** `curl -X POST 'https://www.2basketballbundesliga.de/teams/kader/421/' -d 'season=2027'`

| API Parameter | Python | In | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|:---:|---|
| `team_id` | `team_id` | path |  | `Y` |  | Required. The site's team id, e.g. 421 (GIESSEN 46ers): a team id in proa_schedule or proa_standings. |
| `season` | `season` | body |  | `Y` |  | Required. Season END year (2027 = 2026-27). The site's first season is 2014-15 (``season=2015``). |

### Returns {#proa_team_players-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season END year (2027 = 2026-27). |
| `team_id` | Int64 | The site's team id, the same in every season. |
| `round` | String | Round the totals cover, in German (Hauptrunde = regular season). |
| `player_id` | Int64 | The site's player id; null where the totals do not link the player. |
| `player_name` | String | Player's full name; null where the site leaves it out. |
| `jersey` | Int64 | Jersey number, as the site lists it. |
| `games` | Int64 | Number of games played. |
| `minutes` | String | Playing time over the season, mm:ss. |
| `points` | Int64 | Points scored over the season. |
| `fg_made` | Int64 | Field goals made (twos and threes). |
| `fg_att` | Int64 | Field goals attempted (twos and threes). |
| `fg2_made` | Int64 | Two-pointers made. |
| `fg2_att` | Int64 | Two-pointers attempted. |
| `fg3_made` | Int64 | Three-pointers made. |
| `fg3_att` | Int64 | Three-pointers attempted. |
| `ft_made` | Int64 | Free throws made. |
| `ft_att` | Int64 | Free throws attempted. |
| `reb_def` | Int64 | Defensive rebounds; null where the site has no split (2014-15). |
| `reb_off` | Int64 | Offensive rebounds; null where the site has no split (2014-15). |
| `reb_tot` | Int64 | Total rebounds. |
| `assists` | Int64 | Assists credited. |
| `steals` | Int64 | Steals credited. |
| `turnovers` | Int64 | Turnovers, offensive fouls included. |
| `blocks` | Int64 | Opponents' shots blocked. |
| `fouls` | Int64 | Fouls committed. |
| `efficiency` | Int64 | The site's efficiency rating (its EFF column). |
| `plus_minus` | Int64 | Point difference while on court (the site's +/- column). |

**`return_parsed=False`** — the raw record (`dict`): for a game `{'game_id', 'init', 'info', 'history'}`, the site's two JSON answers and its list of event arrays; for a page its rows as text and numbers.

### Raises {#proa_team_players-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (an unknown id, a season it does not offer, a game without live data, a team without a roster that season). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (another game, season, team or player, an unfinished game, a history cut short, layout drift). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#proa_team_players-example}

```python
proa_team_players(season=2027, team_id=421)
```

## proa_player

The profile of one ProA player, with the clubs of the career.

**Endpoint URL:** `POST https://www.2basketballbundesliga.de/teams/kader/spieler/{player_id}/`

**Example request:** `curl -X POST 'https://www.2basketballbundesliga.de/teams/kader/spieler/57676/' -d 'season=2026'`

| API Parameter | Python | In | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|:---:|---|
| `player_id` | `player_id` | path |  | `Y` |  | Required. The site's player id, e.g. 57676: ``player_id`` in proa_roster or proa_box_players. |
| `season` | `season` | body |  | `Y` |  | Required. Season END year (2027 = 2026-27). The site's first season is 2014-15 (``season=2015``). |

### Returns {#proa_player-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season END year (2027 = 2026-27). |
| `player_id` | Int64 | The site's player id, the same in every season and on every page. Null when the site credits no player. |
| `team` | String | Team name as the site writes it for that season. |
| `jersey` | Int64 | Jersey number, as the site lists it. |
| `first_name` | String | Given name or names. |
| `last_name` | String | Family name, without the site's asterisk. |
| `position` | String | Position as the site writes it (PG, SG, SF, PF, C); a coach's role for staff. |
| `birth_date` | Date | Birth date of the person. |
| `height_cm` | Int64 | Height in centimeters. |
| `nationality` | String | Nationality as a German country name. |
| `nationality_code` | String | Two-letter country code of the nationality's flag. |
| `at_club_since` | Date | First day at the current club. |
| `career` | String | Clubs of the career with their dates and country codes, newest first, separated by semicolons. |

**`return_parsed=False`** — the raw record (`dict`): for a game `{'game_id', 'init', 'info', 'history'}`, the site's two JSON answers and its list of event arrays; for a page its rows as text and numbers.

### Raises {#proa_player-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (an unknown id, a season it does not offer, a game without live data, a team without a roster that season). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (another game, season, team or player, an unfinished game, a history cut short, layout drift). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#proa_player-example}

```python
proa_player(player_id=57676, season=2026)
```

## proa_player_games

The game log of one ProA player for one season.

**Endpoint URL:** `POST https://www.2basketballbundesliga.de/teams/kader/spieler/{player_id}/`

**Example request:** `curl -X POST 'https://www.2basketballbundesliga.de/teams/kader/spieler/57676/' -d 'season=2026'`

| API Parameter | Python | In | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|:---:|---|
| `player_id` | `player_id` | path |  | `Y` |  | Required. The site's player id, e.g. 57676: ``player_id`` in proa_roster or proa_box_players. |
| `season` | `season` | body |  | `Y` |  | Required. Season END year (2027 = 2026-27). The site's first season is 2014-15 (``season=2015``). |

### Returns {#proa_player_games-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season END year (2027 = 2026-27). |
| `player_id` | Int64 | The site's player id, the same in every season and on every page. Null when the site credits no player. |
| `round_code` | String | HR regular season, PO playoffs, null for a BBL-Pokal game. |
| `round_no` | Int64 | Matchday within the round. |
| `date` | Date | Date of the game in Germany. |
| `side` | String | home or away, the player's team. |
| `opponent_abbr` | String | Three-letter code of the opponent. |
| `home_score` | Int64 | Points of the home team, overtime included. |
| `away_score` | Int64 | Points of the away team, overtime included. |
| `minutes` | String | Playing time, mm:ss. |
| `points` | Int64 | Points scored in the game. |
| `fg_made` | Int64 | Field goals made (twos and threes). |
| `fg_att` | Int64 | Field goals attempted (twos and threes). |
| `fg2_made` | Int64 | Two-pointers made. |
| `fg2_att` | Int64 | Two-pointers attempted. |
| `fg3_made` | Int64 | Three-pointers made. |
| `fg3_att` | Int64 | Three-pointers attempted. |
| `ft_made` | Int64 | Free throws made. |
| `ft_att` | Int64 | Free throws attempted. |
| `reb_def` | Int64 | Defensive rebounds. |
| `reb_off` | Int64 | Offensive rebounds. |
| `reb_tot` | Int64 | Total rebounds. |
| `assists` | Int64 | Assists credited. |
| `steals` | Int64 | Steals credited. |
| `turnovers` | Int64 | Turnovers, offensive fouls included. |
| `blocks` | Int64 | Opponents' shots blocked. |
| `fouls` | Int64 | Fouls committed. |
| `efficiency` | Int64 | The site's efficiency rating (its EFF column). |
| `plus_minus` | Int64 | Point difference while on court (the site's +/- column). |

**`return_parsed=False`** — the raw record (`dict`): for a game `{'game_id', 'init', 'info', 'history'}`, the site's two JSON answers and its list of event arrays; for a page its rows as text and numbers.

### Raises {#proa_player_games-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (an unknown id, a season it does not offer, a game without live data, a team without a roster that season). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (another game, season, team or player, an unfinished game, a history cut short, layout drift). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#proa_player_games-example}

```python
proa_player_games(player_id=57676, season=2026)
```
