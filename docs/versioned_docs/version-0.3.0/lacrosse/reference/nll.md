---
title: Lacrosse — National Lacrosse League stats feed (nllstatsapp.aordev.com; runtime only, no key)
sidebar_label: National Lacrosse League stats feed (nllstatsapp.aordev.com; runtime only, no key)
description: "Lacrosse — National Lacrosse League stats feed (nllstatsapp.aordev.com; runtime only, no key) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 11
toc_max_heading_level: 2
---
# Lacrosse — National Lacrosse League stats feed (nllstatsapp.aordev.com; runtime only, no key)

`sportsdataverse.lacrosse` — 9 endpoints.

> **Note:** Runtime only: each call sends one GET to the feed behind nll.com, which is undocumented. sdv-py publishes no data from it and ships no bulk tooling. Requests from one process are spaced at least a second apart. No key.

> **Note:** The five `nll_match*` functions read the same answer: with `return_parsed=False` one call gives all of it. The feed gives the time of every goal and penalty; the other statistics are match totals. Goals, penalties and player statistics start with the season ending 2023: for an older match those three functions return no rows, and the score and team statistics are still there.

> **Note:** Team, player and match ids are the league's own, not ESPN's.

**See also** (this API family):

- [National Lacrosse League](https://www.nll.com/) — schedule, standings and statistics
- [espn_lacrosse_scoreboard](https://py.sportsdataverse.org/docs/lacrosse/) — ESPN's scoreboards, the NLL included (`league="nll"`)

## nll_schedule

A season's matches: start time, venue, teams, score and status.

**Endpoint URL:** `GET https://nllstatsapp.aordev.com/`

**Valid URL:** [https://nllstatsapp.aordev.com/?data_type=schedule&phase=PO&season_id=225&mode=full](https://nllstatsapp.aordev.com/?data_type=schedule&phase=PO&season_id=225&mode=full)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  |  | `Y` | Season, named by the year it ends in (2027 is 2026-27); omitted, the season in progress. The feed has 1999, 2001 to 2004, 2006 to 2008, 2014, 2017 to 2020 and 2022 onward. |
| `phase` | `phase` |  |  | `Y` | ``REG`` for the regular season or ``PO`` for the playoffs. |
| `week` | `week` |  |  | `Y` | One week of the season; omitted, all of them. Weeks run on into the playoffs, and a week without matches raises ``NoDataError``. |

### Returns {#nll_schedule-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends in (2027 is 2026-27). |
| `phase` | String | Part of the season: `REG` for the regular season, `PO` for the playoffs. |
| `week` | Int64 | Week of the season, counted on through the playoffs. |
| `week_name` | String | Name of the week or playoff round, as nll.com shows it. |
| `match_id` | Int64 | The league's id for the match. |
| `match_type` | String | Kind of match, such as Regular Season or Quarter Final. |
| `start_time` | Datetime | Start time in UTC. Some early seasons store placeholder or morning times. |
| `start_time_local` | Datetime | Start time at the venue; missing in some early seasons. |
| `venue_id` | Int64 | The league's id for the venue. |
| `venue` | String | Name of the venue, as it is called now. |
| `time_zone` | String | Time zone of the venue. |
| `home_team_id` | Int64 | The league's id for the home team. |
| `home_team` | String | Full name of the home team. |
| `home_code` | String | Short code of the home team. |
| `home_score` | Int64 | Goals the home team has scored. |
| `away_team_id` | Int64 | The league's id for the away team. |
| `away_team` | String | Full name of the away team. |
| `away_code` | String | Short code of the away team. |
| `away_score` | Int64 | Goals the away team has scored. |
| `status` | String | State of the match, such as Complete. |
| `period` | Int64 | Quarter of the match; overtime counts on from 5. |
| `winner_id` | Int64 | Team id of the winner; null until the match is over. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nll_schedule-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The feed has no such season, phase, week or match. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `phase`, or an argument the feed rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#nll_schedule-example}

```python
nll_schedule(phase='PO', season=2026)
```

## nll_standings

A regular season's table: wins, losses, and goals for and against.

**Endpoint URL:** `GET https://nllstatsapp.aordev.com/`

**Valid URL:** [https://nllstatsapp.aordev.com/?data_type=standings&season_id=225](https://nllstatsapp.aordev.com/?data_type=standings&season_id=225)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  |  | `Y` | Season, named by the year it ends in (2027 is 2026-27); omitted, the season in progress. The feed has 1999, 2001 to 2004, 2006 to 2008, 2014, 2017 to 2020 and 2022 onward. |

### Returns {#nll_standings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends in (2027 is 2026-27). |
| `position` | Int64 | Place in the table, first is 1. |
| `team_id` | Int64 | The league's id for the team. |
| `team` | String | Name of the team, as the feed gives it. |
| `clinch` | String | What the team has clinched, as the feed marks it (such as y); null when nothing. |
| `games_played` | Int64 | Matches the team has played. |
| `wins` | Int64 | Matches the team has won. |
| `losses` | Int64 | Matches the team has lost. |
| `win_percentage` | Float64 | Share of matches won, from 0 to 1. |
| `goals_for` | Int64 | Goals the team has scored. |
| `goals_against` | Int64 | Goals the team has allowed. |
| `goal_difference` | Int64 | Goals scored less goals allowed. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nll_standings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The feed has no such season, phase, week or match. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `phase`, or an argument the feed rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#nll_standings-example}

```python
nll_standings(season=2026)
```

## nll_teams

A season's teams: city, nickname, code and first season.

**Endpoint URL:** `GET https://nllstatsapp.aordev.com/`

**Valid URL:** [https://nllstatsapp.aordev.com/?data_type=teams&season_id=225](https://nllstatsapp.aordev.com/?data_type=teams&season_id=225)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  |  | `Y` | Season, named by the year it ends in (2027 is 2026-27); omitted, the season in progress. The feed has 1999, 2001 to 2004, 2006 to 2008, 2014, 2017 to 2020 and 2022 onward. |

### Returns {#nll_teams-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends in (2027 is 2026-27). |
| `team_id` | Int64 | The league's id for the team. |
| `team` | String | Name of the team, as the feed gives it. |
| `city` | String | City or region the team is named for. |
| `nickname` | String | Team's nickname, without its city. |
| `code` | String | Short code of the team. |
| `first_season` | Int64 | First season the feed gives for the team; null when it has none. |
| `website` | String | Address of the team's site. |
| `logo` | String | Address of the team's logo image. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nll_teams-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The feed has no such season, phase, week or match. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `phase`, or an argument the feed rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#nll_teams-example}

```python
nll_teams(season=2026)
```

## nll_players

A season's players: team, position, size, birth date and hometown.

**Endpoint URL:** `GET https://nllstatsapp.aordev.com/`

**Valid URL:** [https://nllstatsapp.aordev.com/?data_type=players&team_id=540&season_id=225](https://nllstatsapp.aordev.com/?data_type=players&team_id=540&season_id=225)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  |  | `Y` | Season, named by the year it ends in (2027 is 2026-27); omitted, the season in progress. The feed has 1999, 2001 to 2004, 2006 to 2008, 2014, 2017 to 2020 and 2022 onward. |
| `team_id` | `team_id` |  |  | `Y` | Team id, from ``nll_teams``, for one roster; omitted, the whole league. |

### Returns {#nll_players-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends in (2027 is 2026-27). |
| `player_id` | Int64 | The league's id for the player. |
| `player` | String | Full name of the player. |
| `first_name` | String | First name of the player. |
| `last_name` | String | Last name of the player. |
| `team_id` | Int64 | The league's id for the team. |
| `team_code` | String | Short code of the player's team. |
| `jersey_number` | Int64 | Number the player wears. |
| `position` | String | Playing position, as a letter code (such as F, D, T or G). |
| `role` | String | Role of the person on the roster, such as Player. |
| `shoots` | String | Hand the player shoots with, `L` or `R`. |
| `height` | String | Height in feet and inches, as the feed writes it. |
| `height_inches` | Int64 | Height in inches. |
| `weight_pounds` | Int64 | Weight in pounds. |
| `birth_date` | Date | Date of birth of the player. |
| `hometown` | String | Where the player is from. |
| `rookie_or_veteran` | String | The feed's rookie or veteran mark; often missing. |
| `matches` | Int64 | Matches the player has played. |
| `headshot` | String | Address of the player's photo. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nll_players-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The feed has no such season, phase, week or match. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `phase`, or an argument the feed rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#nll_players-example}

```python
nll_players(season=2026, team_id=540)
```

## nll_match

One match: teams, score, venue, status and attendance.

**Endpoint URL:** `GET https://nllstatsapp.aordev.com/`

**Valid URL:** [https://nllstatsapp.aordev.com/?data_type=match&match_id=720098339](https://nllstatsapp.aordev.com/?data_type=match&match_id=720098339)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `match_id` | `match_id` |  | `Y` |  | Match id, from ``nll_schedule``. |

### Returns {#nll_match-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends in (2027 is 2026-27). |
| `match_id` | Int64 | The league's id for the match. |
| `match_type` | String | Kind of match, such as Regular Season or Quarter Final. |
| `competition` | String | Full name of the season's competition. |
| `week` | Int64 | Week of the season, counted on through the playoffs. |
| `start_time` | Datetime | Start time in UTC. Some early seasons store placeholder or morning times. |
| `start_time_local` | Datetime | Start time at the venue; missing in some early seasons. |
| `venue_id` | Int64 | The league's id for the venue. |
| `venue` | String | Name of the venue, as it is called now. |
| `time_zone` | String | Time zone of the venue. |
| `home_team_id` | Int64 | The league's id for the home team. |
| `home_team` | String | Full name of the home team. |
| `home_code` | String | Short code of the home team. |
| `home_score` | Int64 | Goals the home team has scored. |
| `away_team_id` | Int64 | The league's id for the away team. |
| `away_team` | String | Full name of the away team. |
| `away_code` | String | Short code of the away team. |
| `away_score` | Int64 | Goals the away team has scored. |
| `result` | String | Result in words, as the feed writes it. |
| `status` | String | State of the match, such as Complete. |
| `period` | Int64 | Quarter of the match; overtime counts on from 5. |
| `winner_id` | Int64 | Team id of the winner; null until the match is over. |
| `attendance` | Int64 | People at the match; null when the feed has none. |
| `duration` | String | How long the match lasted, as the feed writes it. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nll_match-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The feed has no such season, phase, week or match. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `phase`, or an argument the feed rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#nll_match-example}

```python
nll_match(match_id=720098339)
```

## nll_match_team_stats

Both teams' score by quarter, shots on goal, faceoffs, power plays and penalty minutes.

**Endpoint URL:** `GET https://nllstatsapp.aordev.com/`

**Valid URL:** [https://nllstatsapp.aordev.com/?data_type=match&match_id=720098339](https://nllstatsapp.aordev.com/?data_type=match&match_id=720098339)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `match_id` | `match_id` |  | `Y` |  | Match id, from ``nll_schedule``. |

### Returns {#nll_match_team_stats-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `match_id` | Int64 | The league's id for the match. |
| `home_away` | String | Which side the team was: `home` or `away`. |
| `team_id` | Int64 | The league's id for the team. |
| `team` | String | Name of the team, as the feed gives it. |
| `score` | Int64 | Goals the team scored in the match. |
| `q1` | Int64 | Goals in the first quarter. |
| `q2` | Int64 | Goals in the second quarter. |
| `q3` | Int64 | Goals in the third quarter. |
| `q4` | Int64 | Goals in the fourth quarter. |
| `ot1` | Int64 | Goals in the first overtime; null without one. |
| `ot2` | Int64 | Goals in the second overtime; null without one. |
| `shots_on_goal` | Int64 | Shots on goal in the match. |
| `faceoffs` | Int64 | Faceoffs taken in the match, both teams together. |
| `faceoffs_won` | Int64 | Faceoffs the team won. |
| `power_plays` | Int64 | Power plays the team had. |
| `power_play_goals` | Int64 | Goals the team scored on power plays. |
| `penalty_minutes` | Int64 | Penalty minutes in the match. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nll_match_team_stats-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The feed has no such season, phase, week or match. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `phase`, or an argument the feed rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#nll_match_team_stats-example}

```python
nll_match_team_stats(match_id=720098339)
```

## nll_match_player_stats

Every player's goals, assists, loose balls, turnovers and goalkeeping in one match.

**Endpoint URL:** `GET https://nllstatsapp.aordev.com/`

**Valid URL:** [https://nllstatsapp.aordev.com/?data_type=match&match_id=720098339](https://nllstatsapp.aordev.com/?data_type=match&match_id=720098339)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `match_id` | `match_id` |  | `Y` |  | Match id, from ``nll_schedule``. |

### Returns {#nll_match_player_stats-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `match_id` | Int64 | The league's id for the match. |
| `team_id` | Int64 | The league's id for the team. |
| `player_id` | Int64 | The league's id for the player. |
| `player` | String | Full name of the player. |
| `jersey_number` | Int64 | Number the player wears. |
| `goals` | Int64 | Goals the player scored; null when the feed records none. |
| `assists` | Int64 | Assists by the player; null when the feed records none. |
| `points` | Int64 | Goals plus assists; null when the feed records none. |
| `shots_on_goal` | Int64 | Shots on goal in the match. |
| `loose_balls` | Int64 | Loose balls the player picked up; null when the feed records none. |
| `turnovers` | Int64 | Turnovers by the player; null when the feed records none. |
| `caused_turnovers` | Int64 | Turnovers the player forced; null when the feed records none. |
| `blocked_shots` | Int64 | Shots the player blocked; null when the feed records none. |
| `penalty_minutes` | Int64 | Penalty minutes in the match. |
| `saves` | Int64 | Saves by a goalkeeper; null for the other players. |
| `goals_allowed` | Int64 | Goals a goalkeeper let in; null for the other players. |
| `goalkeeper_seconds` | Int64 | Seconds a goalkeeper played; null for the other players. |
| `goalkeeper_win` | Int64 | 1 when the goalkeeper is credited with the win. |
| `goalkeeper_loss` | Int64 | 1 when the goalkeeper is charged with the loss. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nll_match_player_stats-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The feed has no such season, phase, week or match. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `phase`, or an argument the feed rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#nll_match_player_stats-example}

```python
nll_match_player_stats(match_id=720098339)
```

## nll_match_goals

One match's goals in order: clock, scorer and the score after each.

**Endpoint URL:** `GET https://nllstatsapp.aordev.com/`

**Valid URL:** [https://nllstatsapp.aordev.com/?data_type=match&match_id=720098339](https://nllstatsapp.aordev.com/?data_type=match&match_id=720098339)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `match_id` | `match_id` |  | `Y` |  | Match id, from ``nll_schedule``. |

### Returns {#nll_match_goals-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `match_id` | Int64 | The league's id for the match. |
| `period` | Int64 | Quarter of the match; overtime counts on from 5. |
| `time_remaining` | String | Clock at the time, in minutes and seconds left in the quarter. |
| `team_id` | Int64 | The league's id for the team. |
| `team` | String | Name of the team, as the feed gives it. |
| `player_id` | Int64 | The league's id for the player. |
| `player` | String | Full name of the player. |
| `power_play_goal` | Boolean | Whether the goal came on a power play. |
| `home_score` | Int64 | Goals the home team has scored. |
| `away_score` | Int64 | Goals the away team has scored. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nll_match_goals-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The feed has no such season, phase, week or match. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `phase`, or an argument the feed rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#nll_match_goals-example}

```python
nll_match_goals(match_id=720098339)
```

## nll_match_penalties

One match's penalties in order: clock, player, call and length.

**Endpoint URL:** `GET https://nllstatsapp.aordev.com/`

**Valid URL:** [https://nllstatsapp.aordev.com/?data_type=match&match_id=720098339](https://nllstatsapp.aordev.com/?data_type=match&match_id=720098339)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `match_id` | `match_id` |  | `Y` |  | Match id, from ``nll_schedule``. |

### Returns {#nll_match_penalties-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `match_id` | Int64 | The league's id for the match. |
| `period` | Int64 | Quarter of the match; overtime counts on from 5. |
| `time_remaining` | String | Clock at the time, in minutes and seconds left in the quarter. |
| `team_id` | Int64 | The league's id for the team. |
| `team` | String | Name of the team, as the feed gives it. |
| `player_id` | Int64 | The league's id for the player. |
| `player` | String | Full name of the player. |
| `penalty` | String | What the penalty was called for. |
| `length` | String | Length of the penalty, as the feed writes it. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nll_match_penalties-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The feed has no such season, phase, week or match. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `phase`, or an argument the feed rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#nll_match_penalties-example}

```python
nll_match_penalties(match_id=720098339)
```
