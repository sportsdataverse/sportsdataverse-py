---
title: Volleyball — Major League Volleyball site API (mlvb.com; runtime only, no key)
sidebar_label: Major League Volleyball site API (mlvb.com; runtime only, no key)
description: "Volleyball — Major League Volleyball site API (mlvb.com; runtime only, no key) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 12
toc_max_heading_level: 2
---
# Volleyball — Major League Volleyball site API (mlvb.com; runtime only, no key)

`sportsdataverse.volleyball` — 10 endpoints.

> **Note:** Data from the API behind Major League Volleyball's own site (https://mlvb.com); the league was the Pro Volleyball Federation until 2025. No key. Its terms bar robots, so ask for what you need. sdv-py publishes no data from it: each call reads the site when you run it, one request at a time.

> **Note:** Seasons 2024 on. A season has two ids: `mlv_standings()` takes `schedule_id`, everything else `season_id`. `mlv_seasons()` gives both.

> **Note:** Birth dates and ages are taken out of every answer, the raw one included.

> **Note:** The statistics are Volley Station's. `points` counts every point; `break_points` are those on the own serve and `side_out_points` those on the other club's.

**See also** (this API family):

- [lovb_schedule](https://py.sportsdataverse.org/docs/volleyball/) — the other US indoor league, League One Volleyball
- [Major League Volleyball](https://mlvb.com) — the league

## mlv_seasons

Major League Volleyball seasons, with the ids the other functions take.

**Endpoint URL:** `GET https://mlvb.com/api/schedules`

**Valid URL:** [https://mlvb.com/api/schedules](https://mlvb.com/api/schedules)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#mlv_seasons-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, the calendar year it is played in. |
| `season_id` | Int64 | Season id, as in mlv_seasons(). |
| `schedule_id` | Int64 | Schedule id, as in mlv_seasons(); the one mlv_standings() takes. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mlv_seasons-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mlv_seasons-example}

```python
mlv_seasons()
```

## mlv_teams

Major League Volleyball clubs, past and coming ones, all-star teams and placeholders included.

**Endpoint URL:** `GET https://mlvb.com/api/teams`

**Valid URL:** [https://mlvb.com/api/teams](https://mlvb.com/api/teams)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#mlv_teams-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `team_id` | Int64 | Club id, as in mlv_teams(). |
| `team` | String | Name of the club; the site also lists all-star teams, such as Team Collier, and placeholders, such as No. 1 seed. |
| `abbreviation` | String | Short code of the club. |
| `slug` | String | Text id of the club in the site's links. |
| `color` | String | Color of the club, as a hex code. |
| `text_color` | String | Text color that goes with the club's color, as a hex code. |
| `current_roster_id` | Int64 | Roster id of the newest season the site has a roster for; null for a club yet to play and for a placeholder. |
| `current_season_id` | Int64 | Season id of the newest season the site has the club in; an older one for a past club, null for a placeholder and most all-star teams. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mlv_teams-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mlv_teams-example}

```python
mlv_teams()
```

## mlv_schedule

Major League Volleyball matches with clubs, sets won, start, arena and status.

**Endpoint URL:** `GET https://mlvb.com/api/schedule-events`

**Valid URL:** [https://mlvb.com/api/schedule-events?sort=start_datetime&filter%5Bseason_id%5D=36](https://mlvb.com/api/schedule-events?sort=start_datetime&filter%5Bseason_id%5D=36)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `filter[season_id]` | `season_id` |  | `Y` |  | Season id, from ``mlv_seasons()``. |

### Returns {#mlv_schedule-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `match_id` | Int64 | Match id, as in mlv_schedule(). |
| `season_id` | Int64 | Season id, as in mlv_seasons(). |
| `start_time` | Datetime | Start of the match, UTC. |
| `is_time_tba` | Boolean | Whether the start time is still to be announced. |
| `status` | String | State of the match, such as scheduled or completed. |
| `home_team_id` | Int64 | Club id of the home club. |
| `home_team` | String | Name of the home club, without the playoff seed the site puts before it. At a neutral site it is the club the schedule lists as host, which the statistics do not always count as at home. |
| `home_sets` | Int64 | Sets the home club won. |
| `away_team_id` | Int64 | Club id of the visiting club. |
| `away_team` | String | Name of the visiting club, without the playoff seed the site puts before it. |
| `away_sets` | Int64 | Sets the visiting club won. |
| `is_neutral` | Boolean | Whether the match is at a neutral site. |
| `arena` | String | Arena of the match. |
| `title` | String | Title of the match on the site. |
| `label` | String | Label the site puts on a match, such as Banner Night; null for most. |
| `volley_station_match_id` | Int64 | Id of the match at Volley Station, the league's statistics provider. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mlv_schedule-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mlv_schedule-example}

```python
mlv_schedule(season_id=36)
```

## mlv_standings

Major League Volleyball standings: record, points, sets and rallies.

**Endpoint URL:** `GET https://mlvb.com/api/standings`

**Valid URL:** [https://mlvb.com/api/standings?include=team&filter%5Bschedule_id%5D=74](https://mlvb.com/api/standings?include=team&filter%5Bschedule_id%5D=74)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `filter[schedule_id]` | `schedule_id` |  | `Y` |  | Schedule id, from ``mlv_seasons()``; not the season id. |

### Returns {#mlv_standings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `schedule_id` | Int64 | Schedule id, as in mlv_seasons(); the one mlv_standings() takes. |
| `place` | Int64 | Place in the table. |
| `team_id` | Int64 | Club id, as in mlv_teams(). |
| `team` | String | Name of the club. |
| `wins` | Int64 | Matches the club won. |
| `losses` | Int64 | Matches the club lost. |
| `win_percentage` | Float64 | Share of its matches the club won. |
| `standings_points` | Int64 | Table points: 3 for a win in three or four sets, 2 for a win in five, 1 for a loss in five. |
| `home_wins` | Int64 | Matches won at home. |
| `home_losses` | Int64 | Matches lost at home. |
| `away_wins` | Int64 | Matches won away. |
| `away_losses` | Int64 | Matches lost away. |
| `neutral_wins` | Int64 | Matches won at a neutral site. |
| `neutral_losses` | Int64 | Matches lost at a neutral site. |
| `wins_3_0` | Int64 | Matches won three sets to none. |
| `wins_3_1` | Int64 | Matches won three sets to one. |
| `wins_3_2` | Int64 | Matches won three sets to two. |
| `losses_2_3` | Int64 | Matches lost two sets to three. |
| `sets_won` | Int64 | Sets won in all. |
| `sets_lost` | Int64 | Sets lost in all. |
| `points_won` | Int64 | Rally points won. |
| `points_lost` | Int64 | Rally points lost. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mlv_standings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mlv_standings-example}

```python
mlv_standings(schedule_id=74)
```

## mlv_rosters

The clubs' rosters of a Major League Volleyball season, with the id `mlv_roster()` takes.

**Endpoint URL:** `GET https://mlvb.com/api/rosters`

**Valid URL:** [https://mlvb.com/api/rosters?include=team&filter%5Bseason_id%5D=36](https://mlvb.com/api/rosters?include=team&filter%5Bseason_id%5D=36)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `filter[season_id]` | `season_id` |  | `Y` |  | Season id, from ``mlv_seasons()``. |

### Returns {#mlv_rosters-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `roster_id` | Int64 | Roster id, as in mlv_rosters(). |
| `season_id` | Int64 | Season id, as in mlv_seasons(). |
| `team_id` | Int64 | Club id, as in mlv_teams(). |
| `team` | String | Name of the club. |
| `roster` | String | Name of the roster on the site. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mlv_rosters-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mlv_rosters-example}

```python
mlv_rosters(season_id=36)
```

## mlv_roster

The players of a Major League Volleyball roster: number, position, height, college and years in the league.

**Endpoint URL:** `GET https://mlvb.com/api/rosters/{roster_id}/player-rosters`

**Valid URL:** [https://mlvb.com/api/rosters/278/player-rosters?include=player%2Cpositions](https://mlvb.com/api/rosters/278/player-rosters?include=player%2Cpositions)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `roster_id` | `roster_id` |  | `Y` |  | Roster id, from ``mlv_rosters()``. |

### Returns {#mlv_roster-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `roster_id` | Int64 | Roster id, as in mlv_rosters(). |
| `player_roster_id` | Int64 | Id of the player on this roster. |
| `player_id` | Int64 | Player id, the same in every season. |
| `player` | String | Name of the player. |
| `jersey_number` | Int64 | Jersey number of the player. |
| `position` | String | Position of the player. |
| `position_abbreviation` | String | Short code of the position. |
| `height_inches` | Int64 | Height of the player in inches. |
| `college` | String | College of the player. |
| `hometown` | String | Hometown of the player. |
| `years_in_league` | Int64 | Seasons the player has been in the league. |
| `roster_status` | String | State of the player on the roster, such as current. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mlv_roster-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mlv_roster-example}

```python
mlv_roster(roster_id=278)
```

## mlv_player_stats

Player totals of a Major League Volleyball regular season.

**Endpoint URL:** `GET https://mlvb.com/api/volley-station/player-stats`

**Valid URL:** [https://mlvb.com/api/volley-station/player-stats?include=playerRoster.player%2CplayerRoster.roster.team&filter%5Bseason_id%5D=36&filter%5Bteam_id%5D=5](https://mlvb.com/api/volley-station/player-stats?include=playerRoster.player%2CplayerRoster.roster.team&filter%5Bseason_id%5D=36&filter%5Bteam_id%5D=5)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `filter[season_id]` | `season_id` |  | `Y` |  | Season id, from ``mlv_seasons()``. |
| `filter[team_id]` | `team_id` |  |  | `Y` | Only this club, by its id in ``mlv_teams()``. |
| `filter[player_id]` | `player_id` |  |  | `Y` | Only this player. |

### Returns {#mlv_player_stats-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season_id` | Int64 | Season id, as in mlv_seasons(). |
| `player_id` | Int64 | Player id, the same in every season. |
| `player` | String | Name of the player. |
| `team_id` | Int64 | Club id, as in mlv_teams(). |
| `team` | String | Name of the club. |
| `roster_id` | Int64 | Roster id, as in mlv_rosters(). |
| `player_roster_id` | Int64 | Id of the player on this roster. |
| `matches_played` | Int64 | Matches played in the regular season. |
| `matches_won` | Int64 | Of those matches, the ones won. |
| `sets_played` | Int64 | Sets played in all. |
| `sets_won` | Int64 | Sets won in all. |
| `points` | Int64 | Points scored: kills, aces and blocks. |
| `side_out_points` | Int64 | Points scored on the other club's serve. |
| `break_points` | Int64 | Points scored on the own serve. |
| `kills` | Int64 | Attacks that scored. |
| `attack_attempts` | Int64 | Attacks tried in all. |
| `kill_percentage` | Float64 | Kills as a share of attack attempts. |
| `hitting_efficiency` | Float64 | Kills less attack errors, blocked attacks included, per attempt. |
| `assists` | Int64 | Sets that led to a kill. |
| `aces` | Int64 | Serves that scored. |
| `blocks` | Int64 | Blocks that scored. |
| `digs` | Int64 | Attacks dug up. |
| `side_out_attempts` | Int64 | Rallies on the other club's serve the site counts for the row. |
| `break_point_attempts` | Int64 | Rallies on the own serve the site counts for the row. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mlv_player_stats-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mlv_player_stats-example}

```python
mlv_player_stats(season_id=36, team_id=5)
```

## mlv_team_stats

Club totals of a Major League Volleyball season, with the opponents' attack.

**Endpoint URL:** `GET https://mlvb.com/api/volley-station/team-stats`

**Valid URL:** [https://mlvb.com/api/volley-station/team-stats?include=roster.team&filter%5Bseason_id%5D=36](https://mlvb.com/api/volley-station/team-stats?include=roster.team&filter%5Bseason_id%5D=36)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `filter[season_id]` | `season_id` |  | `Y` |  | Season id, from ``mlv_seasons()``. |

### Returns {#mlv_team_stats-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season_id` | Int64 | Season id, as in mlv_seasons(). |
| `team_id` | Int64 | Club id, as in mlv_teams(). |
| `team` | String | Name of the club. |
| `roster_id` | Int64 | Roster id, as in mlv_rosters(). |
| `matches_played` | Int64 | Matches played in the regular season. |
| `matches_won` | Int64 | Of those matches, the ones won. |
| `sets_played` | Int64 | Sets played in all. |
| `sets_won` | Int64 | Sets won in all. |
| `points` | Int64 | Points scored: kills, aces and blocks. |
| `side_out_points` | Int64 | Points scored on the other club's serve. |
| `break_points` | Int64 | Points scored on the own serve. |
| `kills` | Int64 | Attacks that scored. |
| `attack_attempts` | Int64 | Attacks tried in all. |
| `kill_percentage` | Float64 | Kills as a share of attack attempts. |
| `hitting_efficiency` | Float64 | Kills less attack errors, blocked attacks included, per attempt. |
| `assists` | Int64 | Sets that led to a kill. |
| `aces` | Int64 | Serves that scored. |
| `blocks` | Int64 | Blocks that scored. |
| `digs` | Int64 | Attacks dug up. |
| `side_out_attempts` | Int64 | Rallies on the other club's serve the site counts for the row. |
| `break_point_attempts` | Int64 | Rallies on the own serve the site counts for the row. |
| `opponent_kills` | Int64 | Kills of the other clubs. |
| `opponent_attack_attempts` | Int64 | Attacks the other clubs tried. |
| `opponent_kill_percentage` | Float64 | Kills of the other side as a share of its attack attempts. |
| `opponent_hitting_efficiency` | Float64 | Hitting efficiency of the other side. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mlv_team_stats-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mlv_team_stats-example}

```python
mlv_team_stats(season_id=36)
```

## mlv_team_match_stats

Club statistics of a Major League Volleyball regular season, match by match.

**Endpoint URL:** `GET https://mlvb.com/api/volley-station/team-stats/by/match`

**Valid URL:** [https://mlvb.com/api/volley-station/team-stats/by/match?include=team%2CopponentTeam%2CscheduleEvent&filter%5Bseason_id%5D=36&filter%5Bteam_id%5D=5](https://mlvb.com/api/volley-station/team-stats/by/match?include=team%2CopponentTeam%2CscheduleEvent&filter%5Bseason_id%5D=36&filter%5Bteam_id%5D=5)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `filter[season_id]` | `season_id` |  | `Y` |  | Season id, from ``mlv_seasons()``. |
| `filter[team_id]` | `team_id` |  |  | `Y` | Only this club, by its id in ``mlv_teams()``. |

### Returns {#mlv_team_match_stats-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `match_id` | Int64 | Match id, as in mlv_schedule(). |
| `start_time` | Datetime | Start of the match, UTC. |
| `team_id` | Int64 | Club id, as in mlv_teams(). |
| `team` | String | Name of the club. |
| `opponent_id` | Int64 | Club id of the other club. |
| `opponent` | String | Name of the other club. |
| `is_winner` | Boolean | Whether the club won the match. |
| `sets_played` | Int64 | Sets played in all. |
| `sets_won` | Int64 | Sets won in all. |
| `points` | Int64 | Points scored: kills, aces and blocks. |
| `side_out_points` | Int64 | Points scored on the other club's serve. |
| `break_points` | Int64 | Points scored on the own serve. |
| `kills` | Int64 | Attacks that scored. |
| `attack_attempts` | Int64 | Attacks tried in all. |
| `kill_percentage` | Float64 | Kills as a share of attack attempts. |
| `hitting_efficiency` | Float64 | Kills less attack errors, blocked attacks included, per attempt. |
| `assists` | Int64 | Sets that led to a kill. |
| `aces` | Int64 | Serves that scored. |
| `blocks` | Int64 | Blocks that scored. |
| `digs` | Int64 | Attacks dug up. |
| `side_out_attempts` | Int64 | Rallies on the other club's serve the site counts for the row. |
| `break_point_attempts` | Int64 | Rallies on the own serve the site counts for the row. |
| `opponent_kill_percentage` | Float64 | Kills of the other side as a share of its attack attempts. |
| `opponent_hitting_efficiency` | Float64 | Hitting efficiency of the other side. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mlv_team_match_stats-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mlv_team_match_stats-example}

```python
mlv_team_match_stats(season_id=36, team_id=5)
```

## mlv_player_match_stats

The box scores of Major League Volleyball, player by player: every skill with its grades. Give a match, or a season with a player or a club.

**Endpoint URL:** `GET https://mlvb.com/api/volley-station/match-stats-sheet`

**Valid URL:** [https://mlvb.com/api/volley-station/match-stats-sheet?include=player%2Cteam%2CscheduleEvent&filter%5Bschedule_event_id%5D=514](https://mlvb.com/api/volley-station/match-stats-sheet?include=player%2Cteam%2CscheduleEvent&filter%5Bschedule_event_id%5D=514)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `filter[schedule_event_id]` | `match_id` |  |  | `Y` | Match id, from ``mlv_schedule()``. |
| `filter[season_id]` | `season_id` |  |  | `Y` | Season id, from ``mlv_seasons()``. |
| `filter[team_id]` | `team_id` |  |  | `Y` | Only this club. |
| `filter[player_id]` | `player_id` |  |  | `Y` | Only this player. |

### Returns {#mlv_player_match_stats-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `match_id` | Int64 | Match id, as in mlv_schedule(). |
| `start_time` | Datetime | Start of the match, UTC. |
| `season_id` | Int64 | Season id, as in mlv_seasons(). |
| `team_id` | Int64 | Club id, as in mlv_teams(). |
| `team` | String | Name of the club. |
| `opponent_id` | Int64 | Club id of the other club. |
| `is_home` | Boolean | Whether the club played at home. |
| `player_id` | Int64 | Player id, the same in every season. |
| `player` | String | Name of the player. |
| `jersey_number` | Int64 | Jersey number of the player. |
| `is_libero` | Boolean | Whether the player was a libero in the match. |
| `sets_played` | Int64 | Sets played in all. |
| `points` | Int64 | Points scored: kills, aces and blocks. |
| `side_out_points` | Int64 | Points scored on the other club's serve. |
| `break_points` | Int64 | Points scored on the own serve. |
| `kills` | Int64 | Attacks that scored. |
| `attack_errors` | Int64 | Attacks that lost the point: attack_error and attack_half_point. |
| `attack_attempts` | Int64 | Attacks tried in all. |
| `hitting_efficiency` | Float64 | Kills less attack errors, blocked attacks included, per attempt. |
| `assists` | Int64 | Sets that led to a kill. |
| `aces` | Int64 | Serves that scored. |
| `service_errors` | Int64 | Serves that were errors. |
| `blocks` | Int64 | Blocks that scored. |
| `digs` | Int64 | Attacks dug up. |
| `ball_handling_errors` | Int64 | Ball handling errors called. |
| `side_out_attempts` | Int64 | Rallies on the other club's serve the site counts for the row. |
| `side_out_errors` | Int64 | Errors on the other club's serve. |
| `break_point_attempts` | Int64 | Rallies on the own serve the site counts for the row. |
| `break_point_errors` | Int64 | Errors on the own serve. |
| `serve_error` | Int64 | Serves graded an error. |
| `serve_win` | Int64 | Serves graded a point, the aces. |
| `serve_minus` | Int64 | Serves the statistician graded negative (the grade "-"). |
| `serve_plus` | Int64 | Serves the statistician graded positive (the grade "+"). |
| `serve_half_point` | Int64 | Serves the statistician graded with "/". |
| `serve_exclamation` | Int64 | Serves the statistician graded with "!". |
| `reception_error` | Int64 | Receptions graded an error. |
| `reception_win` | Int64 | Receptions graded perfect. |
| `reception_minus` | Int64 | Receptions the statistician graded negative (the grade "-"). |
| `reception_plus` | Int64 | Receptions the statistician graded positive (the grade "+"). |
| `reception_half_point` | Int64 | Receptions the statistician graded with "/". |
| `reception_exclamation` | Int64 | Receptions the statistician graded with "!". |
| `attack_error` | Int64 | Attacks graded an error, out or in the net. |
| `attack_win` | Int64 | Attacks graded a point, the kills. |
| `attack_minus` | Int64 | Attacks the statistician graded negative (the grade "-"). |
| `attack_plus` | Int64 | Attacks the statistician graded positive (the grade "+"). |
| `attack_half_point` | Int64 | Attacks that were blocked for a point (the grade "/"). |
| `attack_exclamation` | Int64 | Attacks the statistician graded with "!". |
| `first_ball_error` | Int64 | First attacks after a reception graded an error. |
| `first_ball_win` | Int64 | First attacks after a reception graded a point. |
| `first_ball_minus` | Int64 | First attacks after a reception the statistician graded negative (the grade "-"). |
| `first_ball_plus` | Int64 | First attacks after a reception the statistician graded positive (the grade "+"). |
| `first_ball_half_point` | Int64 | First attacks after a reception that were blocked for a point (the grade "/"). |
| `first_ball_exclamation` | Int64 | First attacks after a reception the statistician graded with "!". |
| `positive_blocks` | Int64 | Block touches graded positive. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mlv_player_match_stats-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mlv_player_match_stats-example}

```python
mlv_player_match_stats(match_id=514)
```
