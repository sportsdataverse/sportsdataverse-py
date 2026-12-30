---
title: Rugby league — NRL.com page data (www.nrl.com; runtime only, no key)
sidebar_label: NRL.com page data (www.nrl.com; runtime only, no key)
description: "Rugby league — NRL.com page data (www.nrl.com; runtime only, no key) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 10
toc_max_heading_level: 2
---
# Rugby league — NRL.com page data (www.nrl.com; runtime only, no key)

`sportsdataverse.rugby_league` — 8 endpoints.

> **Note:** Runtime only: each call sends one GET for the data behind an nrl.com page. The routes are undocumented, so sdv-py publishes no data from them and ships no bulk tooling. Requests from one process are spaced at least half a second apart. No key.

> **Note:** Match functions take `match_path` from `nrl_schedule`, not a number. `champion_data_*` has more NRL player statistics per match under other ids.

> **Note:** Match events: from 2013 each event has its time. Before 2013 NRL.com gives no event times and names a player once per kind of event, so tries and conversions come up short: count them from `tries` and `conversions` (penalty goals included) of `nrl_match_player_stats`. In 1998-2006 the site's own scores and player statistics often disagree.

**See also** (this API family):

- [NRL.com](https://www.nrl.com/draw/) — draw, ladder and match centre
- [espn_rugby_league_scoreboard](https://py.sportsdataverse.org/docs/rugby_league/) — ESPN's rugby league scoreboards

## nrl_schedule

One round's fixtures and results.

**Endpoint URL:** `GET https://www.nrl.com/draw/data`

**Valid URL:** [https://www.nrl.com/draw/data?season=2026&round=1&competition=111](https://www.nrl.com/draw/data?season=2026&round=1&competition=111)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). |
| `round` | `round` |  | `Y` |  | Round number; finals weeks continue the count. |
| `competition` | `competition_id` |  |  | `Y` | Competition id: 111 NRL Premiership, 161 NRLW, 116 State of Origin, 156 women's State of Origin, 113 NSW Cup, 114 Hostplus Cup. |

### Returns {#nrl_schedule-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `competition_id` | Int64 | NRL competition id (111 is the NRL Premiership). |
| `season` | Int64 | Season year, such as 2026. |
| `round` | String | Name of the round. |
| `match_path` | String | Match address, the argument of the match functions. |
| `kickoff` | Datetime | Kick-off time, UTC. |
| `status` | String | State of the match, such as FullTime. |
| `clock` | String | Match clock as MM:SS; past 80:00 is golden point. |
| `home_team_id` | Int64 | NRL club id of the home team. |
| `home_team` | String | Nickname of the home team. |
| `home_score` | Int64 | Points scored by the home team. |
| `away_team_id` | Int64 | NRL club id of the away team. |
| `away_team` | String | Nickname of the away team. |
| `away_score` | Int64 | Points scored by the away team. |
| `venue` | String | Name of the ground. |
| `venue_city` | String | City of the ground. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nrl_schedule-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such competition, round, match or player. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nrl_schedule-example}

```python
nrl_schedule(round=1, season=2026)
```

## nrl_ladder

The ladder: played, wins, points for and against, home and away records, streak.

**Endpoint URL:** `GET https://www.nrl.com/ladder/data`

**Valid URL:** [https://www.nrl.com/ladder/data?season=2026&competition=111](https://www.nrl.com/ladder/data?season=2026&competition=111)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). |
| `competition` | `competition_id` |  |  | `Y` | Competition id: 111 NRL Premiership, 161 NRLW, 116 State of Origin, 156 women's State of Origin, 113 NSW Cup, 114 Hostplus Cup. |

### Returns {#nrl_ladder-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `competition_id` | Int64 | NRL competition id (111 is the NRL Premiership). |
| `season` | Int64 | Season year, such as 2026. |
| `position` | Int64 | Position on the ladder. |
| `movement` | String | Move on the ladder since last round: up, down or none. |
| `team` | String | Nickname of the club. |
| `played` | Int64 | Matches played this season. |
| `wins` | Int64 | Matches won this season. |
| `draws` | Int64 | Matches drawn this season. |
| `losses` | Int64 | Matches lost this season. |
| `byes` | Int64 | Byes taken this season. |
| `points` | Int64 | Competition points. |
| `bonus_points` | Int64 | Bonus competition points. |
| `points_for` | Int64 | Points scored this season. |
| `points_against` | Int64 | Points conceded this season. |
| `point_differential` | Int64 | Points scored minus points conceded. |
| `home_record` | String | Home record, wins - losses. |
| `away_record` | String | Away record, wins - losses. |
| `day_record` | String | Record in day matches, as wins-draws-losses. |
| `night_record` | String | Record in night matches, as wins-draws-losses. |
| `streak` | String | Current run, such as 3W. |
| `form` | String | Wins - losses over the last five matches. |
| `average_winning_margin` | Float64 | Average margin of the club's wins, in points. |
| `average_losing_margin` | Float64 | Average margin of the club's losses, in points. |
| `golden_point_games` | Int64 | Matches that went to golden point. |
| `close_games` | Int64 | Matches the NRL counts as close. |
| `players_used` | Int64 | Players used this season. |
| `next_opponent_id` | Int64 | Club id of the next opponent. |
| `next_opponent` | String | Nickname of the next opponent. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nrl_ladder-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such competition, round, match or player. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nrl_ladder-example}

```python
nrl_ladder(season=2026)
```

## nrl_match_lineups

Both team lists of a match, one row per player.

**Endpoint URL:** `GET https://www.nrl.com/draw/{match_path}/data`

**Valid URL:** [https://www.nrl.com/draw/nrl-premiership/2026/round-1/knights-v-cowboys/data](https://www.nrl.com/draw/nrl-premiership/2026/round-1/knights-v-cowboys/data)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `match_path` | `match_path` |  | `Y` |  | A match address from ``nrl_schedule``: competition, season, round and match, e.g. ``nrl-premiership/2026/round-1/knights-v-cowboys``. |

### Returns {#nrl_match_lineups-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `match_id` | Int64 | NRL id of the match. |
| `home_away` | String | home or away side of the match. |
| `team_id` | Int64 | NRL id of the club. |
| `team` | String | Nickname of the club. |
| `player_id` | Int64 | NRL id of the player. |
| `first_name` | String | Player's first name. |
| `last_name` | String | Player's last name. |
| `jersey` | Int64 | Jersey number in the match. |
| `position` | String | Position the player was named in. |
| `captain` | Boolean | True for the captain; null otherwise. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nrl_match_lineups-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such competition, round, match or player. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nrl_match_lineups-example}

```python
nrl_match_lineups(match_path='nrl-premiership/2026/round-1/knights-v-cowboys')
```

## nrl_match_timeline

A match's tries, kicks, penalties, errors and interchanges in order.

**Endpoint URL:** `GET https://www.nrl.com/draw/{match_path}/data`

**Valid URL:** [https://www.nrl.com/draw/nrl-premiership/2026/round-1/knights-v-cowboys/data](https://www.nrl.com/draw/nrl-premiership/2026/round-1/knights-v-cowboys/data)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `match_path` | `match_path` |  | `Y` |  | A match address from ``nrl_schedule``: competition, season, round and match, e.g. ``nrl-premiership/2026/round-1/knights-v-cowboys``. |

### Returns {#nrl_match_timeline-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `match_id` | Int64 | NRL id of the match. |
| `event_number` | Int64 | Place of the event in this table, from 1, in NRL.com's order without the repeated field goals; events of one second are not always in order. |
| `game_seconds` | Int64 | Match clock in seconds; before 2013 null for every event but kick-off and full time. |
| `type` | String | Kind of event, such as Try, Penalty or Interchange. |
| `title` | String | Headline of the event. |
| `description` | String | Further detail, such as the outcome of a challenge. |
| `team_id` | Int64 | NRL id of the club; null for clock events. |
| `player_id` | Int64 | NRL id of the player. |
| `off_player_id` | Int64 | Player leaving the field in an interchange. |
| `home_score` | Int64 | Score of the home team after the event, given on scoring and video referee events; null while it has none. Before 2013 one score, often short of the final one, on every scoring event. |
| `away_score` | Int64 | Score of the away team after the event, given on scoring and video referee events; null while it has none. Before 2013 one score, often short of the final one, on every scoring event. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nrl_match_timeline-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such competition, round, match or player. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nrl_match_timeline-example}

```python
nrl_match_timeline(match_path='nrl-premiership/2026/round-1/knights-v-cowboys')
```

## nrl_match_team_stats

Team statistics of a match, one row per statistic per side.

**Endpoint URL:** `GET https://www.nrl.com/draw/{match_path}/data`

**Valid URL:** [https://www.nrl.com/draw/nrl-premiership/2026/round-1/knights-v-cowboys/data](https://www.nrl.com/draw/nrl-premiership/2026/round-1/knights-v-cowboys/data)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `match_path` | `match_path` |  | `Y` |  | A match address from ``nrl_schedule``: competition, season, round and match, e.g. ``nrl-premiership/2026/round-1/knights-v-cowboys``. |

### Returns {#nrl_match_team_stats-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `match_id` | Int64 | NRL id of the match. |
| `home_away` | String | home or away side of the match. |
| `team_id` | Int64 | NRL id of the club. |
| `team` | String | Nickname of the club. |
| `stat_group` | String | Heading the statistic is listed under. |
| `stat` | String | Name of the statistic. |
| `stat_type` | String | How the NRL shows the value, such as Number or PercentageAndFraction. |
| `units` | String | Unit of the value when there is one, such as Minutes. |
| `value` | Float64 | Value of the statistic. |
| `numerator` | Int64 | Count above the line of a percentage. |
| `denominator` | Int64 | Count below the line of a percentage. |
| `leader` | Boolean | True for the side that leads the statistic. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nrl_match_team_stats-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such competition, round, match or player. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nrl_match_team_stats-example}

```python
nrl_match_team_stats(match_path='nrl-premiership/2026/round-1/knights-v-cowboys')
```

## nrl_match_player_stats

Player statistics of a match, one row per player.

**Endpoint URL:** `GET https://www.nrl.com/draw/{match_path}/data`

**Valid URL:** [https://www.nrl.com/draw/nrl-premiership/2026/round-1/knights-v-cowboys/data](https://www.nrl.com/draw/nrl-premiership/2026/round-1/knights-v-cowboys/data)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `match_path` | `match_path` |  | `Y` |  | A match address from ``nrl_schedule``: competition, season, round and match, e.g. ``nrl-premiership/2026/round-1/knights-v-cowboys``. |

### Returns {#nrl_match_player_stats-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `match_id` | Int64 | NRL id of the match. |
| `home_away` | String | home or away side of the match. |
| `team_id` | Int64 | NRL id of the club. |
| `team` | String | Nickname of the club. |
| `player_id` | Int64 | NRL id of the player. |
| `all_run_metres` | Int64 | Metres run with the ball. |
| `all_runs` | Int64 | Runs with the ball. |
| `bomb_kicks` | Int64 | High kicks (bombs) put up. |
| `cross_field_kicks` | Int64 | Kicks across the field. |
| `conversions` | Int64 | Conversions kicked; before 2013 penalty goals are counted here too. |
| `conversion_attempts` | Int64 | Conversions tried. |
| `dummy_half_runs` | Int64 | Runs from dummy half. |
| `dummy_half_run_metres` | Int64 | Metres run from dummy half. |
| `dummy_passes` | Int64 | Dummy passes thrown. |
| `errors` | Int64 | Errors with the ball. |
| `fantasy_points_total` | Int64 | NRL Fantasy points for the match. |
| `field_goals` | Int64 | Field goals kicked. |
| `forced_drop_out_kicks` | Int64 | Kicks that forced a goal-line drop-out. |
| `forty_thirty_kicks` | Int64 | 40/30 kicks made. |
| `forty_twenty_kicks` | Int64 | 40/20 kicks made. |
| `goals` | Int64 | NRL.com sends 0 for every player; use tries, conversions and penalty_goals. |
| `goal_conversion_rate` | Float64 | Percentage of kicks at goal made. |
| `grubber_kicks` | Int64 | Grubber kicks along the ground. |
| `handling_errors` | Int64 | Errors in handling the ball. |
| `hit_ups` | Int64 | Runs straight into the defense. |
| `hit_up_run_metres` | Int64 | Metres from hit-ups; the feed has shown 0 for every player. |
| `ineffective_tackles` | Int64 | Tackles that failed to stop the ball carrier. |
| `intercepts` | Int64 | Passes intercepted by the player. |
| `kicks` | Int64 | Kicks in general play. |
| `kicks_dead` | Int64 | Kicks that went dead in goal. |
| `kicks_defused` | Int64 | Opposition kicks caught or cleaned up. |
| `kick_metres` | Int64 | Metres gained by kicking. |
| `kick_return_metres` | Int64 | Metres run returning kicks. |
| `line_break_assists` | Int64 | Passes or kicks that set up a line break. |
| `line_breaks` | Int64 | Breaks through the defensive line. |
| `line_engaged_runs` | Int64 | Runs that engaged the defensive line. |
| `minutes_played` | Int64 | Minutes on the field. |
| `missed_tackles` | Int64 | Tackles missed by the player. |
| `offloads` | Int64 | Passes made while being tackled. |
| `offside_within_ten_metres` | Int64 | Offsides inside the ten metres. |
| `one_on_one_lost` | Int64 | Balls lost in one-on-one strips. |
| `one_on_one_steal` | Int64 | Balls won in one-on-one strips. |
| `one_point_field_goals` | Int64 | One-point field goals kicked. |
| `on_report` | Int64 | Times the player was placed on report. |
| `passes_to_run_ratio` | Float64 | Passes made per run. |
| `passes` | Int64 | Passes made by the player. |
| `play_the_ball_total` | Int64 | Play-the-balls counted by the feed. |
| `play_the_ball_average_speed` | Float64 | Average play-the-ball time in seconds. |
| `penalties` | Int64 | Penalties conceded by the player. |
| `points` | Int64 | Points scored by the player. |
| `penalty_goals` | Int64 | Penalty goals kicked; 0 before 2013, when NRL.com counts them in conversions. |
| `post_contact_metres` | Int64 | Metres made after first contact. |
| `receipts` | Int64 | Times the player received the ball. |
| `ruck_infringements` | Int64 | Ruck infringements conceded. |
| `send_offs` | Int64 | Times the player was sent off. |
| `sin_bins` | Int64 | Times the player was sent to the sin bin. |
| `stint_one_seconds` | Int64 | Length of the player's first spell on the field in seconds. |
| `tackle_breaks` | Int64 | Tackles broken by the player. |
| `tackle_efficiency` | Float64 | Percentage of tackles that were effective. |
| `tackles_made` | Int64 | Tackles made by the player. |
| `tries` | Int64 | Tries scored by the player. |
| `try_assists` | Int64 | Passes or kicks that set up a try. |
| `twenty_fifty_kicks` | Int64 | 20/50 kicks made. |
| `twenty_forty_kicks` | Int64 | 20/40 kicks made. |
| `two_point_field_goals` | Int64 | Two-point field goals kicked. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nrl_match_player_stats-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such competition, round, match or player. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nrl_match_player_stats-example}

```python
nrl_match_player_stats(match_path='nrl-premiership/2026/round-1/knights-v-cowboys')
```

## nrl_season_leaders

The first five players and clubs of each season statistic.

**Endpoint URL:** `GET https://www.nrl.com/stats/data`

**Valid URL:** [https://www.nrl.com/stats/data?season=2026&competition=111](https://www.nrl.com/stats/data?season=2026&competition=111)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). |
| `competition` | `competition_id` |  |  | `Y` | Competition id: 111 NRL Premiership, 161 NRLW, 116 State of Origin, 156 women's State of Origin, 113 NSW Cup, 114 Hostplus Cup. |

### Returns {#nrl_season_leaders-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `competition_id` | Int64 | NRL competition id (111 is the NRL Premiership). |
| `season` | Int64 | Season year, such as 2026. |
| `leader_type` | String | player for a player's row, team for a club's. |
| `stat_group` | String | Heading the statistic is listed under. |
| `stat_id` | Int64 | NRL id of the statistic. |
| `stat` | String | Name of the statistic. |
| `leader_order` | Int64 | Place in the statistic, from 1. |
| `player_id` | Int64 | NRL id of the player. |
| `first_name` | String | Player's first name; null for a club. |
| `last_name` | String | Player's last name; null for a club. |
| `team` | String | Nickname of the club. |
| `value` | Float64 | Value of the statistic. |
| `played` | Int64 | Matches the leader has played this season. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nrl_season_leaders-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such competition, round, match or player. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nrl_season_leaders-example}

```python
nrl_season_leaders(season=2026)
```

## nrl_players

A club's current players.

**Endpoint URL:** `GET https://www.nrl.com/players/data`

**Valid URL:** [https://www.nrl.com/players/data?team=500003&competition=111](https://www.nrl.com/players/data?team=500003&competition=111)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `team` | `team_id` |  | `Y` |  | Club id, from ``nrl_schedule``. |
| `competition` | `competition_id` |  |  | `Y` | Competition id: 111 NRL Premiership, 161 NRLW, 116 State of Origin, 156 women's State of Origin, 113 NSW Cup, 114 Hostplus Cup. |

### Returns {#nrl_players-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `competition_id` | Int64 | NRL competition id (111 is the NRL Premiership). |
| `team_id` | Int64 | NRL id of the club. |
| `first_name` | String | Player's first name. |
| `last_name` | String | Player's last name. |
| `team` | String | Nickname of the club. |
| `position` | String | Player's usual position. |
| `player_path` | String | Address of the player's page on nrl.com. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nrl_players-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such competition, round, match or player. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nrl_players-example}

```python
nrl_players(team_id=500003)
```
