---
title: "NBA — additional Python functions — Analytics: calculate_nba–nba_cup"
sidebar_label: "Analytics: calculate_nba–nba_cup"
sidebar_position: 21
description: "NBA — additional Python functions — Analytics: calculate_nba–nba_cup — function reference in sdv-py, the SportsDataverse Python package."
---
# NBA — additional Python functions — Analytics: calculate_nba–nba_cup

### calculate_nba_team_stats {#calculate_nba_team_stats}

`calculate_nba_team_stats(pbp: 'pl.DataFrame', *, summary_level: 'str' = 'season', season_type: 'str' = 'both', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Add up box-score stats, possessions, ratings and the four factors for each NBA team from play-by-play.

A team's rebounds are its players' own, as in the box score, and its turnovers include team turnovers (shot clock,
five seconds), which `team_turnovers` counts.

`fouls` leaves technical fouls out, as the box score does. A double foul, personal or technical, counts for both
players and both teams.

Ratings are points per 100 possessions, counted from the feed's `possession_number`.

All-Star games are left out. The NBA Cup final, which the league keeps out of its own totals, is counted.

A missed heave at the end of a period is no one's attempt, as in the box score since 2025-26.
A basket the feed calls a three counts as a two when the score rose by two.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | Plays from `sportsdataverse.nba.load_nba_pbp`, each game's in the order they came. The published plays are already cleaned, so nothing has to run first. |
| `summary_level` | `str` | `'season'` | `"season"` for one row per team and season, or `"game"` for one per game. |
| `season_type` | `str` | `'both'` | `"regular"`, `"postseason"` or `"both"`. The play-in games count only under `"both"`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. Defaults to `False`. |

**Returns**

One row per team, best net rating first. `opponent_` columns are the other side's; percentages are fractions. Game rows have `game_id`, `game_date`, `season_type` and the opponent in place of `games`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, by the year it ends. |
| `team_id` | Int64 | ESPN team id of the team the row is for. |
| `team` | String | Name of the team as the plays write it. |
| `team_abbreviation` | String | Team's abbreviation as ESPN writes it. |
| `games` | Int64 | Games with plays in the frame. |
| `points` | Int64 | Points scored from field goals and free throws. |
| `opponent_points` | Int64 | Points the opponents scored. |
| `possessions` | Int64 | Possessions, counted from the feed's possession numbers. |
| `opponent_possessions` | Int64 | Possessions the opponents had. |
| `offensive_rating` | Float64 | Points scored per 100 possessions. |
| `defensive_rating` | Float64 | Points allowed per 100 opponent possessions. |
| `net_rating` | Float64 | Offensive rating minus defensive rating. |
| `rebounds` | Int64 | Offensive and defensive rebounds by the team's players. |
| `offensive_rebounds` | Int64 | Rebounds of the team's own misses by its players. |
| `defensive_rebounds` | Int64 | Rebounds of the opponent's misses by the team's players. |
| `assists` | Int64 | Baskets assisted, from the assisting player the feed names. |
| `steals` | Int64 | Balls stolen from the opponent, credited on the opponent's turnover. |
| `blocks` | Int64 | Opponent field goal attempts blocked. |
| `turnovers` | Int64 | Turnovers by players and by the team itself, such as a shot clock violation. |
| `team_turnovers` | Int64 | Turnovers charged to the team itself and to no player; part of turnovers. |
| `fouls` | Int64 | Personal fouls committed, without technical fouls. |
| `technical_fouls` | Int64 | Technical fouls called, kept apart from fouls. |
| `field_goals_made` | Int64 | Field goals made, threes included. |
| `field_goals_attempted` | Int64 | Field goal attempts, threes included. |
| `three_point_field_goals_made` | Int64 | Three-point field goals made, from the play's text or, where it does not say, the shot's distance. |
| `three_point_field_goals_attempted` | Int64 | Three-point attempts, missed ones included. |
| `free_throws_made` | Int64 | Free throws made, technical free throws included. |
| `free_throws_attempted` | Int64 | Free throw attempts, technical free throws included. |
| `field_goal_pct` | Float64 | Field goals made per attempt, as a 0-1 fraction. |
| `three_point_field_goal_pct` | Float64 | Three-pointers made per attempt, as a 0-1 fraction. |
| `free_throw_pct` | Float64 | Free throws made per attempt, as a 0-1 fraction. |
| `effective_field_goal_pct` | Float64 | Field goal percentage with a three counted as one and a half makes, as a fraction (1.5 at most). |
| `true_shooting_pct` | Float64 | Points per two shooting attempts, where an attempt is a field goal attempt or 0.44 of a free throw attempt. |
| `opponent_effective_field_goal_pct` | Float64 | Effective field goal percentage the team allowed, as a fraction (1.5 at most). |
| `turnover_pct` | Float64 | Turnovers per play that ends a possession (field goal attempts, 0.44 of free throw attempts and turnovers), as a 0-1 fraction. |
| `offensive_rebound_pct` | Float64 | Share of the rebounds at the basket the team shoots at that the team took, as a 0-1 fraction. |
| `defensive_rebound_pct` | Float64 | Share of the rebounds at the basket the team defends that it took, as a 0-1 fraction. |
| `free_throw_rate` | Float64 | Free throw attempts per field goal attempt. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a needed column is missing, or `summary_level` or `season_type` is not one of the above. |

**Example**

```python
import polars as pl
from sportsdataverse.nba import calculate_nba_team_stats, load_nba_pbp
stats = calculate_nba_team_stats(load_nba_pbp([2025]))
print(stats.select("team", "offensive_rating", "defensive_rating", "net_rating").head())

# One row per team and game

games = calculate_nba_team_stats(load_nba_pbp([2025]), summary_level="game")

# Best offensive rebounding teams (one line)

stats.sort("offensive_rebound_pct", descending=True).head()
```

### clutch_delta {#clutch_delta}

`clutch_delta(clutch: 'pl.DataFrame', ratings: 'pl.DataFrame') -> 'pl.DataFrame'`

Clutch net-rating delta vs a full-game baseline, per (season, team_id).

`clutch_delta = clutch_net_rating - adj_net_rtg`. Joins `clutch` to the
baseline `ratings` frame on `(season, team_id)` (asserting dtype
agreement first).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `clutch` | `DataFrame` |  | Frame with `season, team_id, clutch_net_rating, clutch_poss`. |
| `ratings` | `DataFrame` |  | Full-game baseline with `season, team_id, adj_net_rtg` (the stats full-game net, or any per-team baseline). |

**Returns**

One row per matched (season, team_id): `season, team_id, clutch_net_rating, adj_net_rtg, clutch_delta, clutch_poss`. Empty input returns that schema with zero rows.

No returns table is published for this function: no capture: its clutch frame is built from stats.nba.com leaguedashteamclutch, which answers HTTP 403 to the datacenter IP the docs are built on.

**Example**

```python
from sportsdataverse.nba.nba_clutch import clutch_delta
d = clutch_delta(clutch_frame, baseline_frame)
```

### flag_garbage_time {#flag_garbage_time}

`flag_garbage_time(possessions: 'pl.DataFrame', enhanced_pbp: 'pl.DataFrame', *, starters_on_court: 'dict[int, int] | None' = None) -> 'pl.DataFrame'`

Flag CTG garbage time (excluded from CTG stats by default).

CTG (exact): "the game has to be in the **4th quarter**, the score
differential has to be **>= 25 for minutes 12-9, >= 20 for minutes 9-6, and
>= 10 for the remainder of the quarter**. Additionally, there have to be **two
or fewer starters on the floor combined between the two teams**. Importantly,
the game can never go back to being non-garbage time, or this clock resets."

The margin x minutes bands are reproduced exactly, evaluated on the score at
each possession's start. The reset semantics fall out of that per-possession
evaluation: if the trailing team claws back inside the band's threshold, the
condition stops holding and those possessions are NOT garbage time (CTG's own
"comeback is not counted as garbage time" example); if the lead re-expands,
the flag turns back on.

**The starters clause is applied only when `starters_on_court` is supplied**
— it needs lineup + box `START_POSITION` data this frame does not carry.
Without it the flag is the **margin-only superset** of CTG's definition (it can
flag a blowout stretch in which the starters are still on the floor), and
`garbage_time_basis` records which rule was actually used. This is a
deliberate, documented divergence — do not read a `margin_only` flag as
CTG-exact.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `possessions` | `DataFrame` |  | Frame with `period`, `start_seconds_remaining` and `start_order_index`. |
| `enhanced_pbp` | `DataFrame` |  | The game's enhanced PBP frame (supplies the running score, as in `~sportsdataverse.nba.nba_possession_flags.add_possession_flags`). |
| `starters_on_court` | `dict[int, int] \| None` | `None` | Optional map `possession_number -> number of starters on the floor across BOTH teams`. When given, a possession is garbage time only if that count is <= `~nba_play_context_constants.GARBAGE_TIME_MAX_STARTERS`. |

**Returns**

`possessions` with Boolean `is_garbage_time_ctg` (also as the deprecated `is_garbage_time`) and Utf8 `garbage_time_basis` (`"margin_and_starters"` or `"margin_only"`) appended.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `possession_number` | Int64 | Possession number. |
| `offense_team_id` | Int64 | Unique identifier for offense team. |
| `defense_team_id` | Int64 | Unique identifier for the team on defense during the possession. |
| `start_order_index` | Int64 | Play-by-play order_index of the event that opens the possession; the running score at this event sets the margin used for the garbage-time test. |
| `end_order_index` | Int64 | Play-by-play `order_index` of the event that closes the possession. |
| `start_seconds_remaining` | Float64 | Game-clock seconds left in the period when the possession begins; the garbage-time minute bands are checked against this value. |
| `end_seconds_remaining` | Float64 | Game-clock seconds left in the period when the possession ends. |
| `points` | Int64 | Points scored. |
| `is_second_chance` | Boolean | True when the possession included an offensive rebound. |
| `number_in_period` | Int64 | Sequence number of the possession within its period, with 1 for the period's opening possession. |
| `possession_start_type` | String | How the possession started: `OffDeadball`, `OffTimeout`, `OffMadeShot`, `OffMissedShot` or `OffLiveBallTurnover`. |
| `count_as_possession` | Boolean | False only for a possession that starts with 2 or fewer seconds left in the period and has no made free throw or field goal before the period ends; true otherwise. |
| `fg2a` | Int64 | Two-point field goal attempts. |
| `fg2m` | Int64 | Two-point field goals made. |
| `fg3a` | Int64 | Three-point field goal attempts. |
| `fg3m` | Int64 | Three-point field goals made. |
| `fta` | Int64 | Free throw attempts. |
| `ftm` | Int64 | Free throws made. |
| `oreb` | Int64 | Offensive rebounds. |
| `dreb` | Int64 | Defensive rebounds. |
| `tov` | Int64 | Turnovers. |
| `is_garbage_time_ctg` | Boolean | Cleaning the Glass garbage time (renamed from is_garbage_time), true in the 4th quarter with a margin at the possession's start of 25+ in minutes 12-9, 20+ in 9-6 or 10+ after, and, when starters_on_court is given, two or fewer starters on the floor (garbage_time_basis says which). Not the possessions table's is_garbage_time (add_possession_flags, bigballR's rule). |
| `is_garbage_time` | Boolean | Deprecated copy of is_garbage_time_ctg under its old name; read is_garbage_time_ctg (removed in 0.4.0). Not the possessions table's is_garbage_time (add_possession_flags). |
| `garbage_time_basis` | String | Rule used to set is_garbage_time_ctg. "margin_and_starters" applies Cleaning the Glass's starters-on-floor clause as well as the margin test; "margin_only" applies the 4th-quarter margin-by-minute bands alone, which flags a superset of CTG garbage time. |

**Example**

```python
poss = flag_garbage_time(poss, pbp)
print(poss.filter(pl.col("is_garbage_time_ctg") == True).height)

# CTG-exact, with the starters clause

poss = flag_garbage_time(poss, pbp, starters_on_court=starters_by_possession)
```

### flag_heave_possessions {#flag_heave_possessions}

`flag_heave_possessions(possessions: 'pl.DataFrame') -> 'pl.DataFrame'`

Flag CTG's "projected heave possessions" (excluded from CTG stats by default).

CTG (exact): "possessions that start with **4 or fewer seconds on the game
clock at the end of one of the first three quarters**." Q4/OT are exempt — a
late Q4 possession is a real possession.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `possessions` | `DataFrame` |  | Any frame with `period` and `start_seconds_remaining`. |

**Returns**

`possessions` with a Boolean `is_heave_possession` column appended.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `possession_number` | Int64 | Possession number. |
| `offense_team_id` | Int64 | Unique identifier for offense team. |
| `defense_team_id` | Int64 | Unique identifier for the team on defense during the possession. |
| `start_order_index` | Int64 | Play-by-play order index at which the possession starts, the lower bound of its event window. |
| `end_order_index` | Int64 | Play-by-play order index at which the possession ends, the upper bound of its event window. |
| `start_seconds_remaining` | Float64 | Seconds left on the period's game clock when the possession began. |
| `end_seconds_remaining` | Float64 | Seconds left on the period's game clock when the possession ended. |
| `points` | Int64 | Points scored. |
| `is_second_chance` | Boolean | True when an offensive rebound extended the possession, giving the offense a second chance. |
| `number_in_period` | Int64 | Sequence number of the possession within its period, with 1 for the period's opening possession. |
| `possession_start_type` | String | How the possession started: `OffDeadball`, `OffTimeout`, `OffMadeShot`, `OffMissedShot` or `OffLiveBallTurnover`. |
| `count_as_possession` | Boolean | False only for a possession that starts with 2 or fewer seconds left in the period and has no made free throw or field goal before the period ends; true otherwise. |
| `fg2a` | Int64 | Two-point field goal attempts. |
| `fg2m` | Int64 | Two-point field goals made. |
| `fg3a` | Int64 | Three-point field goal attempts. |
| `fg3m` | Int64 | Three-point field goals made. |
| `fta` | Int64 | Free throw attempts. |
| `ftm` | Int64 | Free throws made. |
| `oreb` | Int64 | Offensive rebounds. |
| `dreb` | Int64 | Defensive rebounds. |
| `tov` | Int64 | Turnovers. |
| `off_player_1` | Int64 | Player ID of the first of the five players listed on offense for the possession. |
| `off_player_2` | Int64 | Player ID of the second of the five players listed on offense for the possession. |
| `off_player_3` | Int64 | Player ID of the third of the five players listed on offense for the possession. |
| `off_player_4` | Int64 | Player ID of the fourth of the five players listed on offense for the possession. |
| `off_player_5` | Int64 | Player ID of the fifth of the five players listed on offense for the possession. |
| `def_player_1` | Int64 | Player ID of the first of the five players listed on defense for the possession. |
| `def_player_2` | Int64 | Player ID of the second of the five players listed on defense for the possession. |
| `def_player_3` | Int64 | Player ID of the third of the five players listed on defense for the possession. |
| `def_player_4` | Int64 | Player ID of the fourth of the five players listed on defense for the possession. |
| `def_player_5` | Int64 | Player ID of the fifth of the five players listed on defense for the possession. |
| `lineup_source` | String | Which producer supplied the on-court lineups for the returned table, one of `rotation`, `quarter_box` or `pbp`, constant across all rows. |
| `is_heave_possession` | Boolean | True when the possession starts with 4 or fewer seconds left on the clock in one of the first three quarters (Cleaning the Glass's projected heave possessions). Fourth-quarter and overtime possessions are always False, and rows with a missing period or clock value are False. |

**Example**

```python
poss = flag_heave_possessions(poss)
clean = poss.filter(pl.col("is_heave_possession") == False)
```

### grade_projected_box {#grade_projected_box}

`grade_projected_box(projections: 'pl.DataFrame', logs: 'pl.DataFrame') -> 'pl.DataFrame'`

How far past projections were from what happened, by day and stat.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `projections` | `DataFrame` |  | `project_box` rows, best as they were stored before tip-off. |
| `logs` | `DataFrame` |  | Player game logs of the same season. |

**Returns**

`PROJECTED_BOX_GRADE_SCHEMA`, one row per game date and `stat` (`min`, the six box stats and `play`). For the box, over players who played: `error` is the mean absolute error, `avg_error` that of the player's season average, `bias` projected minus actual. For each stat, `n` counts rows with a finite actual, projection and average. For `play`, over players not listed Out with a finite probability: `error` is the Brier score of `play_prob`, `avg_error` is null, `bias` the mean chance minus the share who played.

| col_name | type | description |
|---|---|---|
| `season` | Int32 | Season, named by the year it ends (2027 is 2026-27). |
| `game_date` | Date | Game date (US Eastern). |
| `stat` | String | What is graded: min, pts, reb, ast, fg3m, stl, tov, or play (the chance of playing). |
| `n` | Int32 | Player games graded: players who played for the box stats, players not listed Out for play. |
| `error` | Float64 | Mean absolute error of the projection; for play, the Brier score of play_prob. |
| `avg_error` | Float64 | Mean absolute error of the player's season average before the game, on the same rows. Null for play. |
| `bias` | Float64 | Mean projected minus actual; for play, the mean chance minus the share who played. |

**Example**

```python
from sportsdataverse.nba import grade_projected_box, load_nba_stats_player_game_logs, nba_projected_box

# the loader names 2026-27 by its first year
grade = grade_projected_box(nba_projected_box(2027), load_nba_stats_player_game_logs([2026]))
```

### hoopshype_salaries {#hoopshype_salaries}

`hoopshype_salaries(*, proxy: 'Any' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

League-wide NBA player salaries from HoopsHype.

One row per player per contract season (current plus the future seasons
HoopsHype lists), for the whole league (~600 players).

HoopsHype is a Next.js app: the single `/salaries/players/` page paginates
client-side and only ~20 rows survive a static fetch, but each team page
embeds that team's complete roster in `<script id="__NEXT_DATA__">`. This
walks the 30 slugs in `HOOPSHYPE_TEAMS` **serially** -- ~30 requests per
call -- and parses that JSON. A team page that fails is warned about and
skipped rather than aborting the league.

Pacing is environment-tunable, never hardcoded in the fetch path:

============================ ==================================================
`SDV_PY_HOOPSHYPE_DELAY`   seconds slept between team pages (default `0.5`)
============================ ==================================================

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `proxy` | `Any` | `None` | Proxy configuration forwarded to `~sportsdataverse.dl_utils.download` (`requests` `proxies=` shape). |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per player-season with `player_id`, `player`, `first_name`, `last_name`, `team_id`, `team`, `season`, `salary`, `cap_allocation`, `team_option`, `player_option`, `two_way` and `qualifying_offer`. Ids are `Utf8`, money is `Float64`, options are `Boolean`. All 30 pages failing yields a zero-row frame with that schema.

| col_name | type | description |
|---|---|---|
| `player_id` | String | Unique player identifier. |
| `player` | String | Player name. |
| `first_name` | String | Player's first name. |
| `last_name` | String | Player's last name. |
| `team_id` | String | Unique team identifier. |
| `team` | String | Team-side label or team identifier. |
| `season` | Int64 | Season year. |
| `salary` | Float64 | Total cap-counting salary for the season ($). |
| `cap_allocation` | Float64 | Cap allocation for the season (USD). |
| `team_option` | Boolean | Whether the season is a team option. |
| `player_option` | Boolean | Whether the season is a player option. |
| `two_way` | Boolean | Whether it is a two-way contract. |
| `qualifying_offer` | Boolean | Whether it is a qualifying offer. |

**Raises**

| Exception | Description |
|---|---|
| `UserWarning` | Emitted (not raised) per team page that cannot be fetched or parsed; the remaining teams still load. |

**Example**

```python
from sportsdataverse.nba import hoopshype_salaries

salaries = hoopshype_salaries()
print(salaries.shape)

# As pandas

salaries_pd = hoopshype_salaries(return_as_pandas=True)

# Pipeline next step (this season's top-paid)

salaries.filter(pl.col("season") == 2026).sort("salary", descending=True).head()
```

### lineup_play_context {#lineup_play_context}

`lineup_play_context(possessions: 'pl.DataFrame', *, min_poss: 'int' = 0, league_non_transition_ppp: 'float | None' = None, apply_ctg_filters: 'bool' = True, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Roll possessions up into a per-5-man-lineup Play-Context table.

The lineup analogue of `team_play_context`: same metric columns, grouped
by the five players on the floor **for the offense**. Lineups are identified by
`lineup_id` — the five player ids sorted ascending and hyphen-joined — so the
same five players always land in the same bucket regardless of slot order.

Requires the `off_player_1..5` columns from
`~sportsdataverse.nba.nba_possessions.attach_possession_lineups`
(which passes the play-context columns through, so the two compose in either
order).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `possessions` | `DataFrame` |  | Frame from `add_play_context` **with lineups attached**. |
| `min_poss` | `int` | `0` | Drop lineups below this possession count (CTG's tables carry a minimum; 0 keeps everything, which is what the partition identity needs). |
| `league_non_transition_ppp` | `float \| None` | `None` | Pts+/Poss baseline; see `team_play_context`. |
| `apply_ctg_filters` | `bool` | `True` | Drop garbage-time / heave / non-counting possessions first. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per (team, lineup) with `LINEUP_PLAY_CONTEXT_SCHEMA`. Empty input returns a zero-row frame with that schema.

| col_name | type | description |
|---|---|---|
| `offense_team_id` | Int64 | Unique identifier for offense team. |
| `lineup_id` | String | Five-man offensive lineup key: the five player ids sorted numerically ascending and joined with hyphens, so the same five players always share one key regardless of slot order. |
| `off_player_1` | Int64 | Player id of the lineup's first player, which is the lowest of the five ids sorted ascending to match lineup_id. |
| `off_player_2` | Int64 | Player id of the lineup's second player, the second-lowest of the five ids sorted ascending to match lineup_id. |
| `off_player_3` | Int64 | Player id of the lineup's third player, the middle of the five ids sorted ascending to match lineup_id. |
| `off_player_4` | Int64 | Player id of the lineup's fourth player, the second-highest of the five ids sorted ascending to match lineup_id. |
| `off_player_5` | Int64 | Player id of the lineup's fifth player, which is the highest of the five ids sorted ascending to match lineup_id. |
| `poss` | Int64 | Poss. |
| `points` | Int64 | Points scored. |
| `pts_per_100` | Float64 | Offensive efficiency of the lineup, computed as 100 × points / poss. Null when the lineup has no possessions. |
| `transition_poss` | Int64 | Count of the lineup's offensive possessions flagged as transition starts. |
| `transition_points` | Int64 | Points the lineup scored on its transition possessions. |
| `transition_freq` | Float64 | Share of the lineup's possessions that were transition starts, as transition_poss / poss on a 0–1 scale. Null when poss is 0. |
| `transition_pts_per_100` | Float64 | Points per 100 transition possessions for the lineup, computed as 100 × transition_points / transition_poss. Null when the lineup has no transition possessions. |
| `non_transition_pts_per_100` | Float64 | Points per 100 non-transition (halfcourt) possessions for the lineup. Null when the lineup has no halfcourt possessions. |
| `transition_pts_added_per_100` | Float64 | Points added per 100 possessions by transition play, computed as (transition_pts_per_100 − league non-transition points per 100) × transition_freq. The baseline is supplied by the caller or computed from the input frame. |
| `halfcourt_poss` | Int64 | Count of the lineup's offensive possessions that were not transition starts. |
| `halfcourt_pts_per_100` | Float64 | Points per 100 halfcourt (non-transition) possessions; identical to non_transition_pts_per_100. |
| `freq_off_steal` | Float64 | Share of the lineup's possessions that were transition possessions sourced from a steal, as a 0–1 fraction of poss. Null when poss is 0. |
| `freq_off_live_rebound` | Float64 | Share of the lineup's possessions that were transition possessions sourced from a live-ball defensive rebound, as a 0–1 fraction of poss. Null when poss is 0. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | When the `off_player_*` columns are missing. |

**Example**

```python
poss = attach_possession_lineups(add_play_context(enh), oncourt, enh, home_team_id=home)
lu = lineup_play_context(poss, min_poss=25)
print(lu.sort("pts_per_100", descending=True).head())
```

### load_shot_make_model {#load_shot_make_model}

`load_shot_make_model(league_id: 'str' = '00') -> 'xgb.Booster'`

Load the bundled shot-make booster for `league_id` (only `"00"`, the NBA, has one).

Its attributes carry the shot-type levels it was fitted with (`shot_types`, a JSON list),
the train / holdout seasons and the fitting script.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `league_id` | `str` | `'00'` | `"00"` NBA. |

**Returns**

The `xgboost.Booster`.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | No booster is bundled for `league_id`, or the booster's feature names are not `SHOT_MAKE_NUMERIC` plus its shot-type levels. |

**Example**

```python
from sportsdataverse.nba.nba_shot_value import load_shot_make_model
booster = load_shot_make_model("00")
booster.attr("train_seasons")
```

### make_prob_by_context {#make_prob_by_context}

`make_prob_by_context(ptshots: 'pl.DataFrame', *, return_as_pandas: 'bool' = False) -> 'dict[str, pl.DataFrame | pd.DataFrame]'`

Marginal FG% tables by defender distance and by shot clock.

The public API exposes defender-distance and shot-clock only as aggregate
bucket tables (`playerdashptshots`), not per-shot fields, so this
aggregates `Σfgm/Σfga` across players within each bucket.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `ptshots` | `DataFrame` |  | The stacked `playerdashptshots` fixture — one frame with a `result_set` tag (`ClosestDefenderShooting` / `ShotClockShooting`) plus `bucket, fga, fgm`. |
| `return_as_pandas` | `bool` | `False` | Return pandas DataFrames instead of polars. |

**Returns**

`{"defender": frame, "shot_clock": frame}` each with rows per `bucket` (`bucket, fga, fgm, fg_pct`). Missing result sets return the zero-row schema.

**Example**

```python
from sportsdataverse.nba.nba_shot_value import make_prob_by_context
tables = make_prob_by_context(ptshots)
tables["defender"].sort("fg_pct")
```

### make_prob_joint {#make_prob_joint}

`make_prob_joint(defender: 'pl.DataFrame', shot_clock: 'pl.DataFrame', overall_fg_pct: 'float', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Independence-combined defender x shot-clock make probability.

Combines the two marginal FG% tables under a conditional-independence
assumption via odds multipliers: `odds(p) = p/(1-p)`;
`odds_joint = odds_overall * (odds_def/odds_overall) *
(odds_clock/odds_overall)`; `joint = odds_joint/(1+odds_joint)`. This
assumes defender distance and shot-clock effects are independent given the
league baseline — a simplification (a late clock correlates with tighter
defense), documented here so callers weigh it.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `defender` | `DataFrame` |  | The `"defender"` marginal table from `make_prob_by_context` (`bucket, fg_pct`). |
| `shot_clock` | `DataFrame` |  | The `"shot_clock"` marginal table (`bucket, fg_pct`). |
| `overall_fg_pct` | `float` |  | The league overall FG% baseline. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per `(close_def_dist_range, shot_clock_range)`: `close_def_dist_range:Utf8, shot_clock_range:Utf8, joint_fg_pct:Float64`. Empty inputs return the zero-row schema.

No returns table is published for this function: no capture: its inputs come from make_prob_by_context on stats.nba.com tracking data, which answers HTTP 403 to the datacenter IP the docs are built on.

**Example**

```python
from sportsdataverse.nba.nba_shot_value import make_prob_by_context, make_prob_joint
t = make_prob_by_context(ptshots)
joint = make_prob_joint(t["defender"], t["shot_clock"], 0.47)
```

### nba_availability {#nba_availability}

`nba_availability(seasons: 'int | list[int]', *, league: 'str' = 'nba', gleague_bridge: 'bool' = False, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Project games-available % for a season (or seasons) from career GP history.

`avail_pct` is **availability, not skill** -- it is the only output of
this function and is never combined into a value/rating column by this
module (`sportsdataverse.nba.nba_rookie_projection.nba_rookie_projection`
reports it as a separate column too).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | A season (end year, e.g. `2020`) or list of seasons. |
| `league` | `str` | `'nba'` | `"nba"` or `"wnba"`. |
| `gleague_bridge` | `bool` | `False` | When `True`, also pulls each season's G-League (`league_id="20"`) bulk GP as a development-outcome bridge feature before scoring. Best-effort: gracefully absent (never raises) when the G-League bulk call returns no rows for a season; the returned schema is unaffected either way since the bridge column isn't part of the bundled artifact's scored features. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

Frame `player_id:Utf8, season:Int64, avail_pct:Float64` (clipped to `[0, 1]`). Empty `seasons` -> zero-row schema.

No returns table is published for this function: no capture: it reads stats.nba.com, which answers HTTP 403 to the datacenter IP the docs are built on; the function works from a residential IP.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | G League projections have no bundled availability model. |

**Example**

```python
from sportsdataverse.nba import nba_availability
proj = nba_availability(2019)
print(proj.sort("avail_pct").head())
```

### nba_box_events {#nba_box_events}

`nba_box_events(pbp: 'pl.DataFrame', schedule: 'pl.DataFrame') -> 'pl.DataFrame'`

Each player's box counts per stats.nba.com action, the input of the stint and split box.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | `load_nba_stats_pbp` / `load_wnba_stats_pbp` rows (`season`, `game_id`, `order_index`, `team_id`, `person_id`, `player_name`, `player_name_i`, `action_type`, `sub_type`, `description`, `shot_value`). |
| `schedule` | `DataFrame` |  | `load_nba_stats_schedules` / `load_wnba_stats_schedules` rows (`game_id`, `home_team_id`, `away_team_id`). |

**Returns**

Rows in `sportsdataverse._common.game_stints.box_event_schema` (Int64 player ids), `order` the action's `order_index`: one per player action with a count, and one per assist on the made shot's action. An assist whose passer matches no single teammate's name in the game has no row. Games not in `schedule` are dropped.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (the WNBA season is its calendar year). |
| `game_id` | String | stats.nba.com game id (e.g. 0022500101). |
| `team_id` | Int64 | stats.nba.com team id. |
| `player_id` | Int64 | stats.nba.com player (person) id. |
| `order` | Int64 | The action's place in the game: the stint rows' order (stats.nba.com order_index; for college the event's row in the pbp release). |
| `points` | Int64 | Points the player scored: 2 or 3 per made field goal and 1 per made free throw. |
| `fgm` | Int64 | Field goals made. |
| `fga` | Int64 | Field goals attempted. |
| `fg3m` | Int64 | Three-pointers made. |
| `fg3a` | Int64 | Three-pointers attempted. |
| `ftm` | Int64 | Free throws made. |
| `fta` | Int64 | Free throws attempted. |
| `oreb` | Int64 | Offensive rebounds (a team rebound is no player's). |
| `dreb` | Int64 | Defensive rebounds (a team rebound is no player's). |
| `ast` | Int64 | Assists: made field goals the play-by-play credits them as the passer on. |
| `stl` | Int64 | Steals they are credited with. |
| `blk` | Int64 | Shots they blocked. |
| `tov` | Int64 | Turnovers (a team turnover is no player's). |
| `pf` | Int64 | Personal fouls (technicals are not counted). |

**Example**

```python
from sportsdataverse.nba import nba_loaders as L
from sportsdataverse.nba.nba_game_stints import nba_box_events
nba_box_events(L.load_nba_stats_pbp(2025), L.load_nba_stats_schedules(2025)).head()
```

### nba_box_logs {#nba_box_logs}

`nba_box_logs(season: 'str', *, league_id: 'str' = '00', season_type: 'str' = 'Regular Season', fetch: 'Callable[..., pl.DataFrame] | None' = None) -> 'dict[str, pl.DataFrame]'`

Fetch per-player and per-team game logs for a season (bulk, one call each).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `str` |  | NBA season in `"2023-24"` form. |
| `league_id` | `str` | `'00'` | LeagueID (`"00"` NBA). |
| `season_type` | `str` | `'Regular Season'` | SeasonType (`"Regular Season"`). |
| `fetch` | `Callable[..., DataFrame] \| None` | `None` | Injectable `nba_stats_leaguegamelog` replacement for offline tests. |

**Returns**

`{"player": <per-player-game logs>, "team": <per-team-game logs>}` as snake-cased polars frames.

**Example**

```python
from sportsdataverse.nba.nba_box_logs import nba_box_logs
logs = nba_box_logs("2023-24")
print(logs["player"].shape)
```

### nba_coach_careers {#nba_coach_careers}

`nba_coach_careers(seasons: 'int | list[int]', *, league_id: 'str' = '00', season_type: 'str' = 'regular-season', espn: 'bool' = True, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Head-coach careers over `seasons`: `nba_coach_seasons` summed per coach, rates recomputed.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | The seasons the careers cover (a career counts only these). |
| `league_id` | `str` | `'00'` | `"00"` NBA or `"10"` WNBA. |
| `season_type` | `str` | `'regular-season'` | As `nba_coach_seasons`. |
| `espn` | `bool` | `True` | As `nba_coach_seasons`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per `coach_id`, most games first: `teams` (abbreviations, first to last), `seasons`, `first_season`, `last_season`, the summed record and counts and the recomputed rates, with ranks among coaches with at least a full season of games. To build careers from coach seasons already in hand, call `~sportsdataverse._common.coach_seasons.coach_careers` on them.

| col_name | type | description |
|---|---|---|
| `coach_id` | Int64 | stats.nba.com coach id of the head coach (nba_stats_coaches / wnba_stats_coaches). |
| `coach` | String | Head coach's name (stats.nba.com's staff list). |
| `role` | String | HC: head coach (the only role the table carries). |
| `teams` | String | Teams coached, first to last, comma-joined (schools in college, abbreviations in the pros). |
| `seasons` | Int64 | Distinct seasons in the career (only the seasons passed in). |
| `first_season` | Int64 | First season in the career. |
| `last_season` | Int64 | Last season in the career. |
| `games` | Int64 | Games credited to the coach over the seasons passed in. |
| `wins` | Int64 | Wins in the coach's games (final scores). |
| `losses` | Int64 | Losses in the coach's games (final scores). |
| `win_pct` | Float64 | Win fraction: wins divided by games, from the final scores. |
| `pts` | Int64 | Points scored in the coach's games (final scores). |
| `opp_pts` | Int64 | Points allowed in the coach's games (final scores). |
| `pbp_games` | Int64 | The coach's games with published possessions; the ratings and four factors cover these. |
| `poss` | Int64 | Offensive possessions in the coach's games. |
| `opp_poss` | Int64 | Defensive possessions in the coach's games. |
| `poss_pts` | Int64 | Points scored on those possessions (the off_rtg numerator; can differ from pts by a few points a game). |
| `opp_poss_pts` | Int64 | Points allowed on those possessions (the def_rtg numerator). |
| `seconds` | Float64 | Game clock, in seconds, that the coach's possessions used (the pace denominator). |
| `o_fga` | Float64 | The team's field-goal attempts in the coach's games (a four-factor count; null when the source has none). |
| `d_fga` | Float64 | Opponents' field-goal attempts in the coach's games (a four-factor count). |
| `o_fgm` | Float64 | The team's field goals made in the coach's games (a four-factor count; null when the source has none). |
| `d_fgm` | Float64 | Opponents' field goals made in the coach's games (a four-factor count). |
| `o_fg3m` | Float64 | The team's three-pointers made in the coach's games (a four-factor count; null when the source has none). |
| `d_fg3m` | Float64 | Opponents' three-pointers made in the coach's games (a four-factor count). |
| `o_fta` | Float64 | The team's free-throw attempts in the coach's games (a four-factor count; null when the source has none). |
| `d_fta` | Float64 | Opponents' free-throw attempts in the coach's games (a four-factor count). |
| `o_oreb` | Float64 | The team's offensive rebounds in the coach's games (a four-factor count; null when the source has none). |
| `d_oreb` | Float64 | Opponents' offensive rebounds in the coach's games (a four-factor count). |
| `o_dreb` | Float64 | The team's defensive rebounds in the coach's games (a four-factor count; null when the source has none). |
| `d_dreb` | Float64 | Opponents' defensive rebounds in the coach's games (a four-factor count). |
| `o_tov` | Float64 | The team's turnovers in the coach's games (a four-factor count; null when the source has none). |
| `d_tov` | Float64 | Opponents' turnovers in the coach's games (a four-factor count). |
| `o_ff_poss` | Float64 | The team's possessions counted for the turnover rate (the box possessions in college) in the coach's games (a four-factor count; null when the source has none). |
| `d_ff_poss` | Float64 | Opponents' possessions counted for the turnover rate (the box possessions in college) in the coach's games (a four-factor count). |
| `off_rtg` | Float64 | Offensive rating: points scored per 100 offensive possessions, over the coach's games. |
| `def_rtg` | Float64 | Defensive rating: points allowed per 100 defensive possessions, over the coach's games. |
| `net_rtg` | Float64 | Net rating: off_rtg minus def_rtg. |
| `pace` | Float64 | Pace: possessions per 48 minutes (40 with league_id="10", the WNBA), the mean of poss and opp_poss over the game clock those possessions used. |
| `efg_pct` | Float64 | Effective field-goal percentage, (FGM + 0.5 * 3PM) / FGA, as a fraction. |
| `tov_pct` | Float64 | Turnovers per possession, as a fraction. |
| `orb_pct` | Float64 | Offensive rebound rate: offensive rebounds over offensive-rebound chances (own OREB plus the defense's DREB), as a fraction. |
| `ft_rate` | Float64 | Free-throw rate, FTA / FGA. |
| `opp_efg_pct` | Float64 | Opponents' effective field-goal percentage, as a fraction. |
| `opp_tov_pct` | Float64 | Opponents' turnovers per possession (turnovers forced), as a fraction. |
| `opp_orb_pct` | Float64 | Opponents' offensive rebound rate, as a fraction. |
| `opp_ft_rate` | Float64 | Opponents' free-throw rate, FTA / FGA. |
| `win_pct_rank` | Float64 | Rank of win_pct among coaches with at least one full season of games (the most games any team played in a season of the input; null under five) (the highest value ranks 1; ties average). |
| `off_rtg_rank` | Float64 | Rank of off_rtg among coaches with at least one full season of games (the most games any team played in a season of the input; null under five) (the highest value ranks 1; ties average). |
| `def_rtg_rank` | Float64 | Rank of def_rtg among coaches with at least one full season of games (the most games any team played in a season of the input; null under five) (the lowest value ranks 1; ties average). |
| `net_rtg_rank` | Float64 | Rank of net_rtg among coaches with at least one full season of games (the most games any team played in a season of the input; null under five) (the highest value ranks 1; ties average). |
| `pace_rank` | Float64 | Rank of pace among coaches with at least one full season of games (the most games any team played in a season of the input; null under five) (the highest value ranks 1; ties average). |
| `efg_pct_rank` | Float64 | Rank of efg_pct among coaches with at least one full season of games (the most games any team played in a season of the input; null under five) (the highest value ranks 1; ties average). |
| `tov_pct_rank` | Float64 | Rank of tov_pct among coaches with at least one full season of games (the most games any team played in a season of the input; null under five) (the lowest value ranks 1; ties average). |
| `orb_pct_rank` | Float64 | Rank of orb_pct among coaches with at least one full season of games (the most games any team played in a season of the input; null under five) (the highest value ranks 1; ties average). |
| `ft_rate_rank` | Float64 | Rank of ft_rate among coaches with at least one full season of games (the most games any team played in a season of the input; null under five) (the highest value ranks 1; ties average). |
| `opp_efg_pct_rank` | Float64 | Rank of opp_efg_pct among coaches with at least one full season of games (the most games any team played in a season of the input; null under five) (the lowest value ranks 1; ties average). |
| `opp_tov_pct_rank` | Float64 | Rank of opp_tov_pct among coaches with at least one full season of games (the most games any team played in a season of the input; null under five) (the highest value ranks 1; ties average). |
| `opp_orb_pct_rank` | Float64 | Rank of opp_orb_pct among coaches with at least one full season of games (the most games any team played in a season of the input; null under five) (the lowest value ranks 1; ties average). |
| `opp_ft_rate_rank` | Float64 | Rank of opp_ft_rate among coaches with at least one full season of games (the most games any team played in a season of the input; null under five) (the lowest value ranks 1; ties average). |
| `win_pct_pct` | Float64 | Percentile of win_pct among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `off_rtg_pct` | Float64 | Percentile of off_rtg among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `def_rtg_pct` | Float64 | Percentile of def_rtg among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `net_rtg_pct` | Float64 | Percentile of net_rtg among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `pace_pct` | Float64 | Percentile of pace among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `efg_pct_pct` | Float64 | Percentile of efg_pct among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `tov_pct_pct` | Float64 | Percentile of tov_pct among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `orb_pct_pct` | Float64 | Percentile of orb_pct among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `ft_rate_pct` | Float64 | Percentile of ft_rate among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `opp_efg_pct_pct` | Float64 | Percentile of opp_efg_pct among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `opp_tov_pct_pct` | Float64 | Percentile of opp_tov_pct among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `opp_orb_pct_pct` | Float64 | Percentile of opp_orb_pct among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `opp_ft_rate_pct` | Float64 | Percentile of opp_ft_rate among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `win_pct_n` | Int64 | Sample size of win_pct: games. |
| `off_rtg_n` | Int64 | Sample size of off_rtg: offensive possessions. |
| `def_rtg_n` | Int64 | Sample size of def_rtg: defensive possessions. |
| `net_rtg_n` | Int64 | Sample size of net_rtg: offensive plus defensive possessions. |
| `pace_n` | Int64 | Sample size of pace: the games with possessions (pbp_games). |
| `efg_pct_n` | Int64 | Sample size of efg_pct: field-goal attempts. |
| `tov_pct_n` | Int64 | Sample size of tov_pct: turnover-rate possessions. |
| `orb_pct_n` | Int64 | Sample size of orb_pct: offensive-rebound chances. |
| `ft_rate_n` | Int64 | Sample size of ft_rate: field-goal attempts. |
| `opp_efg_pct_n` | Int64 | Sample size of opp_efg_pct: opponents' field-goal attempts. |
| `opp_tov_pct_n` | Int64 | Sample size of opp_tov_pct: opponents' turnover-rate possessions. |
| `opp_orb_pct_n` | Int64 | Sample size of opp_orb_pct: opponents' offensive-rebound chances. |
| `opp_ft_rate_n` | Int64 | Sample size of opp_ft_rate: opponents' field-goal attempts. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | As `nba_coach_seasons`. |

**Example**

```python
from sportsdataverse.nba.nba_coach_seasons import nba_coach_careers
nba_coach_careers(list(range(2016, 2027))).select("coach", "teams", "games", "win_pct").head()
```

### nba_coach_seasons {#nba_coach_seasons}

`nba_coach_seasons(seasons: 'int | list[int]', *, league_id: 'str' = '00', season_type: 'str' = 'regular-season', espn: 'bool' = True, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Head-coach seasons: W-L, ratings and four factors over the games each coach was on the bench for.

One row per season, team and head coach. A coach who took over mid-season gets his games
only. Who coached each game: see `sportsdataverse.nba.nba_coach_seasons`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | A season or list of seasons, named by the year it ends (`2026` is 2025-26). The WNBA season is its calendar year. |
| `league_id` | `str` | `'00'` | `"00"` NBA or `"10"` WNBA. |
| `season_type` | `str` | `'regular-season'` | `"regular-season"` (default), `"playoffs"` or `"play-in"`; the postseason games go to the coach of the team's last regular-season game. |
| `espn` | `bool` | `True` | Read ESPN's per-coach records (2002 on) to split a team-season that changed coach (about 150 requests a season). `False` credits only the seasons one coach had throughout. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per `(season, team_id, coach_id)`: `coach_id` is the stats.nba.com coach id, `team` the team abbreviation, `role` `"HC"`. `team_games` is the team's completed games of `season_type`, `games` / `wins` / `losses` / `win_pct` / `pts` / `opp_pts` the coach's (final scores), `first_game_date` / `last_game_date` his span. `pbp_games`, `poss`, `opp_poss`, `poss_pts`, `opp_poss_pts`, `seconds` and the `o_*` / `d_*` four-factor counts come from his games' possessions, and give `off_rtg`, `def_rtg`, `net_rtg`, `pace` and `efg_pct` .. `opp_ft_rate`. `win_pct` and the twelve rates have `<m>_rank` (1 = best), `<m>_pct` and `<m>_n`, within the season among coaches with half the most games; null under five coaches. Empty input returns that schema with zero rows.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (2026 is 2025-26; the WNBA season is its calendar year). |
| `team_id` | Int64 | stats.nba.com team id (the 10-digit franchise id). |
| `team` | String | Team abbreviation (the stats schedule's). |
| `coach_id` | Int64 | stats.nba.com coach id of the head coach (nba_stats_coaches / wnba_stats_coaches). |
| `coach` | String | Head coach's name (stats.nba.com's staff list). |
| `role` | String | HC: head coach (the only role the table carries). |
| `team_games` | Int64 | The team's completed games in the season (and season type); games < team_games means the coach shared the season. |
| `first_game_date` | Date | Date of the coach's first credited game that season. |
| `last_game_date` | Date | Date of the coach's last credited game that season. |
| `games` | Int64 | Games credited to the coach: each completed game goes to the coach of record for it. |
| `wins` | Int64 | Wins in the coach's games (final scores). |
| `losses` | Int64 | Losses in the coach's games (final scores). |
| `win_pct` | Float64 | Win fraction: wins divided by games, from the final scores. |
| `pts` | Int64 | Points scored in the coach's games (final scores). |
| `opp_pts` | Int64 | Points allowed in the coach's games (final scores). |
| `pbp_games` | Int64 | The coach's games with published possessions; the ratings and four factors cover these. |
| `poss` | Int64 | Offensive possessions in the coach's games. |
| `opp_poss` | Int64 | Defensive possessions in the coach's games. |
| `poss_pts` | Int64 | Points scored on those possessions (the off_rtg numerator; can differ from pts by a few points a game). |
| `opp_poss_pts` | Int64 | Points allowed on those possessions (the def_rtg numerator). |
| `seconds` | Float64 | Game clock, in seconds, that the coach's possessions used (the pace denominator). |
| `o_fga` | Float64 | The team's field-goal attempts in the coach's games (a four-factor count; null when the source has none). |
| `d_fga` | Float64 | Opponents' field-goal attempts in the coach's games (a four-factor count). |
| `o_fgm` | Float64 | The team's field goals made in the coach's games (a four-factor count; null when the source has none). |
| `d_fgm` | Float64 | Opponents' field goals made in the coach's games (a four-factor count). |
| `o_fg3m` | Float64 | The team's three-pointers made in the coach's games (a four-factor count; null when the source has none). |
| `d_fg3m` | Float64 | Opponents' three-pointers made in the coach's games (a four-factor count). |
| `o_fta` | Float64 | The team's free-throw attempts in the coach's games (a four-factor count; null when the source has none). |
| `d_fta` | Float64 | Opponents' free-throw attempts in the coach's games (a four-factor count). |
| `o_oreb` | Float64 | The team's offensive rebounds in the coach's games (a four-factor count; null when the source has none). |
| `d_oreb` | Float64 | Opponents' offensive rebounds in the coach's games (a four-factor count). |
| `o_dreb` | Float64 | The team's defensive rebounds in the coach's games (a four-factor count; null when the source has none). |
| `d_dreb` | Float64 | Opponents' defensive rebounds in the coach's games (a four-factor count). |
| `o_tov` | Float64 | The team's turnovers in the coach's games (a four-factor count; null when the source has none). |
| `d_tov` | Float64 | Opponents' turnovers in the coach's games (a four-factor count). |
| `o_ff_poss` | Float64 | The team's possessions counted for the turnover rate (the box possessions in college) in the coach's games (a four-factor count; null when the source has none). |
| `d_ff_poss` | Float64 | Opponents' possessions counted for the turnover rate (the box possessions in college) in the coach's games (a four-factor count). |
| `off_rtg` | Float64 | Offensive rating: points scored per 100 offensive possessions, over the coach's games. |
| `def_rtg` | Float64 | Defensive rating: points allowed per 100 defensive possessions, over the coach's games. |
| `net_rtg` | Float64 | Net rating: off_rtg minus def_rtg. |
| `pace` | Float64 | Pace: possessions per 48 minutes (40 with league_id="10", the WNBA), the mean of poss and opp_poss over the game clock those possessions used. |
| `efg_pct` | Float64 | Effective field-goal percentage, (FGM + 0.5 * 3PM) / FGA, as a fraction. |
| `tov_pct` | Float64 | Turnovers per possession, as a fraction. |
| `orb_pct` | Float64 | Offensive rebound rate: offensive rebounds over offensive-rebound chances (own OREB plus the defense's DREB), as a fraction. |
| `ft_rate` | Float64 | Free-throw rate, FTA / FGA. |
| `opp_efg_pct` | Float64 | Opponents' effective field-goal percentage, as a fraction. |
| `opp_tov_pct` | Float64 | Opponents' turnovers per possession (turnovers forced), as a fraction. |
| `opp_orb_pct` | Float64 | Opponents' offensive rebound rate, as a fraction. |
| `opp_ft_rate` | Float64 | Opponents' free-throw rate, FTA / FGA. |
| `win_pct_rank` | Float64 | Rank of win_pct within the season among coaches with at least half the most games any team played (null under five coaches) (the highest value ranks 1; ties average). |
| `off_rtg_rank` | Float64 | Rank of off_rtg within the season among coaches with at least half the most games any team played (null under five coaches) (the highest value ranks 1; ties average). |
| `def_rtg_rank` | Float64 | Rank of def_rtg within the season among coaches with at least half the most games any team played (null under five coaches) (the lowest value ranks 1; ties average). |
| `net_rtg_rank` | Float64 | Rank of net_rtg within the season among coaches with at least half the most games any team played (null under five coaches) (the highest value ranks 1; ties average). |
| `pace_rank` | Float64 | Rank of pace within the season among coaches with at least half the most games any team played (null under five coaches) (the highest value ranks 1; ties average). |
| `efg_pct_rank` | Float64 | Rank of efg_pct within the season among coaches with at least half the most games any team played (null under five coaches) (the highest value ranks 1; ties average). |
| `tov_pct_rank` | Float64 | Rank of tov_pct within the season among coaches with at least half the most games any team played (null under five coaches) (the lowest value ranks 1; ties average). |
| `orb_pct_rank` | Float64 | Rank of orb_pct within the season among coaches with at least half the most games any team played (null under five coaches) (the highest value ranks 1; ties average). |
| `ft_rate_rank` | Float64 | Rank of ft_rate within the season among coaches with at least half the most games any team played (null under five coaches) (the highest value ranks 1; ties average). |
| `opp_efg_pct_rank` | Float64 | Rank of opp_efg_pct within the season among coaches with at least half the most games any team played (null under five coaches) (the lowest value ranks 1; ties average). |
| `opp_tov_pct_rank` | Float64 | Rank of opp_tov_pct within the season among coaches with at least half the most games any team played (null under five coaches) (the highest value ranks 1; ties average). |
| `opp_orb_pct_rank` | Float64 | Rank of opp_orb_pct within the season among coaches with at least half the most games any team played (null under five coaches) (the lowest value ranks 1; ties average). |
| `opp_ft_rate_rank` | Float64 | Rank of opp_ft_rate within the season among coaches with at least half the most games any team played (null under five coaches) (the lowest value ranks 1; ties average). |
| `win_pct_pct` | Float64 | Percentile of win_pct among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `off_rtg_pct` | Float64 | Percentile of off_rtg among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `def_rtg_pct` | Float64 | Percentile of def_rtg among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `net_rtg_pct` | Float64 | Percentile of net_rtg among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `pace_pct` | Float64 | Percentile of pace among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `efg_pct_pct` | Float64 | Percentile of efg_pct among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `tov_pct_pct` | Float64 | Percentile of tov_pct among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `orb_pct_pct` | Float64 | Percentile of orb_pct among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `ft_rate_pct` | Float64 | Percentile of ft_rate among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `opp_efg_pct_pct` | Float64 | Percentile of opp_efg_pct among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `opp_tov_pct_pct` | Float64 | Percentile of opp_tov_pct among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `opp_orb_pct_pct` | Float64 | Percentile of opp_orb_pct among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `opp_ft_rate_pct` | Float64 | Percentile of opp_ft_rate among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `win_pct_n` | Int64 | Sample size of win_pct: games. |
| `off_rtg_n` | Int64 | Sample size of off_rtg: offensive possessions. |
| `def_rtg_n` | Int64 | Sample size of def_rtg: defensive possessions. |
| `net_rtg_n` | Int64 | Sample size of net_rtg: offensive plus defensive possessions. |
| `pace_n` | Int64 | Sample size of pace: the games with possessions (pbp_games). |
| `efg_pct_n` | Int64 | Sample size of efg_pct: field-goal attempts. |
| `tov_pct_n` | Int64 | Sample size of tov_pct: turnover-rate possessions. |
| `orb_pct_n` | Int64 | Sample size of orb_pct: offensive-rebound chances. |
| `ft_rate_n` | Int64 | Sample size of ft_rate: field-goal attempts. |
| `opp_efg_pct_n` | Int64 | Sample size of opp_efg_pct: opponents' field-goal attempts. |
| `opp_tov_pct_n` | Int64 | Sample size of opp_tov_pct: opponents' turnover-rate possessions. |
| `opp_orb_pct_n` | Int64 | Sample size of opp_orb_pct: opponents' offensive-rebound chances. |
| `opp_ft_rate_n` | Int64 | Sample size of opp_ft_rate: opponents' field-goal attempts. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league_id` is not `"00"` or `"10"`, or `season_type` is not one of the three above (checked before any data is loaded). |

**Example**

```python
from sportsdataverse.nba.nba_coach_seasons import nba_coach_seasons
coaches = nba_coach_seasons(2026)
coaches.sort("net_rtg", descending=True).select("coach", "team", "games", "wins", "net_rtg").head()

# Without ESPN (only the coaches who had the whole season)

nba_coach_seasons(2026, espn=False)
```

### nba_cup_sim {#nba_cup_sim}

`nba_cup_sim(season: 'int', *, as_of_date: 'dt.date | None' = None, n_sims: 'int' = 10000, seed: 'int' = 20261103, cup_schedule: 'pl.DataFrame | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

NBA Cup sim as of a date: odds to win the group, take a wild card, reach each round and win.

Runs the season sim (`sportsdataverse.nba.nba_season_sim.nba_season_sim`: the as-of
possession ridge with the preseason prior, one rating shift per team per simulated season, the
same seed and draws) with the Cup inside it, ranks every simulated group with the Cup
tiebreakers (`nba_cup_standings`), and plays the knockout: seed 1 hosts the wild card
and seed 2 seed 3 in each conference, the semifinals neutral through 2025-26 and at the
higher seed from 2026-27, the final neutral. A knockout game already played keeps its result.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int` |  | The season, named by the year it ends (`2027` is 2026-27); from 2024. |
| `as_of_date` | `date \| None` | `None` | Games on or after this date are simulated even when they have a score (a backtest). None: every final game counts as played. |
| `n_sims` | `int` | `10000` | Simulated Cups (Monte Carlo error: the `_se` columns). |
| `seed` | `int` | `20261103` | Seeds the generator; the same data and seed give the same output. |
| `cup_schedule` | `DataFrame \| None` | `None` | A `~sportsdataverse.nba.nba_stats.nba_stats_scheduleleaguev2` frame; None fetches it from stats.nba.com (residential connection). |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per team (`team_id`, Int64), sorted by conference, group and mean group rank: the Group Play `wins` / `losses` / `point_diff` so far, the as-of `adj_net_rtg`, `p_win_group`, `p_wild_card`, `p_quarterfinal` (either), `p_semifinal`, `p_final`, `p_champion`, each with its Monte Carlo `_se` (`sqrt(p (1 - p) / n_sims)`), `mean_group_rank` and `n_sims`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (2027 is 2026-27). |
| `as_of_date` | Date | The as-of date: games on or after it are simulated. Null when every final game counts as played. |
| `conference` | String | NBA conference (East / West). |
| `cup_group` | String | The team's NBA Cup group (East Group A .. West Group C). |
| `team_id` | Int64 | stats.nba.com team id (Int64). |
| `wins` | Int64 | Group Play wins in the games already played. |
| `losses` | Int64 | Group Play losses in the games already played. |
| `point_diff` | Int64 | Group Play point differential in the games already played, 0 for a game that went to overtime. |
| `adj_net_rtg` | Float64 | As-of adjusted net rating from the season sim's possession ridge: points per 100 over an average opponent on a neutral court. |
| `p_win_group` | Float64 | Share of simulated Cups in which the team wins its group under the Cup tiebreakers. |
| `p_wild_card` | Float64 | Share of simulated Cups in which the team takes its conference's wild card: the best second-place team. |
| `p_quarterfinal` | Float64 | Share of simulated Cups in which the team reaches the knockout: a group win or the wild card. |
| `p_semifinal` | Float64 | Share of simulated Cups in which the team wins its quarterfinal. |
| `p_final` | Float64 | Share of simulated Cups in which the team reaches the final. |
| `p_champion` | Float64 | Share of simulated Cups the team wins (the final included). |
| `p_win_group_se` | Float64 | Monte Carlo standard error of p_win_group: sqrt(p (1 - p) / n_sims). |
| `p_wild_card_se` | Float64 | Monte Carlo standard error of p_wild_card: sqrt(p (1 - p) / n_sims). |
| `p_quarterfinal_se` | Float64 | Monte Carlo standard error of p_quarterfinal: sqrt(p (1 - p) / n_sims). |
| `p_semifinal_se` | Float64 | Monte Carlo standard error of p_semifinal: sqrt(p (1 - p) / n_sims). |
| `p_final_se` | Float64 | Monte Carlo standard error of p_final: sqrt(p (1 - p) / n_sims). |
| `p_champion_se` | Float64 | Monte Carlo standard error of p_champion: sqrt(p (1 - p) / n_sims). |
| `mean_group_rank` | Float64 | Mean Group Play finish (1-5) over the simulated Cups. |
| `n_sims` | Int64 | Number of simulated Cups behind every share on the row. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `season` is before 2024 or `n_sims < 1`. |

**Example**

```python
import datetime as dt
from sportsdataverse.nba.nba_cup import nba_cup_sim
nba_cup_sim(2027, as_of_date=dt.date(2026, 11, 6)).select("team_id", "p_quarterfinal", "p_champion")
```

### nba_cup_standings {#nba_cup_standings}

`nba_cup_standings(season: 'int', *, as_of_date: 'dt.date | None' = None, cup_schedule: 'pl.DataFrame | None' = None, seed: 'int' = 20261103, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

NBA Cup Group Play standings as of a date, with the official tiebreak order and wild cards.

The rules (NBA.com, "Emirates NBA Cup 101", https://www.nba.com/news/nba-cup-101, read
2026-11-04) are in `sportsdataverse.nba.nba_cup`: Group Play record, then head-to-head,
point differential and points scored in Group Play (overtime excluded), the previous
regular-season record and a random drawing; the wild card is the best second-place team of
each conference by the same order without head-to-head.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int` |  | The season, named by the year it ends (`2027` is 2026-27); from 2024. |
| `as_of_date` | `date \| None` | `None` | Games on or after this date are unplayed. None: every final game counts. |
| `cup_schedule` | `DataFrame \| None` | `None` | A `~sportsdataverse.nba.nba_stats.nba_stats_scheduleleaguev2` frame for the season. None fetches it from stats.nba.com (a residential connection: the site hangs on datacenter IPs). |
| `seed` | `int` | `20261103` | Seeds the random drawing, the last tiebreaker. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per team (stats.nba.com `team_id`, Int64), sorted by conference, group and rank: `group_rank` with `wins` / `losses` / `games_remaining`, the tiebreak inputs `point_diff` / `points` (overtime excluded) / `prior_win_pct`, `tiebreak` (the criterion that placed the team among those with its record; null when the record alone did), `conference_rank` (the group leaders 1-3, then the rest, the wild-card race), `leads_group`, `holds_wild_card` and `knockout_seed` (1-4 on the current table).

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (2027 is 2026-27). |
| `as_of_date` | Date | The as-of date: games on or after it are not counted. Null when every final game counts. |
| `conference` | String | NBA conference (East / West). |
| `cup_group` | String | The team's NBA Cup group (East Group A .. West Group C). |
| `team_id` | Int64 | stats.nba.com team id (Int64). |
| `group_rank` | Int64 | Place in the group (1-5) by Group Play record, then head-to-head, point differential, points scored, the previous season's record and a random drawing. |
| `wins` | Int64 | Group Play wins. |
| `losses` | Int64 | Group Play losses. |
| `games_remaining` | Int64 | Group Play games still to play. |
| `point_diff` | Int64 | Group Play point differential, 0 for a game that went to overtime (the Cup rule). |
| `points` | Int64 | Group Play points scored, overtime points excluded (the Cup rule). |
| `prior_win_pct` | Float64 | The previous regular season's winning percentage, the fourth tiebreaker. |
| `tiebreak` | String | The criterion that placed the team among the teams with its group record: head_to_head, point_diff, points, prior_record or random; null when the record alone did. |
| `conference_rank` | Int64 | Rank in the conference as stats.nba.com orders it: the group leaders 1-3 (the seeding order), then the second-place teams (the wild-card race), then the rest, each by record and the tiebreakers without head-to-head. |
| `leads_group` | Boolean | Whether the team leads (or won) its group. |
| `holds_wild_card` | Boolean | Whether the team holds its conference's wild card on the current table (the best second-place team). |
| `knockout_seed` | Int64 | Knockout seed (1-3 the group leaders by record, 4 the wild card) on the current table; null otherwise. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `season` is before 2024 or the schedule does not hold six groups of five. |

**Example**

```python
import polars as pl
from sportsdataverse.nba.nba_cup import nba_cup_standings
nba_cup_standings(2026).filter(pl.col("knockout_seed").is_not_null())
```
