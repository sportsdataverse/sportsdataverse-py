---
title: "Men's college basketball — additional Python functions — Analytics: ncaa_situation–weighted_avg"
sidebar_label: "Analytics: ncaa_situation–weighted_avg"
sidebar_position: 25
description: "Men's college basketball — additional Python functions — Analytics: ncaa_situation–weighted_avg — function reference in sdv-py, the SportsDataverse Python package."
---
# Men's college basketball — additional Python functions — Analytics: ncaa_situation–weighted_avg

### ncaa_situation_rows {#ncaa_situation_rows}

`ncaa_situation_rows(possessions: 'pl.DataFrame', schedule: 'pl.DataFrame', *, league: 'str' = 'mens', pbp: 'pl.DataFrame | None' = None) -> 'pl.DataFrame'`

Map `ncaa_{mbb,wbb}_possessions` rows onto the situational-splits possession frame.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `possessions` | `DataFrame` |  | `load_ncaa_mbb_possessions` / `load_ncaa_wbb_possessions` rows. |
| `schedule` | `DataFrame` |  | `load_mbb_schedule` / `load_wbb_schedule` rows (`game_id`, `neutral_site`). |
| `league` | `str` | `'mens'` | `"mens"` or `"womens"`. |
| `pbp` | `DataFrame \| None` | `None` | `load_ncaa_mbb_pbp` / `load_ncaa_wbb_pbp` rows of the same contests, for each possession's shots, free throws, turnovers and `is_second_chance`; null without it. |

**Returns**

One row per possession in `~sportsdataverse._common.situational_splits.situation_row_schema` (String player ids).

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends. |
| `game_id` | String | The stats.ncaa.org contest id. |
| `period` | Int64 | Period of the possession; overtimes follow the last regulation period. |
| `possession_number` | Int64 | Order of the possession in the game. |
| `late` | Boolean | True in the 2nd half (men; women before 2016), the 4th quarter (women from 2016) or an overtime: the periods the clutch window can fall in. |
| `start_clock` | Float64 | Seconds left in the period when the possession starts: its length plus the lengths of the later possessions in the period. |
| `end_clock` | Float64 | Seconds left in the period when the possession ends. |
| `offense_team_id` | Int64 | ESPN id of the team with the ball; null for a non-D1 team. |
| `defense_team_id` | Int64 | ESPN id of the team on defense; null for a non-D1 team. |
| `offense_is_home` | Boolean | True when the offense is the (nominal) home team; it signs the running score for the clutch margin. |
| `neutral_site` | Boolean | True for an ESPN neutral-site game (False when ESPN does not carry the game); such a game is in neither the home nor the away split. |
| `points` | Int64 | Points the offense scored on the possession. |
| `fga` | Float64 | Always null: the NCAA possessions carry no fga counts; the four factors come from the team box (ncaa_team_box_count_rows). |
| `fgm` | Float64 | Always null: the NCAA possessions carry no fgm counts; the four factors come from the team box (ncaa_team_box_count_rows). |
| `fg3m` | Float64 | Always null: the NCAA possessions carry no fg3m counts; the four factors come from the team box (ncaa_team_box_count_rows). |
| `fta` | Float64 | Always null: the NCAA possessions carry no fta counts; the four factors come from the team box (ncaa_team_box_count_rows). |
| `ftm` | Float64 | Always null: the NCAA possessions carry no ftm counts; the four factors come from the team box (ncaa_team_box_count_rows). |
| `oreb` | Float64 | Always null: the NCAA possessions carry no oreb counts; the four factors come from the team box (ncaa_team_box_count_rows). |
| `dreb` | Float64 | Always null: the NCAA possessions carry no dreb counts; the four factors come from the team box (ncaa_team_box_count_rows). |
| `tov` | Float64 | Always null: the NCAA possessions carry no tov counts; the four factors come from the team box (ncaa_team_box_count_rows). |
| `ff_poss` | Float64 | Always null: the turnover rate's denominator comes from the team box. |
| `reg_periods` | Int64 | Regulation periods of the game: 4 quarters, or 2 halves. |
| `is_transition` | Boolean | The possession is transition (BB-D7's flag for the pros, the release's own for college). |
| `is_garbage_time` | Boolean | The possession is in garbage time (bigballR's rule; BB-D7 for the pros, the release's flag for college). |
| `is_second_chance` | Boolean | The possession had an offensive rebound; null in college (the NCAA possessions carry no rebound counts). |
| `off_1` | String | Offense player 1 on the floor as the possession starts. |
| `off_2` | String | Offense player 2 on the floor as the possession starts. |
| `off_3` | String | Offense player 3 on the floor as the possession starts. |
| `off_4` | String | Offense player 4 on the floor as the possession starts. |
| `off_5` | String | Offense player 5 on the floor as the possession starts. |
| `def_1` | String | Defense player 1 on the floor as the possession starts. |
| `def_2` | String | Defense player 2 on the floor as the possession starts. |
| `def_3` | String | Defense player 3 on the floor as the possession starts. |
| `def_4` | String | Defense player 4 on the floor as the possession starts. |
| `def_5` | String | Defense player 5 on the floor as the possession starts. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league` is not `"mens"` or `"womens"`, or `pbp` has none of the possessions. |

**Example**

```python
from sportsdataverse.mbb.mbb_loaders import load_mbb_schedule, load_ncaa_mbb_possessions
from sportsdataverse.mbb.mbb_situational import ncaa_situation_rows
rows = ncaa_situation_rows(load_ncaa_mbb_possessions(2025), load_mbb_schedule(2025))
```

### ncaa_stint_rows {#ncaa_stint_rows}

`ncaa_stint_rows(pbp: 'pl.DataFrame', possessions: 'pl.DataFrame', *, league: 'str' = 'mens') -> 'pl.DataFrame'`

Map the stats.ncaa.org pbp and possessions onto the stint-row frame.

One row per event in game order, on the event's lineup: its clock, its points (a free throw's
on the row of its own foul (the latest, or the one logged after it at the same clock reading; not an earlier period's once clock has run)) and the possessions that start at it. A possession starts
at the first event of its `poss_num`; one whose `poss_team` is neither side is dropped.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | `load_ncaa_mbb_pbp` / `load_ncaa_wbb_pbp` rows, in release (game) order, with `period`, `game_seconds` and `poss_num`. |
| `possessions` | `DataFrame` |  | `load_ncaa_mbb_possessions` / `load_ncaa_wbb_possessions` rows (`contest_id`, `poss_num`, `poss_team`, `home`, `away`). |
| `league` | `str` | `'mens'` | `"mens"` (20-minute halves) or `"womens"` (10-minute quarters from 2016, halves before); overtimes are 5 minutes. |

**Returns**

Rows in `sportsdataverse._common.game_stints.stint_row_schema` with String player ids: `period`, `clock` (seconds left in the period after the event), `order` (the event's row in the release) and `is_garbage_time` (the event's own flag).

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season of the action. |
| `game_id` | String | stats.ncaa.org contest id. |
| `home_team_id` | Int64 | Home ESPN team id (null for a non-D1 team). |
| `away_team_id` | Int64 | Away ESPN team id (null for a non-D1 team). |
| `home_1` | String | Home player 1 on the floor. |
| `home_2` | String | Home player 2 on the floor. |
| `home_3` | String | Home player 3 on the floor. |
| `home_4` | String | Home player 4 on the floor. |
| `home_5` | String | Home player 5 on the floor. |
| `away_1` | String | Away player 1 on the floor. |
| `away_2` | String | Away player 2 on the floor. |
| `away_3` | String | Away player 3 on the floor. |
| `away_4` | String | Away player 4 on the floor. |
| `away_5` | String | Away player 5 on the floor. |
| `seconds` | Float64 | Game clock that ran into this action (from the previous action of the period). |
| `home_pts` | Int64 | Points the home team scored on this action; a free throw's points sit on the row of its foul (`ft_foul_order`). |
| `away_pts` | Int64 | Points the away team scored on this action; a free throw's points sit on the row of its foul (`ft_foul_order`). |
| `home_poss` | Int64 | Possessions of the home team that start at this action. |
| `away_poss` | Int64 | Possessions of the away team that start at this action. |
| `period` | Int64 | Period of the action. |
| `clock` | Float64 | Period clock (seconds left) after the event; 0 on the period's last event, which takes the period's tail. |
| `order` | Int64 | The event's row in the pbp release (its place in the game). |
| `is_garbage_time` | Boolean | Whether the event is in garbage time: the release's own is_garbage_time (bigballR's rule). |
| `ft_foul_order` | Int64 | On a free throw whose points moved, the order of its foul's row: the game's latest foul, or the one logged after it at the same clock reading; an earlier period's foul only while no clock has run in the free throw's period. Null on every other row. game_stints puts the free throw's box counts on that row's stint when the shooter is on it. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league` is not `"mens"` or `"womens"`. |

**Example**

```python
from sportsdataverse.mbb.mbb_loaders import load_ncaa_mbb_pbp, load_ncaa_mbb_possessions
from sportsdataverse.mbb.mbb_game_stints import ncaa_stint_rows
rows = ncaa_stint_rows(load_ncaa_mbb_pbp(2025), load_ncaa_mbb_possessions(2025))
```

### ncaa_team_box_count_rows {#ncaa_team_box_count_rows}

`ncaa_team_box_count_rows(team_box: 'pl.DataFrame') -> 'pl.DataFrame'`

Map `ncaa_{mbb,wbb}_team_box` rows onto the four-factor count frame.

Each row is one team's offense in one game: its FGA, FGM, 3PM, FTA, FTM, offensive rebounds and
turnovers, the opponent's defensive rebounds (`d_drb`) and its own possessions (`o_poss`).
`offense_is_home` is the box's own home designation (`team == home`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `team_box` | `DataFrame` |  | `load_ncaa_mbb_team_box` / `load_ncaa_wbb_team_box` rows. |

**Returns**

One row per (game, team) in `~sportsdataverse._common.team_season_rates.COUNT_ROWS_SCHEMA`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (2025 is 2024-25). |
| `game_id` | String | The stats.ncaa.org contest id. |
| `offense_team_id` | Int64 | ESPN id of the team whose offense the row counts; null for a non-D1 team. |
| `defense_team_id` | Int64 | ESPN id of its opponent; null for a non-D1 team. |
| `offense_is_home` | Boolean | True when the team is the game's (nominal) home team in the NCAA team box; a neutral-site game is in neither split. |
| `fga` | Float64 | Field-goal attempts in the game. |
| `fgm` | Float64 | Field goals made in the game. |
| `fg3m` | Float64 | Three-pointers made in the game. |
| `fta` | Float64 | Free-throw attempts in the game. |
| `ftm` | Float64 | Free throws made in the game. |
| `oreb` | Float64 | Offensive rebounds in the game. |
| `dreb` | Float64 | The opponent's defensive rebounds in the game (the other half of the offensive-rebound chances). |
| `tov` | Float64 | Turnovers in the game. |
| `ff_poss` | Float64 | The team box's offensive possessions in the game, the turnover-rate denominator. |

**Example**

```python
from sportsdataverse.mbb.mbb_loaders import load_ncaa_mbb_team_box
from sportsdataverse.mbb.mbb_team_season_rates import ncaa_team_box_count_rows
counts = ncaa_team_box_count_rows(load_ncaa_mbb_team_box(2025))
```

### ncaa_team_coaches {#ncaa_team_coaches}

`ncaa_team_coaches(root: 'str | Path', seasons: 'int | list[int]', *, league: 'str' = 'mens') -> 'pl.DataFrame'`

Every team-season's head coach from a raw-repo tree of stats.ncaa.org roster pages.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `root` | `str \| Path` |  | The `ncaa-mbb-hoops-raw` / `ncaa-wbb-hoops-raw` checkout. |
| `seasons` | `int \| list[int]` |  | A season or list of seasons, named by the year it ends. |
| `league` | `str` | `'mens'` | `"mens"` or `"womens"`. |

**Returns**

One row per page with a coach card, in `NCAA_COACHES_SCHEMA`; `team_id` is the ESPN team id from the season's `teams/json` crosswalk (null when it has none). A season with no crosswalk file is skipped with a warning.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (2025 is 2024-25). |
| `ncaa_team_id` | Int64 | stats.ncaa.org team-season id (the roster page's file name, teams/{id}). |
| `team_id` | Int64 | ESPN team id of the school, from the season's teams/json crosswalk; null when the crosswalk has none. |
| `team` | String | School name as stats.ncaa.org's crosswalk gives it. |
| `coach_id` | Int64 | NCAA person id of the head coach (stats.ncaa.org /people/{id}). |
| `coach` | String | Head coach's name on the page's Coach card. |
| `career_seasons` | Int64 | The coach's seasons as a head coach through this one, every school and division (the card's Seasons). |
| `career_wins` | Int64 | The coach's career wins through this season (the card's Record; the NCAA drops vacated wins). |
| `career_losses` | Int64 | The coach's career losses through this season (the card's Record). |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league` is not `"mens"` or `"womens"`. |

### ncaa_team_game_counts {#ncaa_team_game_counts}

`ncaa_team_game_counts(pbp: 'pl.DataFrame') -> 'pl.DataFrame'`

Each team's shots, free throws, rebounds and turnovers per game, whole and with garbage time split out.

Sums the stats.ncaa.org events by the team that made them (`event_team_espn_team_id`): a
field goal is a `shot_value` 2 or 3 event, a free throw a `shot_value` 1 event, made when
`event_result` is `made`; `oreb` / `dreb` / `tov` count the `Offensive Rebound` /
`Defensive Rebound` / `Turnover` events (team rebounds and team turnovers included,
`Deadball Rebound` not). The `garbage` split is each event's own `is_garbage_time`
(bigballR's flag, the one the possessions release carries); an event with no flag is in
`all` only.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | `load_ncaa_mbb_pbp` / `load_ncaa_wbb_pbp` rows. |

**Returns**

One row per `(season, game_id, team_id, family, split)`: family `all` (split `all`) and family `garbage` (`garbage_time`, `not_garbage_time`, a split with no event of the team has no row), with `game_id` the stats.ncaa.org contest id (Utf8), `team_id` the ESPN team id (Int64; an event of a team without one, a non-D1 side, is dropped) and the `COUNT_COLUMNS` (Int64). Within a game the two garbage rows add up to the `all` row when every event is flagged. An empty input returns that schema with zero rows.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year (the year the season ends). |
| `game_id` | String | The stats.ncaa.org contest id. |
| `team_id` | Int64 | ESPN team id of the team that made the events; events of a side with no ESPN id (non-D1) are dropped. |
| `family` | String | all (the whole game) or garbage. |
| `split` | String | all, or garbage_time / not_garbage_time by each event's is_garbage_time. |
| `fga` | Int64 | Field-goal attempts in the split: the team's shot_value 2 and 3 events in the ncaa pbp. |
| `fgm` | Int64 | Made field goals in the split (event_result made). |
| `fg3a` | Int64 | Three-point attempts in the split (shot_value 3). |
| `fg3m` | Int64 | Made threes in the split. |
| `fta` | Int64 | Free-throw attempts in the split (shot_value 1). |
| `ftm` | Int64 | Made free throws in the split. |
| `oreb` | Int64 | Offensive rebounds in the split (Offensive Rebound events, team rebounds included). |
| `dreb` | Int64 | Defensive rebounds in the split (Defensive Rebound events, team rebounds included). |
| `tov` | Int64 | Turnovers in the split (Turnover events, team turnovers included). |

**Raises**

| Exception | Description |
|---|---|
| `KeyError` | If `pbp` is missing a column it reads. |

**Example**

```python
from sportsdataverse.mbb.mbb_loaders import load_ncaa_mbb_pbp
from sportsdataverse.mbb.mbb_situational import ncaa_team_game_counts
ncaa_team_game_counts(load_ncaa_mbb_pbp(2026)).filter(split="not_garbage_time").head()
```

### ncaa_two_for_one_flags {#ncaa_two_for_one_flags}

`ncaa_two_for_one_flags(possessions: 'pl.DataFrame', pbp: 'pl.DataFrame', *, league: 'str') -> 'pl.DataFrame'`

Append the 2-for-1 choice and its end-of-period outcome to college possessions.

The college version of `~sportsdataverse.nba.nba_possession_flags.add_two_for_one_flags`, with the same
columns, for `ncaa_mbb_possessions` and `ncaa_wbb_possessions`. A possession is in the window when the ball
changed hands with this many seconds left in the period, `(lo, hi]`:

* men: `(47, 60]` through 2014-15 (35-second shot clock), `(42, 55]` since 2015-16 (30 seconds);
* women: `(40, 53]` through 2018-19, `(41, 54]` since 2019-20 (30 seconds throughout).

In the window it is `went` when the first shot leaves at least the era's go floor (41, 36, 34 and 35 seconds in
the order above), `held` when not and the possession ends with a shot clock or less left, else `other` (an
early turnover or trip to the line, or a possession that ended between the two). Every period counts: the men's
halves, the women's quarters (halves through 2014-15) and overtimes. Seasons before 2010-11 get no flag.

What the data cannot tell:

* **Intent.** The window is the NBA's moved to the college floor, because no second of the clock shows college
  teams shooting clearly sooner than usual. Treat `went` as "shot early enough", not as a decision.
* **Fractions of a second.** The clock is whole seconds, also in the last minute, and a possession starts at the
  last reading of the one before. The shot clock itself, and its reset, are not in the data.
* **Late fouling.** In a close men's second half a trailing team fouls to get the ball back, which looks like an
  extra possession. `ncaa_two_for_one_summary` leaves out regulation's last period and overtimes.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `possessions` | `DataFrame` |  | `load_ncaa_mbb_possessions` / `load_ncaa_wbb_possessions` rows, any subset: the clocks and the rest of the period are read from `pbp`. |
| `pbp` | `DataFrame` |  | `load_ncaa_mbb_pbp` / `load_ncaa_wbb_pbp` rows of the same contests, whole contests in the release's row order. |
| `league` | `str` |  | `"mens"` or `"womens"`: which rules apply. |

**Returns**

`possessions` in its own row order with `change_clock`, `first_shot_clock`, `two_for_one`, `extra_possession`, `sequence_points`, `sequence_points_allowed`, `sequence_net` and `margin_at_change` appended. Points are each team's own on its own possessions.

| col_name | type | description |
|---|---|---|
| `game_date` | String | Game date (YYYY-MM-DD). |
| `home` | String | Home. |
| `away` | String | Away record. |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `poss_num` | Int64 | Sequential possession number within the game. |
| `poss_team` | String | Name of the team in possession. |
| `home_1` | String | Name of the home team's on-floor player in lineup slot 1 for the possession, from the substitution walk-forward. |
| `home_2` | String | Name of the home team's on-floor player in lineup slot 2 for the possession, from the substitution walk-forward. |
| `home_3` | String | Name of the home team's on-floor player in lineup slot 3 for the possession, from the substitution walk-forward. |
| `home_4` | String | Name of the home team's on-floor player in lineup slot 4 for the possession, from the substitution walk-forward. |
| `home_5` | String | Name of the home team's on-floor player in lineup slot 5 for the possession, from the substitution walk-forward. |
| `away_1` | String | Name of the away team's on-floor player in lineup slot 1 for the possession, from the substitution walk-forward. |
| `away_2` | String | Name of the away team's on-floor player in lineup slot 2 for the possession, from the substitution walk-forward. |
| `away_3` | String | Name of the away team's on-floor player in lineup slot 3 for the possession, from the substitution walk-forward. |
| `away_4` | String | Name of the away team's on-floor player in lineup slot 4 for the possession, from the substitution walk-forward. |
| `away_5` | String | Name of the away team's on-floor player in lineup slot 5 for the possession, from the substitution walk-forward. |
| `home_score` | Int64 | Home team score at the time of the play. |
| `away_score` | Int64 | Away team score at the time of the play. |
| `pts` | Int64 | Points scored. |
| `is_assisted` | Int64 | Count of the possession's events that carry an assisting second player (0, 1, rarely 2) -- a count, not a flag, kept from the R source for parity. |
| `is_transition` | Int64 | 1 for transition possessions, else 0. |
| `is_garbage_time` | Int64 | 1 for possessions in garbage time under the score-margin and clock rule, else 0. |
| `start_event_type` | String | Event type of the play immediately before the possession's first event (what started it, e.g. a defensive rebound or a made basket), not the possession's own first event. |
| `first_shot_time` | Int64 | Seconds into the possession (poss_length) at its first field-goal attempt; null when the possession had no shot. |
| `first_shot_type` | String | stats.ncaa.org event name of the possession's first field-goal attempt ("Layup", "Three Point Jumper", "Two Point Jumper", "Hook", "Dunk", "Tip In"); null when the possession had no shot. |
| `last_event_time` | Int64 | Seconds into the possession (poss_length) at its final event. |
| `last_event_type` | String | Event type that ended the possession (e.g., a made shot, turnover, or defensive rebound). |
| `contest_id` | String | NCAA contest (game) identifier for the game the possession belongs to, stored as a string. |
| `home_ncaa_team_id` | String | stats.ncaa.org team identifier for the home team. |
| `home_espn_team_id` | String | ESPN home team id (NA for bart-only rows). |
| `away_ncaa_team_id` | String | stats.ncaa.org team identifier for the away team. |
| `away_espn_team_id` | String | ESPN away team id (NA for bart-only rows). |
| `poss_team_ncaa_team_id` | String | stats.ncaa.org team identifier of the team in possession. |
| `poss_team_espn_team_id` | String | ESPN team identifier of the team in possession, via the NCAA-to-ESPN crosswalk. |
| `home_1_player_id` | String | stats.ncaa.org player identifier for the home slot-1 on-floor player. |
| `home_1_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the home slot-1 on-floor player. |
| `home_2_player_id` | String | stats.ncaa.org player identifier for the home slot-2 on-floor player. |
| `home_2_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the home slot-2 on-floor player. |
| `home_3_player_id` | String | stats.ncaa.org player identifier for the home slot-3 on-floor player. |
| `home_3_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the home slot-3 on-floor player. |
| `home_4_player_id` | String | stats.ncaa.org player identifier for the home slot-4 on-floor player. |
| `home_4_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the home slot-4 on-floor player. |
| `home_5_player_id` | String | stats.ncaa.org player identifier for the home slot-5 on-floor player. |
| `home_5_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the home slot-5 on-floor player. |
| `away_1_player_id` | String | stats.ncaa.org player identifier for the away slot-1 on-floor player. |
| `away_1_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the away slot-1 on-floor player. |
| `away_2_player_id` | String | stats.ncaa.org player identifier for the away slot-2 on-floor player. |
| `away_2_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the away slot-2 on-floor player. |
| `away_3_player_id` | String | stats.ncaa.org player identifier for the away slot-3 on-floor player. |
| `away_3_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the away slot-3 on-floor player. |
| `away_4_player_id` | String | stats.ncaa.org player identifier for the away slot-4 on-floor player. |
| `away_4_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the away slot-4 on-floor player. |
| `away_5_player_id` | String | stats.ncaa.org player identifier for the away slot-5 on-floor player. |
| `away_5_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the away slot-5 on-floor player. |
| `espn_game_id` | String | ESPN game id (NA for bart-only rows). |
| `season` | Int64 | Season year. |
| `change_clock` | Float64 | Seconds left in the period, whole seconds, at the change of possession (the previous possession's last play-by-play row; a period's first possession uses its own first row). Set on every possession. |
| `first_shot_clock` | Float64 | Seconds left in the period at the possession's first field-goal attempt; null when it has none. |
| `two_for_one` | String | The 2-for-1 choice, null outside the league and season's window (the NBA window moved to the college floor) and before 2010-11. went when the first shot leaves at least the go floor (men 41 seconds through 2014-15 and 36 since; women 34 through 2018-19 and 35 since), held when not and the possession ends with a shot clock or less left, other otherwise (an early turnover or foul trip, or an end between the two). What happened, not what the team meant. |
| `extra_possession` | Boolean | In the window, whether the offense has the ball again after the defense has had it, in the same period, on a possession whose change clock is above 0 (keeping the ball does not count); null outside it. |
| `sequence_points` | Int64 | In the window, the offense's points on this possession and its later ones in the period; null outside it. |
| `sequence_points_allowed` | Int64 | In the window, the defense's points on its possessions after this one in the period; null outside it. |
| `sequence_net` | Int64 | sequence_points minus sequence_points_allowed; null outside the window. |
| `margin_at_change` | Int64 | The offense's score minus the defense's at the change of possession, from the play-by-play running score. Set on every possession. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league` is unknown, a needed column is missing, a column it would write exists, `contest_id` differs in dtype between the frames, or a possession is not in `pbp`. |

**Example**

```python
from sportsdataverse.mbb import load_ncaa_mbb_pbp, load_ncaa_mbb_possessions, ncaa_two_for_one_flags
poss = ncaa_two_for_one_flags(load_ncaa_mbb_possessions(2026), load_ncaa_mbb_pbp(2026), league="mens")
print(poss.group_by("two_for_one").len())

# The women's game

from sportsdataverse.wbb import load_ncaa_wbb_pbp, load_ncaa_wbb_possessions
w = ncaa_two_for_one_flags(load_ncaa_wbb_possessions(2026), load_ncaa_wbb_pbp(2026), league="womens")
```

### ncaa_two_for_one_summary {#ncaa_two_for_one_summary}

`ncaa_two_for_one_summary(flagged: 'pl.DataFrame', *, league: 'str', by: 'tuple[str, ...]' = ('poss_team',), exclude_garbage: 'bool' = True, late_margin_max: 'int | None' = None, n_boot: 'int' = 1000, ci: 'float' = 0.9, seed: 'int' = 0) -> 'pl.DataFrame'`

How often college teams shoot early near a period's end, and what the rest of the period brings.

The columns of `~sportsdataverse.nba.nba_possession_flags.two_for_one_summary`, from
`ncaa_two_for_one_flags` rows. Descriptive, not causal: `net_diff` is not the value of going 2-for-1, and in
college an early shot is mostly just an early shot (see the flags' notes).

Kept by default: possessions with a `two_for_one` value in the periods before regulation's last one, outside
garbage time. The NBA summary keeps close last periods; here late fouling fills them, so `late_margin_max=10` has
to be asked for.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `flagged` | `DataFrame` |  | `ncaa_two_for_one_flags` output with every possession of each contest. |
| `league` | `str` |  | `"mens"` or `"womens"`: which period is regulation's last. |
| `by` | `tuple[str, ...]` | `('poss_team',)` | Group columns; `()` for one league row. Default `("poss_team",)`. |
| `exclude_garbage` | `bool` | `True` | Drop `is_garbage_time` possessions. Default True. |
| `late_margin_max` | `int \| None` | `None` | Keep regulation's last period and overtimes when `\|margin_at_change\|` is up to this. Default None: leave those periods out. |
| `n_boot` | `int` | `1000` | Bootstrap replicates, at least 1. Default 1000. |
| `ci` | `float` | `0.9` | Interval coverage, strictly between 0 and 1. Default 0.90. |
| `seed` | `int` | `0` | Bootstrap seed. Default 0. |

**Returns**

One row per group, sorted by `by`: the `by` columns, then `games`, `n_went`, `n_held`, `n_other`, `go_rate`, the `extra_rate_*` and `net_*` columns and `net_diff` with its interval. Zero rows when no possession is kept.

| col_name | type | description |
|---|---|---|
| `poss_team` | String | Name of the offense (the default by group). |
| `games` | Int64 | Contests with at least one kept window possession for the group. |
| `n_went` | Int64 | Kept window possessions whose first shot left at least the go floor. |
| `n_held` | Int64 | Kept window possessions that used the clock down and left the opponent the last shot. |
| `n_other` | Int64 | Kept window possessions that were neither (an early turnover or foul trip, or an end between the shot clock and the floor). |
| `go_rate` | Float64 | n_went over n_went plus n_held; null when the group has neither. |
| `extra_rate_went` | Float64 | Share of went possessions whose offense got the ball back after the opponent's possession. |
| `extra_rate_held` | Float64 | Share of held possessions whose offense got the ball back after the opponent's possession. |
| `extra_rate_1s_went` | Float64 | As extra_rate_went, counting the ball back only with 1 second or more on its change clock. The college clock is whole seconds, so it equals extra_rate_went. |
| `extra_rate_1s_held` | Float64 | As extra_rate_held, counting the ball back only with 1 second or more on its change clock. The college clock is whole seconds, so it equals extra_rate_held. |
| `net_went` | Float64 | Mean sequence_net (the offense's rest-of-period points minus the defense's) of went possessions. |
| `net_held` | Float64 | Mean sequence_net of held possessions. |
| `net_other` | Float64 | Mean sequence_net of other possessions (a sensitivity; not in the comparison). |
| `net_diff` | Float64 | Went minus held sequence_net within 1-second change_clock bins, averaged with each bin weighted by its went plus held count. Early turnovers and foul trips are other, so not in it. Descriptive, not the value of an early shot. |
| `net_diff_lo` | Float64 | Lower end of net_diff's interval (90% by default) from a bootstrap that resamples whole games. |
| `net_diff_hi` | Float64 | Upper end of net_diff's interval (90% by default) from a bootstrap that resamples whole games. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league` is unknown, a needed column is missing, `n_boot` is below 1, or `ci` is not strictly between 0 and 1. |

**Example**

```python
from sportsdataverse.mbb import ncaa_two_for_one_summary
# poss: ncaa_two_for_one_flags output
print(ncaa_two_for_one_summary(poss, league="mens", by=("season",)))

# Per team

ncaa_two_for_one_summary(poss, league="mens").sort("n_went", descending=True).head()
```

### order_lineup {#order_lineup}

`order_lineup(player_codes_and_ids: 'list[dict[str, str]]', players_by_id: 'dict[str, dict[str, Any]]', team_season: 'str') -> 'list[dict[str, str]]'`

Order a 5-man lineup `X1_X2_X3_X4_X5` into PG/SG/SF/PF/C slot order.

Faithful port of `PositionUtils.orderLineup` (`PositionUtils.ts:696-761`).
Greedily fits each player (in input order) to their best-scoring slot via
`_fit_player` (dominated by `pos_class_to_score` on the
player's `posClass`, tie-broken by their raw `posConfidences`),
evicting and recursively re-fitting any player displaced along the way,
then applies `apply_relative_positional_overrides` (keyed on
`team_season`) as a final hand-tuned correction pass.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `player_codes_and_ids` | `list[dict[str, str]]` |  | The lineup membership, each a `{"code": ..., "id": ...}` dict. Order does not affect the final result (the slot-fitting algorithm is order-invariant by construction -- displaced players are always re-fit). |
| `players_by_id` | `dict[str, dict[str, Any]]` |  | Per-player positional info keyed by `id`, each a `{"posConfidences": [pg, sg, sf, pf, c], "posClass": "..."}` dict (the tradPosList-ordered raw confidence scores plus the classifier's `ID_TO_POSITION`-keyed class label). |
| `team_season` | `str` |  | Key into `RELATIVE_POSITION_FIXES` for the final override pass. |

**Returns**

A 5-element list of `{"code": ..., "id": ...}` dicts in PG/SG/SF/PF/C order.

**Example**

```python
::

from sportsdataverse.mbb.mbb_positions import order_lineup
players_by_id = {
    "Cowan, Anthony": {"posConfidences": [60, 40, 10, 0, 0], "posClass": "s-PG"},
    "Ayala, Eric": {"posConfidences": [40, 60, 10, 0, 0], "posClass": "CG"},
}
order_lineup(
    [{"code": "AnCowan", "id": "Cowan, Anthony"},
     {"code": "ErAyala", "id": "Ayala, Eric"}],
    players_by_id, "",
)
```

### pos_class_to_score {#pos_class_to_score}

`pos_class_to_score(pos_class: 'str') -> 'int'`

Ordinal "positional weight" for a position class, PG=1000..C=8000.

Faithful port of `PositionUtils.posClassToScore` (`PositionUtils.ts:629-654`,
a literal `switch`). Unmapped classes default to `4000` (the TS
default-case comment notes "won't happen").

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pos_class` | `str` |  | A position-class code (e.g. `"PG"`, `"WF"`, `"C"`). |

**Returns**

The class's ordinal score.

**Example**

```python
::

from sportsdataverse.mbb.mbb_positions import pos_class_to_score
pos_class_to_score("WF")
```

### project_bracket {#project_bracket}

`project_bracket(resume: 'pl.DataFrame', auto_bids: 'set[str]', *, league: 'str' = 'mens', field_size: 'int | None' = None) -> 'pl.DataFrame'`

Select and seed a tournament field from a per-team résumé frame.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `resume` | `DataFrame` |  | One row per (season, team_id) with `adj_em_z, sos, wab, quad1_w`: the frame `mbb_strength_of_schedule()` or `wbb_strength_of_schedule()` returns. With its `eligible` column, teams barred from the tournament are left out of the field. |
| `auto_bids` | `set[str]` |  | `team_id` set of conference auto-bid teams (see `~sportsdataverse.mbb.mbb_college_season.conference_auto_bids`); always in the field. |
| `league` | `str` | `'mens'` | `"mens"` or `"womens"`. It picks the season's field size; the blend is league-agnostic. |
| `field_size` | `int \| None` | `None` | Tournament field size. `None` (default) is the season's own: men 65 teams from 2001, 68 from 2011 and 76 from 2027; women 64 through 2021, 68 from 2022 and 76 from 2027. |

**Returns**

One row per input team: `season, team_id, resume_score, projected_seed` (1-16, null outside the field; the lowest at-large and auto-bid teams share a slot with their opening-game opponent, four of each kind in a 68-team field and 12 in a 76-team field, so every line has four slots), `at_large_prob` (logistic in `resume_score` centered on the selection cutoff -- every selected at-large clears 0.5), `auto_bid`, `at_large_rank` (1 = the best résumé without an auto-bid; null for auto-bids), `bid` (exactly `field_size` true, or every scored team when there are fewer). A team that is not eligible, or whose résumé is still incomplete (no Division I game yet), is not scored: null numbers and no bid, last in its season.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by its end year (2024 is 2023-24). |
| `team_id` | String | ESPN team id (Utf8). |
| `resume_score` | Float64 | Committee-style résumé: 0.35 * adj_em_z + 0.20 * z(sos) + 0.35 * z(wab) + 0.10 * z(quad1_w), over the scored teams. Null for a team that is not eligible or has no Division I game yet. |
| `projected_seed` | Int64 | Projected seed line, 1-16. The lowest at-large teams and auto-bids play the opening games in pairs (four of each in a 68-team field, 12 of each in a 76-team field), so every line has four slots. Null outside the field. |
| `at_large_prob` | Float64 | At-large probability: a logistic in resume_score centered midway between the last at-large team in and the first out. |
| `auto_bid` | Boolean | True for a scored team the caller listed in auto_bids. |
| `at_large_rank` | Int64 | Order among scored teams without an auto-bid, by resume_score (1 = best). Null for auto-bids and unscored teams. |
| `bid` | Boolean | In the projected field. |

**Example**

```python
from sportsdataverse.mbb import mbb_strength_of_schedule, project_bracket
resume = mbb_strength_of_schedule([2025])
field = project_bracket(resume, auto_bids={"2", "150"})

:func:`mbb_bracketology` does both steps and works out the auto-bids itself.
```

### regress_shot_quality {#regress_shot_quality}

`regress_shot_quality(stat: 'float', pos: 'int', feat: 'str', player: 'dict[str, Any]') -> 'float'`

Shrink a small-sample shot-quality stat toward its positional average.

Faithful port of `PositionUtils.regressShotQuality`
(`PositionUtils.ts:216-258`). Only the three relative shot-quality
features (`calc_three_relative` / `calc_rim_relative` /
`calc_mid_relative`) are regressed; any other `feat` passes `stat`
through unchanged. A player is regressed toward the positional average
whenever the relevant shot volume is below `max(0.25 * total_fga, 15)`
(i.e. under 25% of their attempts come from that zone, floored at 15
attempts). A `center` (`pos == 4`) who took 0-2 threes and made none is
left at `0` to avoid widespread changes.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `stat` | `float` |  | The raw (unregressed) feature value. |
| `pos` | `int` |  | Position index (`0=pg` ... `4=c`). |
| `feat` | `str` |  | Feature field name (only the three relative shot-quality keys trigger regression; anything else is a passthrough). |
| `player` | `dict[str, Any]` |  | The player stat dict; reads `total_off_fga` and the per-feature volume field (`total_off_{3p,2pmid,2prim}_attempts`), each shaped `{"value": N}`. |

**Returns**

The regressed feature value (or `stat` unchanged when the feature is not regressed, volume is sufficient, or the center-3s carve-out fires).

**Raises**

| Exception | Description |
|---|---|
| `KeyError` | If `player` lacks `total_off_fga` (faithful to the TS, which throws on the same missing field). |

**Example**

```python
from sportsdataverse.mbb.mbb_positions import regress_shot_quality
player = {"total_off_fga": {"value": 25},
          "total_off_3p_attempts": {"value": 1}}
regress_shot_quality(-15.5, 2, "misc_feature", player)

# Low-volume shrink toward the positional average

regress_shot_quality(100, 3, "calc_rim_relative",
    {"total_off_fga": {"value": 25},
     "total_off_2prim_attempts": {"value": 8}})
```

### strength_of_schedule {#strength_of_schedule}

`strength_of_schedule(results: 'pl.DataFrame', ratings: 'pl.DataFrame', *, league: 'str' = 'mens') -> 'pl.DataFrame'`

Per-team SoS + Quad 1-4 record + WAB from completed games and ratings.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `results` | `DataFrame` |  | Games with `game_id, season, home_team_id, away_team_id, home_score, away_score, neutral_site`. Games without a result (null or equal scores, which is how ESPN ships one not played) are ignored, and so are games `status_type_completed` marks unfinished, when that column is there. |
| `ratings` | `DataFrame` |  | One row per team and season with `season, team_id, adj_em, rank` (the `mbb_team_ratings` output). `results`' team ids (or ESPN's `home_id` / `away_id`) are cast to the dtype of `ratings['team_id']`. |
| `league` | `str` | `'mens'` | `"mens"` or `"womens"` (quad thresholds, HFA, bubble EM). |

**Returns**

One row per (season, team_id): `season, team_id, sos, sos_rank, wab, quad1_w .. quad4_l, quality_wins`. `sos` is the mean opponent `adj_em` (rank 1 = hardest schedule); quads follow the NET venue-adjusted opponent-rank thresholds; `quality_wins` is Quad-1 + Quad-2 wins; `wab` is actual wins minus a bubble-quality team's expected wins against the same schedule. Empty input returns the schema with zero rows.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year. |
| `team_id` | String | Unique team identifier. |
| `sos` | Float64 | Strength of schedule. |
| `sos_rank` | Int64 | Rank of sos within the season, 1 = the hardest schedule (ties share the better rank). |
| `wab` | Float64 | Wins above bubble. |
| `quad1_w` | Int64 | Wins against Quad 1 opponents: ranked 1-30 at home, 1-50 neutral or 1-75 away (women: 1-25, 1-35 and 1-45), by the ratings frame's rank. |
| `quad1_l` | Int64 | Losses against Quad 1 opponents: ranked 1-30 at home, 1-50 neutral or 1-75 away (women: 1-25, 1-35 and 1-45), by the ratings frame's rank. |
| `quad2_w` | Int64 | Wins against Quad 2 opponents: ranked 31-75 at home, 51-100 neutral or 76-135 away (women: 26-55, 36-65 and 46-80), by the ratings frame's rank. |
| `quad2_l` | Int64 | Losses against Quad 2 opponents: ranked 31-75 at home, 51-100 neutral or 76-135 away (women: 26-55, 36-65 and 46-80), by the ratings frame's rank. |
| `quad3_w` | Int64 | Wins against Quad 3 opponents: ranked 76-160 at home, 101-200 neutral or 136-240 away (women: 56-90, 66-105 and 81-130), by the ratings frame's rank. |
| `quad3_l` | Int64 | Losses against Quad 3 opponents: ranked 76-160 at home, 101-200 neutral or 136-240 away (women: 56-90, 66-105 and 81-130), by the ratings frame's rank. |
| `quad4_w` | Int64 | Wins against Quad 4 opponents: ranked below 160 at home, 200 neutral or 240 away (women: 90, 105 and 130), by the ratings frame's rank. |
| `quad4_l` | Int64 | Losses against Quad 4 opponents: ranked below 160 at home, 200 neutral or 240 away (women: 90, 105 and 130), by the ratings frame's rank. |
| `quality_wins` | Int64 | Quad 1 plus Quad 2 wins (quad1_w + quad2_w). |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a team id in `results` has no safe cast to `ratings['team_id']`'s dtype. |

**Example**

```python
from sportsdataverse.mbb.mbb_strength_of_schedule import strength_of_schedule
resume = strength_of_schedule(results, ratings)
```

### test_positional_aware_filter {#test_positional_aware_filter}

`test_positional_aware_filter(sorted_to_test: 'list[dict[str, str]]', pve_frags: 'list[dict[str, Any]]', nve_frags: 'list[dict[str, Any]]') -> 'bool'`

Check a positional-aware filter (from `build_positional_aware_filter`)

against a sorted (`order_lineup`-ordered) lineup array.

Faithful port of `PositionUtils.testPositionalAwareFilter`
(`PositionUtils.ts:831-858`). A fragment matches if any of its
position-restricted slots (or, when `pos` is empty, any slot at all)
has a `code`/`id` containing the fragment's filter text
(case-insensitive substring match). Every positive fragment must match
(vacuously true if there are none); no negative fragment may match
(vacuously true if there are none).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `sorted_to_test` | `list[dict[str, str]]` |  | The ordered lineup, each a `{"id": ..., "code": ...}` dict (as returned by `order_lineup`). |
| `pve_frags` | `list[dict[str, Any]]` |  | Positive-filter fragments (must ALL match). |
| `nve_frags` | `list[dict[str, Any]]` |  | Negative-filter fragments (NONE may match). |

**Returns**

Whether the lineup satisfies both the positive and negative filters.

**Example**

```python
::

from sportsdataverse.mbb.mbb_positions import test_positional_aware_filter
lineup = [{"code": "AnCowan", "id": "Cowan, Anthony"}]
test_positional_aware_filter(lineup, [{"filter": "cowan", "pos": []}], [])
```

### using_roster_pos {#using_roster_pos}

`using_roster_pos(pos_class: 'str', roster_pos: 'str | None') -> 'tuple[str, str | None]'`

Reconcile a stats-derived position class against roster metadata.

Faithful port of `PositionUtils.usingRosterPos` (`PositionUtils.ts:583-626`).
When the classifier landed on an "unsure" bucket (`"G?"`/`"F/C?"`),
roster info narrows it (a roster `"C"` always wins outright); otherwise
an obviously-wrong stats classification is compromised toward the
roster-implied side, gated by `pos_class_to_score` thresholds.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pos_class` | `str` |  | The stats-derived position class. |
| `roster_pos` | `str \| None` |  | The roster-reported position (`"G"`/`"F"`/`"C"`), or `None`/`""` when unknown. `if (rosterPos)` (ts:587) is a plain JS truthiness check on a string -- `""` and `None` behave identically (both mean "no correction"), so `if not roster_pos` is the faithful Python mirror, not an `is None` landmine. |

**Returns**

A `(position, info)` tuple. `info` is `None` when no correction/explanation applies (matches the TS `undefined`), else a human-readable note on why the position was adjusted.

**Example**

```python
from sportsdataverse.mbb.mbb_positions import using_roster_pos
using_roster_pos("G?", "C")
```

### weighted_avg {#weighted_avg}

`weighted_avg(mutable_acc: 'LineupStatSet', obj: 'LineupStatSet') -> 'None'`

Merge `obj` into `mutable_acc` with possession weighting.

Faithful port of `LineupUtils.weightedAvg` (`LineupUtils.ts:645`).
Mutates `mutable_acc` in place (matching the upstream mutable-state
contract) and returns `None`. Each call accumulates a **weighted
sum**, not a weighted average -- the companion `complete_weighted_avg`
(upstream `LineupUtils.ts:752`) divides by the
accumulated weight totals to finish the average. The per-field weight
used at each merge step is derived from `obj`'s *own* totals (e.g.
that single lineup's `total_off_fga`), not from any running total on
`mutable_acc` -- callers accumulating many lineups must call
`weighted_avg` once per lineup so every lineup contributes its own
weight.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `mutable_acc` | `LineupStatSet` |  | The running accumulator (`LineupStatSet`). Mutated in place; fields absent from the accumulator are initialized to `{"value": 0.0}` (plus `old_value` / `override` when `obj`'s field carries a luck-adjustment `override` marker) before `obj`'s contribution is added. |
| `obj` | `LineupStatSet` |  | The per-lineup `LineupStatSet` document to merge in. |

**Returns**

None. `mutable_acc` is mutated in place.

**Raises**

| Exception | Description |
|---|---|
| `NotImplementedError` | If `obj` carries a `game_info` key -- that merge branch is deliberately deferred (see module docstring). |

**Example**

```python
from sportsdataverse.mbb.mbb_lineup_stats import weighted_avg

acc: dict = {}
weighted_avg(acc, lineup_a)
weighted_avg(acc, lineup_b)
print(acc["off_poss"]["value"])  # plain sum (SUM_FIELDS)

# Two-lineup possession-weighted merge

acc = {}
for lineup in three_lineups:
    weighted_avg(acc, lineup)
# Call complete_weighted_avg(acc) to turn weighted sums into rates.
```
