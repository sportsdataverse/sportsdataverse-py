---
title: "NBA — additional Python functions — NBA Stats API: pbp_canonical–pbp_possession"
sidebar_label: "NBA Stats API: pbp_canonical–pbp_possession"
sidebar_position: 5
description: "NBA — additional Python functions — NBA Stats API: pbp_canonical–pbp_possession — function reference in sdv-py, the SportsDataverse Python package."
---
# NBA — additional Python functions — NBA Stats API: pbp_canonical–pbp_possession

### nba_pbp_canonical {#nba_pbp_canonical}

`nba_pbp_canonical(pbp: 'pl.DataFrame', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Add the canonical cross-league columns to `nba_stats_pbp` / `wnba_stats_pbp` rows.

The returns table describes each column; the module docstring
(`sportsdataverse.nba.nba_pbp_canonical`) gives the rules and the mapping from `sub_type` to the
NCAA values. Existing columns are kept and rows keep their order; a column of the same name is replaced,
so the function can run twice.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | `load_nba_stats_pbp` / `load_wnba_stats_pbp` rows, whole games; `order_index` orders the score carry-forward within each `game_id`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

`pbp` with the canonical columns appended. Empty input gives zero rows with them. When `pbp` has the NBA release's `off_player_n` / `def_player_n` slots, the on-floor ten follow in both orientations under the NCAA names: `off_player_n_id` / `def_player_n_id` and `home_n_player_id` / `away_n_player_id`.

| col_name | type | description |
|---|---|---|
| `order_index` | Int64 | Stable within-game ordering index for events after pbpstats-style reordering of the raw feed. |
| `action_number` | Int64 | Stats API action number of the event within the game; gaps mark actions the feed removed. |
| `clock` | String | Game clock remaining in the period as an ISO-8601 duration (e.g. PT11M42.00S). |
| `period` | Int64 | Period of the action (1-4 regulation, 5+ overtime). |
| `team_id` | Int64 | Stats API team id of the action's team; 0 for neutral actions. |
| `team_tricode` | String | Three-letter code of the action's team (e.g. GSW); empty for neutral actions. |
| `person_id` | Int64 | Stats API id on the action: the player's id on a player action, and the team's id on a team rebound, turnover or timeout (where `team_id` is 0). |
| `player_name` | String | Last name of the action's primary player; empty for team and neutral actions. |
| `player_name_i` | String | Initial-and-last-name form of the primary player (e.g. "S. Curry"). |
| `x_legacy` | Int64 | Shot x coordinate on the legacy stats court grid (tenths of a foot from the basket); 0 off shots. |
| `y_legacy` | Int64 | Shot y coordinate on the legacy stats court grid (tenths of a foot from the basket); 0 off shots. |
| `shot_distance` | Int64 | Shot distance in feet; 0 on non-shot actions. |
| `shot_result` | String | Made or Missed on a shot; empty otherwise. |
| `is_field_goal` | Int64 | 1 when the action is a field-goal attempt, else 0. |
| `score_home` | String | Home score after the action, as text. Blank on non-scoring rows; through 2017 most of them post `"0"` instead. `home_score` carries the running score. |
| `score_away` | String | Visitor score after the action, as text. Blank on non-scoring rows; through 2017 most of them post `"0"` instead. `away_score` carries the running score. |
| `points_total` | Int64 | Combined home + visitor score after the action (running game total). |
| `location` | String | Side of the action: `h` (home) or `v` (visitor); blank (`""` or `" "`) on period, Instant Replay and ejection rows and on some foul and timeout rows. |
| `description` | String | Text description of the action (e.g. "Curry 26' 3PT Jump Shot (3 PTS)"). |
| `action_type` | String | Action family (e.g. Made Shot, Missed Shot, Free Throw, Rebound, Turnover, Foul, Substitution, period). |
| `sub_type` | String | Action subtype (e.g. Jump Shot, Driving Layup, Personal, Bad Pass, start, end). |
| `video_available` | Int64 | 1 when the stats site has video of the action, else 0. |
| `shot_value` | Int64 | Points a field-goal attempt was worth (2 or 3); 0 on free throws and non-shot actions. |
| `action_id` | Int64 | Sequential id of the action in the feed's order (1-based); unlike action_number it has no gaps. |
| `game_id` | String | Ten-character stats API game id (e.g. "0022500100"), shared by every action in the game. |
| `seconds_remaining` | Float64 | State: seconds left in the period after the event. |
| `event_type` | String | The release's event type (made_shot, missed_shot, rebound, foul, free_throw, turnover, ...). |
| `is_made_shot` | Boolean | Whether the event is a made field goal. |
| `is_missed_shot` | Boolean | Whether the event is a missed field goal. |
| `is_free_throw` | Boolean | Whether the event is a free throw attempt. |
| `is_rebound` | Boolean | Whether the event is a rebound. |
| `is_turnover` | Boolean | Whether the event is a turnover. |
| `is_foul` | Boolean | Whether the event is a foul. |
| `is_substitution` | Boolean | Whether the event is a substitution. |
| `is_jump_ball` | Boolean | Whether the event is a jump ball. |
| `is_timeout` | Boolean | Whether the event is a timeout. |
| `is_period` | Boolean | Whether the event is a period start or end marker. |
| `possession_number` | Int64 | The possession's number in the game (the possessions release's). |
| `off_player_1` | Int64 | NBA Stats player id of offensive on-court player 1 of 5 during the event. |
| `off_player_2` | Int64 | NBA Stats player id of offensive on-court player 2 of 5 during the event. |
| `off_player_3` | Int64 | NBA Stats player id of offensive on-court player 3 of 5 during the event. |
| `off_player_4` | Int64 | NBA Stats player id of offensive on-court player 4 of 5 during the event. |
| `off_player_5` | Int64 | NBA Stats player id of offensive on-court player 5 of 5 during the event. |
| `def_player_1` | Int64 | NBA Stats player id of defensive on-court player 1 of 5 during the event. |
| `def_player_2` | Int64 | NBA Stats player id of defensive on-court player 2 of 5 during the event. |
| `def_player_3` | Int64 | NBA Stats player id of defensive on-court player 3 of 5 during the event. |
| `def_player_4` | Int64 | NBA Stats player id of defensive on-court player 4 of 5 during the event. |
| `def_player_5` | Int64 | NBA Stats player id of defensive on-court player 5 of 5 during the event. |
| `season` | Int64 | Season, named by the year it ends (the WNBA season is its calendar year). |
| `home_team_id` | Int64 | Home team id: the team the game's `location` `h` rows most often carry. |
| `away_team_id` | Int64 | Away team id: the team the game's `location` `v` rows most often carry. |
| `home_score` | Int64 | Home team's running score (Int64): the last posted `score_home` in `order_index` order, 0 before the first score. A `"0"`/`"0"` row (most non-scoring rows through 2017) is not read; a period row is read unless it lowers the score. |
| `away_score` | Int64 | Away team's running score (Int64), carried forward like `home_score`. |
| `ft_number` | Int64 | Which free throw of the trip this attempt is (the 1 of `Free Throw 1 of 2`); null on technical and other free throws without a count, and on every other row. |
| `ft_attempts` | Int64 | Free throws in the trip (the 2 of `Free Throw 1 of 2`); null where `ft_number` is. |
| `foul_class` | String | Foul class under the NCAA names: `personal`, `offensive`, `technical` or `adminTechnical`, from `sub_type`; an unmapped foul is `personal`. Null on non-foul rows and on a foul with a blank `sub_type`. |
| `is_shooting_foul` | Boolean | True on a foul whose `sub_type` starts with `Shooting`. |
| `is_looseball_foul` | Boolean | True on a `Loose Ball` foul. |
| `is_flagrant` | Boolean | True on a flagrant foul (`Flagrant Type 1` / `Flagrant Type 2`). |
| `turnover_type` | String | Turnover kind under the NCAA words (`badpass`, `lostball`, `travel`, `offensive`, `shotclock`, `outofbounds`, ...), from `sub_type` including the pre-2018 names; `other` for a kind the NCAA has no word for. Null on non-turnover rows and on a turnover with a blank `sub_type`. |
| `is_team_turnover` | Boolean | True on a turnover charged to the team: no `player_name` and `team_id` 0 (the team's id is in `person_id`). |
| `timeout_type` | String | Timeout kind: `full`, `short`, `official` (`Official` and `Official TV`) or `challenge`. Null on other rows and on a kind not mapped (the WNBA's `Reset`, blank). |
| `challenge_outcome` | String | Coach's challenge result, `accepted` (overturned) or `rejected`, on the Instant Replay row; null otherwise. |
| `assist_player_name` | String | The assister as the description writes him (`Brunson` in `(Brunson 5 AST)`); null on unassisted rows. |
| `assist_player_id` | Int64 | The assister's `person_id` (Int64): the shooter's teammate in the game whose name, accents, commas and case folded, is the assist name. Null when no teammate or two teammates carry it. |
| `is_paint` | Boolean | True on a two-point attempt in the lane: 16 ft wide (`\|x_legacy\| <= 80`) out to the free-throw line (`y_legacy <= 137`), what the NCAA scorer's "points in the paint" tag marks. The release writes rim shots, and a few twos with no location, at (0, 0); those count. |
| `off_player_1_id` | Int64 | Offense on-floor player 1 of 5: `off_player_1` under the NCAA canonical name (Int64; null where the release has no lineup). Only when the pbp has the NBA release's `off_player_n` / `def_player_n` slots (the WNBA release has none). |
| `off_player_2_id` | Int64 | Offense on-floor player 2 of 5: `off_player_2` under the NCAA canonical name (Int64; null where the release has no lineup). Only when the pbp has the NBA release's `off_player_n` / `def_player_n` slots (the WNBA release has none). |
| `off_player_3_id` | Int64 | Offense on-floor player 3 of 5: `off_player_3` under the NCAA canonical name (Int64; null where the release has no lineup). Only when the pbp has the NBA release's `off_player_n` / `def_player_n` slots (the WNBA release has none). |
| `off_player_4_id` | Int64 | Offense on-floor player 4 of 5: `off_player_4` under the NCAA canonical name (Int64; null where the release has no lineup). Only when the pbp has the NBA release's `off_player_n` / `def_player_n` slots (the WNBA release has none). |
| `off_player_5_id` | Int64 | Offense on-floor player 5 of 5: `off_player_5` under the NCAA canonical name (Int64; null where the release has no lineup). Only when the pbp has the NBA release's `off_player_n` / `def_player_n` slots (the WNBA release has none). |
| `def_player_1_id` | Int64 | Defense on-floor player 1 of 5: `def_player_1` under the NCAA canonical name (Int64; null where the release has no lineup). Only when the pbp has the NBA release's `off_player_n` / `def_player_n` slots (the WNBA release has none). |
| `def_player_2_id` | Int64 | Defense on-floor player 2 of 5: `def_player_2` under the NCAA canonical name (Int64; null where the release has no lineup). Only when the pbp has the NBA release's `off_player_n` / `def_player_n` slots (the WNBA release has none). |
| `def_player_3_id` | Int64 | Defense on-floor player 3 of 5: `def_player_3` under the NCAA canonical name (Int64; null where the release has no lineup). Only when the pbp has the NBA release's `off_player_n` / `def_player_n` slots (the WNBA release has none). |
| `def_player_4_id` | Int64 | Defense on-floor player 4 of 5: `def_player_4` under the NCAA canonical name (Int64; null where the release has no lineup). Only when the pbp has the NBA release's `off_player_n` / `def_player_n` slots (the WNBA release has none). |
| `def_player_5_id` | Int64 | Defense on-floor player 5 of 5: `def_player_5` under the NCAA canonical name (Int64; null where the release has no lineup). Only when the pbp has the NBA release's `off_player_n` / `def_player_n` slots (the WNBA release has none). |
| `home_1_player_id` | Int64 | Home on-floor player 1 of 5, the NCAA release's name: the offense's slot 1 when the home side has the ball, the defense's otherwise; null where the offense's team is unknown. The offense's side is the team that the first of its five with rows of his own in the game acts for, or the side opposite the first such defender. Only when the pbp carries the NBA release's `off_player_n` / `def_player_n` slots (the WNBA release has none). |
| `home_2_player_id` | Int64 | Home on-floor player 2 of 5, the NCAA release's name: the offense's slot 2 when the home side has the ball, the defense's otherwise; null where the offense's team is unknown. The offense's side is the team that the first of its five with rows of his own in the game acts for, or the side opposite the first such defender. Only when the pbp carries the NBA release's `off_player_n` / `def_player_n` slots (the WNBA release has none). |
| `home_3_player_id` | Int64 | Home on-floor player 3 of 5, the NCAA release's name: the offense's slot 3 when the home side has the ball, the defense's otherwise; null where the offense's team is unknown. The offense's side is the team that the first of its five with rows of his own in the game acts for, or the side opposite the first such defender. Only when the pbp carries the NBA release's `off_player_n` / `def_player_n` slots (the WNBA release has none). |
| `home_4_player_id` | Int64 | Home on-floor player 4 of 5, the NCAA release's name: the offense's slot 4 when the home side has the ball, the defense's otherwise; null where the offense's team is unknown. The offense's side is the team that the first of its five with rows of his own in the game acts for, or the side opposite the first such defender. Only when the pbp carries the NBA release's `off_player_n` / `def_player_n` slots (the WNBA release has none). |
| `home_5_player_id` | Int64 | Home on-floor player 5 of 5, the NCAA release's name: the offense's slot 5 when the home side has the ball, the defense's otherwise; null where the offense's team is unknown. The offense's side is the team that the first of its five with rows of his own in the game acts for, or the side opposite the first such defender. Only when the pbp carries the NBA release's `off_player_n` / `def_player_n` slots (the WNBA release has none). |
| `away_1_player_id` | Int64 | Away on-floor player 1 of 5, the NCAA release's name: the offense's slot 1 when the away side has the ball, the defense's otherwise; null where the offense's team is unknown. The offense's side is the team that the first of its five with rows of his own in the game acts for, or the side opposite the first such defender. Only when the pbp carries the NBA release's `off_player_n` / `def_player_n` slots (the WNBA release has none). |
| `away_2_player_id` | Int64 | Away on-floor player 2 of 5, the NCAA release's name: the offense's slot 2 when the away side has the ball, the defense's otherwise; null where the offense's team is unknown. The offense's side is the team that the first of its five with rows of his own in the game acts for, or the side opposite the first such defender. Only when the pbp carries the NBA release's `off_player_n` / `def_player_n` slots (the WNBA release has none). |
| `away_3_player_id` | Int64 | Away on-floor player 3 of 5, the NCAA release's name: the offense's slot 3 when the away side has the ball, the defense's otherwise; null where the offense's team is unknown. The offense's side is the team that the first of its five with rows of his own in the game acts for, or the side opposite the first such defender. Only when the pbp carries the NBA release's `off_player_n` / `def_player_n` slots (the WNBA release has none). |
| `away_4_player_id` | Int64 | Away on-floor player 4 of 5, the NCAA release's name: the offense's slot 4 when the away side has the ball, the defense's otherwise; null where the offense's team is unknown. The offense's side is the team that the first of its five with rows of his own in the game acts for, or the side opposite the first such defender. Only when the pbp carries the NBA release's `off_player_n` / `def_player_n` slots (the WNBA release has none). |
| `away_5_player_id` | Int64 | Away on-floor player 5 of 5, the NCAA release's name: the offense's slot 5 when the away side has the ball, the defense's otherwise; null where the offense's team is unknown. The offense's side is the team that the first of its five with rows of his own in the game acts for, or the side opposite the first such defender. Only when the pbp carries the NBA release's `off_player_n` / `def_player_n` slots (the WNBA release has none). |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a column the function reads is missing, or `team_id` is not an integer column. |

**Example**

```python
import polars as pl
from sportsdataverse.nba import load_nba_stats_pbp, nba_pbp_canonical
pbp = nba_pbp_canonical(load_nba_stats_pbp(2025))
pbp.filter(pl.col("turnover_type") == "badpass").group_by("team_id").len()
```

### nba_pbp_possession_flags {#nba_pbp_possession_flags}

`nba_pbp_possession_flags(pbp: 'pl.DataFrame', possessions: 'pl.DataFrame', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Add each row's possession offense, defense and flags from the stats.nba.com possessions release.

The NCAA play-by-play carries its possession team, `is_transition` and `is_garbage_time` on every row;
the NBA and WNBA releases keep them on `{nba,wnba}_stats_possessions`. This gives each play-by-play row the
possession whose `start_order_index`..`end_order_index` holds its `order_index`. The WNBA release has no
`possession_number` column, so the order range is the join for both leagues; on the NBA it agrees with
`possession_number` on every row.

The two leagues' rules differ. The NBA `is_transition` is a possession that starts off a made shot, a missed
shot or a live-ball turnover, is not its period's first, and gets its first field-goal attempt within 8
seconds; the NCAA one is a possession whose first event (a shot, a steal, the offense's drawn foul or the
defense's foul) comes within 10 seconds of the previous one, after a possession that ended on a terminal
event. A row no possession covers (period rows, and a few replay, substitution, timeout and foul rows) gets
nulls.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | `load_nba_stats_pbp` / `load_wnba_stats_pbp` rows, every row of each game: the scoring tags read the rebounds and free throws before each shot, so a frame of shots alone tags nothing second-chance. |
| `possessions` | `DataFrame` |  | `load_nba_stats_possessions` / `load_wnba_stats_possessions` rows of the same games, from the same build: a pbp from one rebuild and possessions from another assign rows to the wrong possessions (the NBA's `possession_number` catches it; the WNBA has none to check). |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

`pbp` in its own row order with `offense_team_id` / `defense_team_id` (Int64), `is_transition` / `is_garbage_time` (Boolean) and the NCAA's event-level scoring tags appended: `is_second_chance` (an offense shot or free throw after a rebound by the offense earlier in the possession) and `is_from_turnover` (one in a possession that follows the other side's turnover in the same period). The possessions release's own `is_second_chance` is possession-level and is not the one added. A column of the same name is replaced, so the function can run twice.

| col_name | type | description |
|---|---|---|
| `order_index` | Int64 | Stable within-game ordering index for events after pbpstats-style reordering of the raw feed. |
| `action_number` | Int64 | Stats API action number of the event within the game; gaps mark actions the feed removed. |
| `clock` | String | Game clock remaining in the period as an ISO-8601 duration (e.g. PT11M42.00S). |
| `period` | Int64 | Period number: quarters 1-4, then overtimes (the WNBA played two halves through 2005). |
| `team_id` | Int64 | Stats API team id of the action's team; 0 for neutral actions. |
| `team_tricode` | String | Three-letter code of the action's team (e.g. GSW); empty for neutral actions. |
| `person_id` | Int64 | Stats API id on the action: the player's id on a player action, and the team's id on a team rebound, turnover or timeout (where `team_id` is 0). |
| `player_name` | String | Last name of the action's primary player; empty for team and neutral actions. |
| `player_name_i` | String | Initial-and-last-name form of the primary player (e.g. "S. Curry"). |
| `x_legacy` | Int64 | Shot x coordinate on the legacy stats court grid (tenths of a foot from the basket); 0 off shots. |
| `y_legacy` | Int64 | Shot y coordinate on the legacy stats court grid (tenths of a foot from the basket); 0 off shots. |
| `shot_distance` | Int64 | Shot distance in feet; 0 on non-shot actions. |
| `shot_result` | String | Made or Missed on a shot; empty otherwise. |
| `is_field_goal` | Int64 | 1 when the action is a field-goal attempt, else 0. |
| `score_home` | String | Home score after the action, as text. Blank on non-scoring rows; through 2017 most of them post `"0"` instead. `home_score` carries the running score. |
| `score_away` | String | Visitor score after the action, as text. Blank on non-scoring rows; through 2017 most of them post `"0"` instead. `away_score` carries the running score. |
| `points_total` | Int64 | Combined home + visitor score after the action (running game total). |
| `location` | String | Side of the action: `h` (home) or `v` (visitor); blank (`""` or `" "`) on period, Instant Replay and ejection rows and on some foul and timeout rows. |
| `description` | String | Text description of the action (e.g. "Curry 26' 3PT Jump Shot (3 PTS)"). |
| `action_type` | String | Action family (e.g. Made Shot, Missed Shot, Free Throw, Rebound, Turnover, Foul, Substitution, period). |
| `sub_type` | String | Action subtype (e.g. Jump Shot, Driving Layup, Personal, Bad Pass, start, end). |
| `video_available` | Int64 | 1 when the stats site has video of the action, else 0. |
| `shot_value` | Int64 | Points a field-goal attempt was worth (2 or 3); 0 on free throws and non-shot actions. |
| `action_id` | Int64 | Sequential id of the action in the feed's order (1-based); unlike action_number it has no gaps. |
| `game_id` | String | Ten-character stats API game id (e.g. "0022500100"), shared by every action in the game. |
| `seconds_remaining` | Float64 | State: seconds left in the period after the event. |
| `event_type` | String | The release's event type (made_shot, missed_shot, rebound, foul, free_throw, turnover, ...). |
| `is_made_shot` | Boolean | Whether the event is a made field goal. |
| `is_missed_shot` | Boolean | Whether the event is a missed field goal. |
| `is_free_throw` | Boolean | Whether the event is a free throw attempt. |
| `is_rebound` | Boolean | Whether the event is a rebound. |
| `is_turnover` | Boolean | Whether the event is a turnover. |
| `is_foul` | Boolean | Whether the event is a foul. |
| `is_substitution` | Boolean | Whether the event is a substitution. |
| `is_jump_ball` | Boolean | Whether the event is a jump ball. |
| `is_timeout` | Boolean | Whether the event is a timeout. |
| `is_period` | Boolean | Whether the event is a period start or end marker. |
| `possession_number` | Int64 | The possession's number in the game (the possessions release's). |
| `off_player_1` | Int64 | NBA Stats player id of offensive on-court player 1 of 5 during the event. |
| `off_player_2` | Int64 | NBA Stats player id of offensive on-court player 2 of 5 during the event. |
| `off_player_3` | Int64 | NBA Stats player id of offensive on-court player 3 of 5 during the event. |
| `off_player_4` | Int64 | NBA Stats player id of offensive on-court player 4 of 5 during the event. |
| `off_player_5` | Int64 | NBA Stats player id of offensive on-court player 5 of 5 during the event. |
| `def_player_1` | Int64 | NBA Stats player id of defensive on-court player 1 of 5 during the event. |
| `def_player_2` | Int64 | NBA Stats player id of defensive on-court player 2 of 5 during the event. |
| `def_player_3` | Int64 | NBA Stats player id of defensive on-court player 3 of 5 during the event. |
| `def_player_4` | Int64 | NBA Stats player id of defensive on-court player 4 of 5 during the event. |
| `def_player_5` | Int64 | NBA Stats player id of defensive on-court player 5 of 5 during the event. |
| `season` | Int64 | Season, named by the year it ends (the WNBA season is its calendar year). |
| `offense_team_id` | Int64 | Team id of the possession's offense (Int64), from `{nba,wnba}_stats_possessions`: the possession whose `start_order_index`..`end_order_index` holds the row's `order_index`. Null on a row no possession covers. |
| `defense_team_id` | Int64 | Team id of the possession's defense (Int64), from the same possession; null where `offense_team_id` is. |
| `is_transition` | Boolean | The possession's transition flag from the possessions release: it starts off a made shot, a missed shot or a live-ball turnover, is not its period's first, and gets its first field-goal attempt within 8 seconds. The NCAA flag is a different rule: a first event within 10 seconds of the previous one, after a possession that ended on a terminal event. Null where `offense_team_id` is. |
| `is_garbage_time` | Boolean | The possession's garbage-time flag from the possessions release (bigballR's margin-and-clock rule, the one behind the college flag); null where `offense_team_id` is. |
| `is_second_chance` | Boolean | True on the offense's shot or free throw after a rebound by the offense earlier in the same possession (the NCAA event-level tag). A team rebound counts, on the side its `location` names; a rebound after a free throw that leaves the ball dead (not the last of its trip, or technical or flagrant) does not. The possessions release's own `is_second_chance` is possession-level. Null when `offense_team_id` is null (no possession covers the row). |
| `is_from_turnover` | Boolean | True on the offense's shot or free throw in a possession that follows the other side's possession ending on a turnover, in the same period (the NCAA "points off turnovers" tag). Null when `offense_team_id` is null (no possession covers the row). |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a column the function reads is missing, the `game_id` dtypes differ between the two frames, a possession's order range is invalid or overlaps another, or (NBA) rows fall in another possession's range than their own `possession_number`, which means the frames come from different builds. |

**Example**

```python
import polars as pl
from sportsdataverse.nba import load_nba_stats_pbp, load_nba_stats_possessions, nba_pbp_possession_flags
pbp = nba_pbp_possession_flags(load_nba_stats_pbp(2025), load_nba_stats_possessions(2025))
pbp.filter(pl.col("is_transition") == True).group_by("offense_team_id").len()
```
