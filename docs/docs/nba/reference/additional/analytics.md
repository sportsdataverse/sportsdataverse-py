---
title: "NBA — additional Python functions — Analytics: add_ctg–flag_heave"
sidebar_label: "Analytics: add_ctg–flag_heave"
sidebar_position: 18
description: "NBA — additional Python functions — Analytics: add_ctg–flag_heave — function reference in sdv-py, the SportsDataverse Python package."
---
# NBA — additional Python functions — Analytics: add_ctg–flag_heave

### add_ctg_shot_zones {#add_ctg_shot_zones}

`add_ctg_shot_zones(enhanced_pbp: 'pl.DataFrame') -> 'pl.DataFrame'`

Append CTG's shot-location zone (`ctg_shot_zone`) to an enhanced PBP frame.

CTG's zones differ from the official NBA zones emitted by
`~sportsdataverse.nba.nba_shot_zones.add_shot_zones`: CTG splits the
midrange at the free-throw-line distance rather than at the paint boundary.

* `at_rim` — shot distance < 4 ft ("Shots within 4 feet of the basket").
* `short_mid` — 4 ft <= distance < 14 ft ("outside of 4 feet, but inside of
  ~14 feet (the free throw line distance)").
* `long_mid` — >= 14 ft, inside the arc.
* `corner_3` — a three "below the break" (`|x_legacy| >= 220` and
  `y_legacy <= 87.5`).
* `arc_3` — any other three (CTG's "non-corner three").

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `enhanced_pbp` | `DataFrame` |  | Frame from `~sportsdataverse.nba.nba_enhanced_pbp.enhanced_pbp_from_payload`. |

**Returns**

The input frame with a `ctg_shot_zone` Utf8 column appended (null on non-field-goal rows). Empty input returns a zero-row frame carrying the column — never raises.

| col_name | type | description |
|---|---|---|
| `order_index` | Int64 |  |
| `action_number` | Int64 | Sequential action number within a game (V3 PBP). |
| `clock` | String | Game clock value. |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `team_id` | Int64 | Unique team identifier. |
| `team_tricode` | String | Three-letter team code (e.g. 'LAS' / 'NYL'). |
| `person_id` | Int64 | Unique player identifier (V3 endpoints). |
| `player_name` | String | Player name. |
| `player_name_i` | String | Player name i. |
| `x_legacy` | Int64 | V2-format X coordinate (preserved for V3-to-V2 compatibility). |
| `y_legacy` | Int64 | V2-format Y coordinate (preserved for V3-to-V2 compatibility). |
| `shot_distance` | Int64 | Shot distance from the basket, in feet. |
| `shot_result` | String | Shot result ('Made' / 'Missed'). |
| `is_field_goal` | Int64 | 1 if the action was a field goal; 0 otherwise. |
| `score_home` | String | Score home. |
| `score_away` | String | Score away. |
| `points_total` | Int64 | Running total of points scored. |
| `location` | String | Location. |
| `description` | String | Long-form description text. |
| `action_type` | String | Action type label (e.g. 'Made Shot', 'Substitution'). |
| `sub_type` | String | Action sub-type label. |
| `video_available` | Int64 | Video available. |
| `shot_value` | Int64 | Point value of the shot (2 or 3). |
| `action_id` | Int64 | Unique action identifier within a game (V3 PBP). |
| `game_id` | String | Unique game identifier. |
| `seconds_remaining` | Float64 | Seconds remaining in the period. |
| `event_type` | String | Event / play type code (V2 PBP). |
| `is_made_shot` | Boolean |  |
| `is_missed_shot` | Boolean |  |
| `is_free_throw` | Boolean |  |
| `is_rebound` | Boolean |  |
| `is_turnover` | Boolean |  |
| `is_foul` | Boolean |  |
| `is_substitution` | Boolean |  |
| `is_jump_ball` | Boolean |  |
| `is_timeout` | Boolean |  |
| `is_period` | Boolean |  |
| `ctg_shot_zone` | String | CTG shot-location zone of a field-goal attempt: at_rim (under 4 ft), short_mid (4 to under 14 ft), long_mid (14 ft or more inside the arc), corner_3 (a three with \|x_legacy\| >= 220 and y_legacy <= 87.5) or arc_3 (any other three). Distance is computed exactly from x_legacy/y_legacy, falling back to the rounded shot_distance, and the value is null on non-field-goal rows. |
| `order_repair` | String | The event-order repair that moved this row, when one did: sub_before_last_ft, putback_reb_before_make, reb_after_its_miss, replay_at_typed_position, period_row_at_typed_position, ft_in_typed_order, ft_in_trip_order or own_sub_after_own_events; null on a row left in its period, clock and action_id order. |
| `is_steal` | Boolean | True on a v3 steal row (an empty `action_type`, `X STEAL (n STL)`); the turnover just before it is is_live_ball_turnover. False otherwise. |
| `is_block` | Boolean | True on a v3 block row (an empty `action_type`, `X BLOCK (n BLK)`); the miss just before it is is_blocked. False otherwise. |
| `shot_family` | String | Family of the field-goal attempt from `sub_type`, first match wins: heave, dunk, tip, hook, layup (a finger roll too), else jump_shot; the ESPN vocabulary. Null off field goals. |
| `is_driving` | Boolean | True when the field-goal attempt's `sub_type` says driving (`Driving Layup Shot`); False otherwise, and off field goals. |
| `is_pullup` | Boolean | True when the field-goal attempt's `sub_type` says pull-up (`Pullup Jump Shot`); False otherwise, and off field goals. |
| `is_step_back` | Boolean | True when the field-goal attempt's `sub_type` says step-back (`Step Back Jump Shot`); False otherwise, and off field goals. |
| `is_floater` | Boolean | True when the field-goal attempt's `sub_type` says floater (`Floating Jump Shot`); False otherwise, and off field goals. |
| `is_turnaround` | Boolean | True when the field-goal attempt's `sub_type` says turnaround (`Turnaround Jump Shot`); False otherwise, and off field goals. |
| `is_fadeaway` | Boolean | True when the field-goal attempt's `sub_type` says fadeaway (`Fade Away Jump Shot`); False otherwise, and off field goals. |
| `is_running` | Boolean | True when the field-goal attempt's `sub_type` says running (`Running Layup Shot`); False otherwise, and off field goals. |
| `is_cutting` | Boolean | True when the field-goal attempt's `sub_type` says cutting (`Cutting Dunk Shot`); False otherwise, and off field goals. |
| `is_alley_oop` | Boolean | True when the field-goal attempt's `sub_type` says alley-oop (`Alley Oop Dunk Shot`); False otherwise, and off field goals. |
| `is_putback_type` | Boolean | True when the field-goal attempt's `sub_type` says putback (`Putback Layup Shot`; the shot's type, not is_putback's timing); False otherwise, and off field goals. |
| `is_tip` | Boolean | True when the field-goal attempt's `sub_type` says tip (tip, tip-in, tipped) (`Tip Dunk Shot`); False otherwise, and off field goals. |
| `is_bank` | Boolean | True when the field-goal attempt's `sub_type` says bank (`Driving Floating Bank Jump Shot`); False otherwise, and off field goals. |
| `is_reverse` | Boolean | True when the field-goal attempt's `sub_type` says reverse (`Reverse Layup Shot`); False otherwise, and off field goals. |
| `is_finger_roll` | Boolean | True when the field-goal attempt's `sub_type` says finger roll (`Finger Roll Layup Shot`); False otherwise, and off field goals. |
| `is_assisted` | Boolean | True on a made field goal whose description credits an assist (`(X n AST)`); False otherwise. |
| `is_blocked` | Boolean | True on a missed field goal whose next row in the event order is a block row; False otherwise. |
| `ft_number` | Int64 | Which free throw of the trip this attempt is (the 1 of `Free Throw 1 of 2`; 1 on the G League's one-shot `Free Throw 2PT`), Int32; null on technical and other free throws without an `n of m`, and off free throws. |
| `ft_attempts` | Int64 | Free throws in the trip (the 2 of `Free Throw 1 of 2`; 1 on the G League's one-shot `Free Throw 2PT`), Int32; null where ft_number is. |
| `ft_kind` | String | Kind of free throw from `sub_type`: technical, flagrant or regular; null off free throws and on a free throw with no `sub_type`. |
| `foul_class` | String | Foul class from `sub_type`, first match wins, the ESPN and NCAA vocabulary: double_technical, defensive_three_seconds, flagrant_2, flagrant_1, transition_take, take, shooting_block, blocking, technical, shooting, charge, offensive, loose_ball, away_from_play, clear_path, double_personal, inbound or personal. Null on non-foul rows and on a foul whose `sub_type` is blank or names no class. |
| `is_shooting_foul` | Boolean | True on a shooting foul (foul_class shooting or shooting_block); False otherwise, a foul with no class included. |
| `is_offensive_foul` | Boolean | True on an offensive foul or charge; False otherwise, a foul with no class included. |
| `is_flagrant` | Boolean | True on a flagrant 1 or 2 foul; False otherwise, a foul with no class included. |
| `is_technical` | Boolean | True on a technical foul (technical, double technical or defensive three seconds); False otherwise, a foul with no class included. |
| `is_take_foul` | Boolean | True on a take or transition-take foul; False otherwise, a foul with no class included. |
| `is_looseball_foul` | Boolean | True on a loose-ball foul; False otherwise, a foul with no class included. |
| `turnover_type_std` | String | Canonical turnover type from `sub_type`, the ESPN vocabulary (bad_pass, lost_ball, traveling, shot_clock, offensive_foul, also for a bare `Foul`, out_of_bounds_bad_pass, out_of_bounds_lost_ball, out_of_bounds_step, backcourt, three_seconds, five_seconds, eight_seconds, ten_seconds, palming, double_dribble, discontinued_dribble, kicked_ball, inbound, lane_violation, jump_ball_violation, illegal_assist, excess_timeout, offensive_goaltending or out_of_bounds); unspecified when it names none; null off turnovers. |
| `is_live_ball_turnover` | Boolean | True on a turnover whose next row in the event order is a steal row; False otherwise. |
| `is_team_turnover` | Boolean | True on a turnover charged to the team: a `person_id` set and either equal to `team_id` or with `team_id` 0 (the team's id is in `person_id`); False otherwise. |
| `violation_type` | String | Violation kind on a `Violation` row from `sub_type`: kicked_ball, delay_of_game, defensive_goaltending, lane, double_lane or jump_ball; null on other rows and on a kind not mapped. |
| `timeout_type` | String | Timeout kind: `full` (`Regular`), `short`, `official` (`Official` and `Official TV`) or `challenge`. Null on other rows and on a kind not mapped (the WNBA's `Reset`, blank). |
| `challenge_outcome` | String | Ruling of an Instant Replay row from `sub_type`: overturned (`Overturn`, the G League's `Changed`), stands or supported; null off replay rows and on one that names no ruling. |
| `is_ref_review` | Boolean | True on an Instant Replay row that is not a coach's challenge (the referees' own review); False otherwise. |
| `challenge_timeout_retained` | Boolean | False except on a coach's challenge, where it is null: v3 does not say whether the challenger kept its timeout. |
| `is_offensive_rebound` | Boolean | True on a rebound by the team of the last missed shot or free throw in the event order, team rebounds included; False otherwise. Independent of is_deadball_rebound: the dead-ball board after a shooter's non-final miss is their team's, so offensive too. |
| `is_deadball_rebound` | Boolean | True on a rebound after a missed free throw that is not the trip's last (its ft_number below ft_attempts); False otherwise. |
| `is_team_play` | Boolean | True on a rebound, turnover, field goal or free throw credited to the team: a `person_id` set and either equal to `team_id` or with `team_id` 0; False otherwise. |
| `player_fouls` | Int64 | On a foul row, the fouler's personal fouls so far, this one included, from the description's `(P4.T3)` (the 4), Int32; null on other rows and on a foul whose description carries no counter. |
| `team_fouls_period` | Int64 | On a foul row, the fouling team's fouls in the period from the description's `(P4.T3)` (the 3), Int32; null on other rows, on a foul in the penalty (`(P2.PN)`, no count) and on one that ships `(P2)` only. |
| `in_penalty` | Boolean | On a foul row with a team counter, True when it reads `PN` (`(P2.PN)`: the fouling team is in the penalty) and False when it reads a count (`(P4.T3)`); null on other rows and on a foul with no team counter (`(P2)` only, or none). |
| `official_name` | String | On a foul or violation row, the calling official from the description's closing `(B.Taylor)`; null elsewhere and when none is named. |
| `assist_player_name` | String | On a made field goal, the assister's name from the description's `(Miller 3 AST)`; null elsewhere and on an unassisted make. |
| `timeouts_remaining_full` | Int64 | On a timeout row, the team's full timeouts left from the description's `(Full 6 Short 0)` / `(Reg.5 Short 0)` (the 6 / 5), Int32; null elsewhere and when the description carries no counter. |
| `timeouts_remaining_short` | Int64 | On a timeout row, the team's short timeouts left from the description's `(Full 6 Short 0)` (the 0), Int32; null elsewhere and when the description carries no counter. |
| `jump_ball_recoverer_name` | String | On a jump-ball row, the player who gained the tip, from the description's `Tip to X`; null elsewhere and when none is named. |

**Example**

```python
from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload
from sportsdataverse.nba.nba_play_context import add_ctg_shot_zones
pbp = add_ctg_shot_zones(enhanced_pbp_from_payload(payload))
print(pbp.filter(pl.col("ctg_shot_zone").is_not_null())["ctg_shot_zone"].value_counts())
```

### add_play_context {#add_play_context}

`add_play_context(enhanced_pbp: 'pl.DataFrame', *, transition_seconds: 'float' = 6.0, transition_variant: 'str' = 'hoop_math', starters_on_court: 'Optional[dict[int, int]]' = None) -> 'pl.DataFrame'`

Build possessions and enrich them with the full CTG play-context surface.

One call: `~sportsdataverse.nba.nba_possessions.build_possessions` ->
`add_start_type_detail` -> `add_transition` ->
`flag_heave_possessions` -> `flag_garbage_time`.

The CTG filter columns are **flags, not filters** — nothing is dropped. Apply

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `enhanced_pbp` | `DataFrame` |  | Frame from `~sportsdataverse.nba.nba_enhanced_pbp.enhanced_pbp_from_payload`. |
| `transition_seconds` | `float` | `6.0` | Transition initial-play cutoff (default 6.0). |
| `transition_variant` | `str` | `'hoop_math'` | See `add_transition`. |
| `starters_on_court` | `Optional[dict[int, int]]` | `None` | Optional starters-on-floor counts; see `flag_garbage_time`. |

**Returns**

The possession frame (`POSSESSIONS_SCHEMA`) plus every column in `PLAY_CONTEXT_POSSESSIONS_SCHEMA`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `possession_number` | Int64 | Possession number. |
| `offense_team_id` | Int64 | Unique identifier for offense team. |
| `defense_team_id` | Int64 | Team id of the side defending during the possession, the opponent of offense_team_id. |
| `start_order_index` | Int64 | order_index of the enhanced play-by-play row where the possession begins. It is used to look up the running score margin at the possession's start. |
| `end_order_index` | Int64 | order_index of the enhanced play-by-play row that ends the possession: a made field goal, turnover, defensive rebound, made last free throw of a trip, or end of period. |
| `start_seconds_remaining` | Float64 | Seconds left on the period clock when the possession begins. The heave and garbage-time flags are computed from this value. |
| `end_seconds_remaining` | Float64 |  |
| `points` | Int64 | Points scored. |
| `is_second_chance` | Boolean | True when an offensive rebound extended the possession, giving the offense a second chance. |
| `number_in_period` | Int64 | Possession counter that restarts at 1 at the start of each period; it matches pbpstats' number, while possession_number runs flat across the game. |
| `possession_start_type` | String | Coarse pbpstats start type: one of "OffDeadball", "OffTimeout", "OffMadeShot", "OffMissedShot" or "OffLiveBallTurnover". Every period's first possession is "OffDeadball". |
| `count_as_possession` | Boolean | False only for a possession that starts with 2 or fewer seconds left in the period and has no made free throw or field goal before the period ends; true otherwise. |
| `fg2a` | Int64 | Two-point field-goal attempts by the offense team during the possession. |
| `fg2m` | Int64 | Two-point field goals made by the offense team during the possession. |
| `fg3a` | Int64 | Three-point field goal attempts. |
| `fg3m` | Int64 | Three-point field goals made. |
| `fta` | Int64 | Free throw attempts. |
| `ftm` | Int64 | Free throws made. |
| `oreb` | Int64 | Offensive rebounds. |
| `dreb` | Int64 | Defensive rebounds. |
| `tov` | Int64 | Turnovers. |
| `possession_start_type_detail` | String | Zone-split pbpstats start type, e.g. "OffAtRimMake", "OffCorner3Miss", "OffFTMake", "OffLiveBallTurnover", "OffTimeout" or "OffDeadball". A team rebound counts as a dead-ball start, and a timeout outranks a made basket. |
| `possession_start_type_ctg` | String | Coarse Cleaning the Glass start bucket: "off_made", "off_live_rebound", "off_steal", "off_deadball" or "off_timeout". |
| `seconds_to_first_play` | Float64 |  |
| `is_transition_ctg` | Boolean | Cleaning the Glass-style transition (renamed from is_transition), true when the possession's initial play (first shot, free-throw trip or turnover) lands within transition_seconds (default 6) of its start, under the chosen variant; never on a period's first possession or after a timeout. Not the possessions table's is_transition (add_possession_flags), which uses an 8-second first-shot window. |
| `is_transition` | Boolean | Deprecated copy of is_transition_ctg under its old name; read is_transition_ctg (removed in 0.4.0). Not the possessions table's is_transition (add_possession_flags). |
| `transition_source` | String |  |
| `possession_context` | String |  |
| `is_heave_possession` | Boolean | Cleaning the Glass projected-heave flag: true when the possession starts with 4 or fewer seconds left in one of the first three quarters. Fourth-quarter and overtime possessions are exempt. This is a flag only; no rows are dropped. |
| `is_garbage_time_ctg` | Boolean | Cleaning the Glass garbage time (renamed from is_garbage_time), true in the 4th quarter with a margin at the possession's start of 25+ in minutes 12-9, 20+ in 9-6 or 10+ after, and, when starters_on_court is given, two or fewer starters on the floor (garbage_time_basis says which). Not the possessions table's is_garbage_time (add_possession_flags, bigballR's rule). |
| `is_garbage_time` | Boolean | Deprecated copy of is_garbage_time_ctg under its old name; read is_garbage_time_ctg (removed in 0.4.0). Not the possessions table's is_garbage_time (add_possession_flags). |
| `garbage_time_basis` | String | Rule used for the garbage-time flag: "margin_and_starters" when the starters-on-floor clause was applied, or "margin_only" when only the score-margin bands were used. The margin-only flag is a superset of CTG's definition and can flag more possessions than CTG does. |

**Example**

```python
from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload
from sportsdataverse.nba.nba_play_context import add_play_context
poss = add_play_context(enhanced_pbp_from_payload(payload))
print(poss["possession_start_type_ctg"].value_counts())
```

### add_possession_flags {#add_possession_flags}

`add_possession_flags(possessions: 'pl.DataFrame', pbp: 'pl.DataFrame', *, transition_seconds: 'float' = 8.0) -> 'pl.DataFrame'`

Append `seconds_to_first_shot`, `is_transition` and `is_garbage_time` to possessions.

Works for the NBA and the WNBA, on any number of games at once. `possessions` is the
`nba_stats_possessions` / `wnba_stats_possessions` frame (or the producer's
`attach_possession_lineups` output) and `pbp` the play-by-play it was built from:
the `nba_stats_pbp` release or the enhanced pbp frame. The input's columns, values,
row count and row order are unchanged; only the three columns are appended.

**seconds_to_first_shot** (Float64): seconds from the change of possession to the
possession's first field-goal attempt. The change of possession is the clock at the
previous possession's last event (`start_seconds_remaining` is the clock at this
possession's first event, which after a rebound is often the shot itself). A period's
first possession counts from its own first event. Null when the possession has no field
goal attempt (turnovers, free-throw-only trips). It can pass 24 when the shot clock
reset inside the possession (a kicked ball, a foul).

**is_transition** (Boolean, never null): `possession_start_type` is `OffMadeShot`,
`OffMissedShot` or `OffLiveBallTurnover`, the possession is not its period's first,
and `seconds_to_first_shot <= transition_seconds` (8 by default, the window that
tracks Synergy's `Transition` play type; college's is 10).

**is_garbage_time** (Boolean, never null): bigballR's rule, the one behind the college
flag. A possession triggers it when any of its events has an absolute score margin of
at least 25 with 10:00 or less left in regulation, at least 20 with 5:00 or less, or at
least 15 with 2:00 or less (or at least 15 in overtime), with at most 3 of the game's 10
starters on the floor (the first possession's 10). Once a game triggers, it stays
garbage time to the end. The module docstring lists where this differs from bigballR
and why the triggering possession can qualify on its own basket.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `possessions` | `DataFrame` |  | Every possession of each game it holds (the previous possession's clock and the first possession's starters are read from it, so do not filter it to `count_as_possession` or to one team first). Needs `game_id`, `period`, `possession_number`, `number_in_period`, `start_order_index`, `end_order_index`, `start_seconds_remaining`, `end_seconds_remaining`, `possession_start_type` and `off_player_1..5` / `def_player_1..5`. |
| `pbp` | `DataFrame` |  | The play-by-play of those games. Needs `game_id`, `order_index`, `event_type`, `seconds_remaining`, `score_home` and `score_away` (Utf8 or integer; the margin is the running score after each event). |
| `transition_seconds` | `float` | `8.0` | The transition window in seconds. Default 8.0 (`TRANSITION_SECONDS`). |

**Returns**

`possessions` with `POSSESSION_FLAGS_SCHEMA` appended. An empty frame returns zero rows with those columns.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `possession_number` | Int64 | Possession number. |
| `offense_team_id` | Int64 | Unique identifier for offense team. |
| `defense_team_id` | Int64 | NBA Stats team id of the defending team for the possession. |
| `start_order_index` | Int64 | order_index of the play-by-play event that starts the possession. |
| `end_order_index` | Int64 | order_index of the play-by-play event that ends the possession. |
| `start_seconds_remaining` | Float64 | Seconds remaining in the period when the possession started. |
| `end_seconds_remaining` | Float64 | Seconds remaining in the period when the possession ended. |
| `points` | Int64 | Points scored. |
| `is_second_chance` | Boolean | Whether the row is a second-chance continuation following an offensive rebound. |
| `number_in_period` | Int64 | Possession number within the period, both teams counted, resetting to 1 at each period start. |
| `possession_start_type` | String | How the possession began (e.g. off a made shot, defensive rebound, turnover, or period start). |
| `count_as_possession` | Boolean | Whether the row counts as a true possession for per-possession rate stats. |
| `fg2a` | Int64 | Two-point field goal attempts during the possession. |
| `fg2m` | Int64 | Two-point field goals made during the possession. |
| `fg3a` | Int64 | Three-point field goal attempts. |
| `fg3m` | Int64 | Three-point field goals made. |
| `fta` | Int64 | Free throw attempts. |
| `ftm` | Int64 | Free throws made. |
| `oreb` | Int64 | Offensive rebounds. |
| `dreb` | Int64 | Defensive rebounds. |
| `tov` | Int64 | Turnovers. |
| `off_player_1` | Int64 | NBA Stats player id of offensive on-court player 1 of 5 for the possession. |
| `off_player_2` | Int64 | NBA Stats player id of offensive on-court player 2 of 5 for the possession. |
| `off_player_3` | Int64 | NBA Stats player id of offensive on-court player 3 of 5 for the possession. |
| `off_player_4` | Int64 | NBA Stats player id of offensive on-court player 4 of 5 for the possession. |
| `off_player_5` | Int64 | NBA Stats player id of offensive on-court player 5 of 5 for the possession. |
| `def_player_1` | Int64 | NBA Stats player id of defensive on-court player 1 of 5 for the possession. |
| `def_player_2` | Int64 | NBA Stats player id of defensive on-court player 2 of 5 for the possession. |
| `def_player_3` | Int64 | NBA Stats player id of defensive on-court player 3 of 5 for the possession. |
| `def_player_4` | Int64 | NBA Stats player id of defensive on-court player 4 of 5 for the possession. |
| `def_player_5` | Int64 | NBA Stats player id of defensive on-court player 5 of 5 for the possession. |
| `lineup_source` | String | Provenance of the on-court lineup identification for the row (how the five-man units were resolved). |
| `season` | Int64 | Season year. |
| `seconds_to_first_shot` | Float64 | Seconds from the change of possession (the clock at the previous possession's last event) to the possession's first field-goal attempt; null when it has no field-goal attempt. |
| `is_transition` | Boolean | True when possession_start_type is OffMadeShot, OffMissedShot or OffLiveBallTurnover, the possession is not its period's first, and seconds_to_first_shot is at most transition_seconds (default 8, the window that tracks Synergy's Transition play type; college's is 10). Never null. |
| `is_garbage_time` | Boolean | True from the possession that first meets bigballR's garbage-time rule (the college ncaa_*_possessions rule) to the end of the game. At some event of the possession the absolute margin is 25+ with 10:00 or less left in regulation, 20+ with 5:00 or less, 15+ with 2:00 or less, or 15+ in overtime, and at most 3 of the game's 10 starters (the first possession's players) are on the floor. The triggering possession can qualify on its own basket. Never null. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a needed column is missing, a column the flags would write already exists, `game_id` differs in dtype between the two frames, or `pbp` has no event for some possession. |

**Example**

```python
from sportsdataverse.nba import load_nba_stats_pbp, load_nba_stats_possessions
from sportsdataverse.nba.nba_possession_flags import POSSESSION_FLAGS_SCHEMA, add_possession_flags

# a release that already carries the flags: drop them to re-flag
raw = load_nba_stats_possessions(2023).drop(*POSSESSION_FLAGS_SCHEMA, strict=False)
poss = add_possession_flags(raw, load_nba_stats_pbp(2023))
print(poss.group_by("is_transition").len())
```

### add_shot_make_prob {#add_shot_make_prob}

`add_shot_make_prob(shots: 'pl.DataFrame', *, league_id: 'str' = '00', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Add each field-goal attempt's make chance from the bundled location model.

The model reads only what the play-by-play records for a shot: its court location
(`x_legacy` / `y_legacy`, and its distance from the hoop computed from them), its value
and its shot type (`sub_type`, e.g. `"Driving Layup Shot"`). It was fitted on three
regular-season play-by-play release seasons and gated against the zone table walk-forward by
season (`tools/models/nba_shot_value/train_shot_make.py`; the fit report sits beside it).

The make chance sits at the level of the booster's training seasons (2022-23 to 2024-25); the
league's make rate moves from season to season, by more than a point in some (see
`score_shot_xpoints`). The shot type is the scorer's label, written after the play, so a
make chance that reads it already credits some of what the shooter did (a "Running Dunk Shot"
goes in about 95% of the time).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `shots` | `DataFrame` |  | Play-by-play rows (`nba_stats_pbp` release shape) with `x_legacy`, `y_legacy`, `shot_value` and `sub_type`. Other rows may be present. |
| `league_id` | `str` | `'00'` | `"00"` NBA (the only league with a booster). |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

The input plus `xfg:Float64`: the make chance of every row with `shot_value` 2 or 3 and a location; null on every other row (free throws, non-shots, an unlocated attempt). Empty input returns the input with the null column.

| col_name | type | description |
|---|---|---|
| `order_index` | Int64 | Stable within-game ordering index for events, after the feed's events are put in play order. |
| `action_number` | Int64 | Sequential action number within a game (V3 PBP). |
| `clock` | String | Game clock value. |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `team_id` | Int64 | Unique team identifier. |
| `team_tricode` | String | Three-letter team code (e.g. 'LAS' / 'NYL'). |
| `person_id` | Int64 | Unique player identifier (V3 endpoints). |
| `player_name` | String | Player name. |
| `player_name_i` | String | Player name i. |
| `x_legacy` | Int64 | V2-format X coordinate (preserved for V3-to-V2 compatibility). |
| `y_legacy` | Int64 | V2-format Y coordinate (preserved for V3-to-V2 compatibility). |
| `shot_distance` | Int64 | Shot distance from the basket, in feet. |
| `shot_result` | String | Shot result ('Made' / 'Missed'). |
| `is_field_goal` | Int64 | 1 if the action was a field goal; 0 otherwise. |
| `score_home` | String | Score home. |
| `score_away` | String | Score away. |
| `points_total` | Int64 | Running total of points scored. |
| `location` | String | Location. |
| `description` | String | Long-form description text. |
| `action_type` | String | Action type label (e.g. 'Made Shot', 'Substitution'). |
| `sub_type` | String | Action sub-type label. |
| `video_available` | Int64 | Video available. |
| `shot_value` | Int64 | Point value of the shot (2 or 3). |
| `action_id` | Int64 | Unique action identifier within a game (V3 PBP). |
| `game_id` | String | Unique game identifier. |
| `seconds_remaining` | Float64 | Seconds remaining in the period. |
| `event_type` | String | Event / play type code (V2 PBP). |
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
| `possession_number` | Int64 | Possession number. |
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
| `season` | Int64 | Season year. |
| `xfg` | Float64 | Make chance of a located two- or three-point attempt from the bundled location model; null on every other row (free throws, non-shots, an attempt without a location). |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | No booster is bundled for `league_id`, or an input column is missing. |

**Example**

```python
import polars as pl
from sportsdataverse.nba import load_nba_stats_pbp
from sportsdataverse.nba.nba_shot_value import add_shot_make_prob
pbp = add_shot_make_prob(load_nba_stats_pbp([2025]))
pbp.filter(pl.col("xfg").is_not_null()).select("sub_type", "x_legacy", "y_legacy", "xfg").head()

# Pipeline next step (one line)

pbp.group_by("team_id").agg((pl.col("xfg") * pl.col("shot_value")).sum().alias("xfg_points"))
```

### add_start_type_detail {#add_start_type_detail}

`add_start_type_detail(possessions: 'pl.DataFrame', enhanced_pbp: 'pl.DataFrame') -> 'pl.DataFrame'`

Append the full pbpstats start-type taxonomy to a possession frame.

Upgrades the engine's coarse 5-value `possession_start_type` into:

* `possession_start_type_detail` — the zone-split pbpstats vocabulary:
  `Off{AtRim|ShortMidRange|LongMidRange|Corner3|Arc3}{Make|Miss|Block}`,
  `OffFTMake` / `OffFTMiss`, `OffLiveBallTurnover`, `OffTimeout`,
  `OffDeadball`.
* `possession_start_type_ctg` — the coarse bucket CTG reports on:
  `off_made` / `off_live_rebound` / `off_steal` / `off_deadball` /
  `off_timeout` (see `~nba_play_context_constants.CTG_START_BUCKETS`).

Precedence (pbpstats): period start > timeout > previous boundary event. A
**team rebound** (`person_id == 0`) is a dead-ball start even though a
rebound row exists; a **timeout** beats a made basket (an after-timeout
possession is `OffTimeout`, not `OffMadeShot`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `possessions` | `DataFrame` |  | Frame from `~sportsdataverse.nba.nba_possessions.build_possessions`. |
| `enhanced_pbp` | `DataFrame` |  | The enhanced PBP frame those possessions were built from. |

**Returns**

`possessions` with the two columns appended. Empty input returns a zero-row frame carrying them — never raises.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `possession_number` | Int64 | Possession number. |
| `offense_team_id` | Int64 | Unique identifier for offense team. |
| `defense_team_id` | Int64 | Team id of the side defending during the possession, the opponent of offense_team_id. |
| `start_order_index` | Int64 | Play-by-play order_index of the first event in the possession, in the enhanced play-by-play's sort order. |
| `end_order_index` | Int64 | Play-by-play order_index of the event that ends the possession (made field goal, turnover, defensive rebound, made last free throw of a trip, or end of period). |
| `start_seconds_remaining` | Float64 | Game-clock seconds left in the period when the possession begins. |
| `end_seconds_remaining` | Float64 | Game-clock seconds left in the period when the possession ends. |
| `points` | Int64 | Points scored. |
| `is_second_chance` | Boolean | True when an offensive rebound extended the possession, giving the offense a second chance. |
| `number_in_period` | Int64 | Possession sequence number within the period, i.e. possession_number reset to 1 at the start of each period (pbpstats' number). |
| `possession_start_type` | String | Coarse start-type label for how the possession began: one of "OffDeadball", "OffTimeout", "OffMadeShot", "OffMissedShot" or "OffLiveBallTurnover"; every period's first possession is "OffDeadball". |
| `count_as_possession` | Boolean | False only for a possession starting with 2 seconds or less left in the period with no made free throw or field goal before the period ends; True otherwise. |
| `fg2a` | Int64 | Two-point field goal attempts by the offense team during the possession. |
| `fg2m` | Int64 | Two-point field goals made by the offense team during the possession. |
| `fg3a` | Int64 | Three-point field goal attempts. |
| `fg3m` | Int64 | Three-point field goals made. |
| `fta` | Int64 | Free throw attempts. |
| `ftm` | Int64 | Free throws made. |
| `oreb` | Int64 | Offensive rebounds. |
| `dreb` | Int64 | Defensive rebounds. |
| `tov` | Int64 | Turnovers. |
| `possession_start_type_detail` | String | Fine pbpstats start type that splits made and missed starts by the previous shot's zone and outcome, e.g. "OffArc3Miss", "OffAtRimBlock", "OffFTMake", "OffLiveBallTurnover", "OffTimeout" or "OffDeadball". |
| `possession_start_type_ctg` | String | Coarse start-type bucket used by Cleaning the Glass: one of "off_made", "off_live_rebound", "off_steal", "off_deadball" or "off_timeout". |

**Example**

```python
from sportsdataverse.nba.nba_possessions import build_possessions
from sportsdataverse.nba.nba_play_context import add_start_type_detail
poss = add_start_type_detail(build_possessions(pbp), pbp)
print(poss["possession_start_type_ctg"].value_counts())
```

### add_transition {#add_transition}

`add_transition(possessions: 'pl.DataFrame', enhanced_pbp: 'pl.DataFrame', *, transition_seconds: 'float' = 6.0, variant: 'str' = 'hoop_math') -> 'pl.DataFrame'`

Flag possessions that started in transition, and time their initial play.

CTG defines transition as beginning at the possession start and ending "once
the defense is set", **without publishing a seconds threshold**. We therefore
time the possession's *initial play* — its first shot attempt, trip to the
line, or turnover (CTG's own definition of a "play") — and call the
possession transition when that play lands within `transition_seconds`.

Variants (`~nba_play_context_constants.TRANSITION_VARIANTS`):

* `hoop_math` (default) — any non-timeout start type qualifies.
* `haslametrics` — steal starts only (conservative).
* `bigballr` — the previous possession must have ended live
  (`off_made` / `off_live_rebound` / `off_steal`); a dead-ball start can
  never be transition.

The first possession of a period is never transition. After a timeout the
defense is set by construction, so `off_timeout` never qualifies under any
variant.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `possessions` | `DataFrame` |  | Frame carrying `possession_start_type_ctg` (i.e. the output of `add_start_type_detail`). |
| `enhanced_pbp` | `DataFrame` |  | The enhanced PBP frame the possessions were built from. |
| `transition_seconds` | `float` | `6.0` | Initial-play cutoff. Default 6.0 (`~nba_play_context_constants.DEFAULT_TRANSITION_SECONDS`, calibrated to CTG's published rates; hoop-math's college rule is 10.0). |
| `variant` | `str` | `'hoop_math'` | One of `~nba_play_context_constants.TRANSITION_VARIANTS`. |

**Returns**

`possessions` with `seconds_to_first_play` (Float64, null when the possession had no play), `is_transition_ctg` (Boolean; also as the deprecated `is_transition`), `transition_source` (Utf8: `steal` / `live_rebound` / `made` / `deadball`; null when not transition) and `possession_context` (Utf8: `transition` / `halfcourt` / `misc`) appended.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `possession_number` | Int64 | Possession number. |
| `offense_team_id` | Int64 | Unique identifier for offense team. |
| `defense_team_id` | Int64 | Team id of the defending side on the possession, the opponent of offense_team_id. |
| `start_order_index` | Int64 | Play-by-play order_index of the possession's first row; together with end_order_index it bounds the window of events that belong to the possession. |
| `end_order_index` | Int64 | Play-by-play order_index of the possession's last row, the event that ended it; used to locate the boundary event that starts the next possession. |
| `start_seconds_remaining` | Float64 | Seconds left on the period clock at the possession's first play-by-play row. This can be later than the moment the ball changed hands, for example when that first row is the shot itself. |
| `end_seconds_remaining` | Float64 | Seconds left on the period clock at the event that ended the possession, which is the moment the ball changed hands for the next possession. |
| `points` | Int64 | Points scored. |
| `is_second_chance` | Boolean |  |
| `number_in_period` | Int64 | Ordinal of the possession within its period. A value of 1 marks the period's opening possession, which is always a dead-ball start and never transition. |
| `possession_start_type` | String | Coarse start type assigned by the possession engine, from a five-value vocabulary that includes "OffMadeShot", "OffMissedShot", live-ball turnover, timeout and dead-ball starts. |
| `count_as_possession` | Boolean |  |
| `fg2a` | Int64 |  |
| `fg2m` | Int64 |  |
| `fg3a` | Int64 | Three-point field goal attempts. |
| `fg3m` | Int64 | Three-point field goals made. |
| `fta` | Int64 | Free throw attempts. |
| `ftm` | Int64 | Free throws made. |
| `oreb` | Int64 | Offensive rebounds. |
| `dreb` | Int64 | Defensive rebounds. |
| `tov` | Int64 | Turnovers. |
| `possession_start_type_detail` | String | pbpstats-style detailed start type, split by the shot zone of the preceding event, e.g. "OffCorner3Miss", "OffAtRimBlock", "OffFTMake", "OffLiveBallTurnover", "OffTimeout" or "OffDeadball". |
| `possession_start_type_ctg` | String | Coarse start bucket in the style of Cleaning the Glass: "off_made", "off_live_rebound", "off_steal", "off_deadball" or "off_timeout". |
| `seconds_to_first_play` | Float64 | Seconds from the change of possession to the possession's first shot attempt, trip to the line or turnover. The change of possession is the clock of the event that ended the previous possession, or the possession's own first row for a period opener. Null when the possession had no such play. |
| `is_transition_ctg` | Boolean | Cleaning the Glass-style transition (renamed from is_transition), true when the possession's initial play (first shot, free-throw trip or turnover) lands within transition_seconds (default 6) of its start, under the chosen variant; never on a period's first possession or after a timeout. Not the possessions table's is_transition (add_possession_flags), which uses an 8-second first-shot window. |
| `is_transition` | Boolean | Deprecated copy of is_transition_ctg under its old name; read is_transition_ctg (removed in 0.4.0). Not the possessions table's is_transition (add_possession_flags). |
| `transition_source` | String | Start bucket of a transition possession: "steal", "live_rebound", "made" or "deadball". Null when the possession was not transition. |
| `possession_context` | String | Possession classification: "transition" when flagged as transition, "halfcourt" when it had a timed initial play but was not transition, and "misc" when it had no initial play. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `variant` is not a known transition variant. |

**Example**

```python
poss = add_transition(add_start_type_detail(poss, pbp), pbp)
print(poss["is_transition_ctg"].mean())          # transition frequency

# Tune the knob against the Synergy oracle

poss8 = add_transition(poss, pbp, transition_seconds=8.0)
```

### add_two_for_one_flags {#add_two_for_one_flags}

`add_two_for_one_flags(possessions: 'pl.DataFrame', pbp: 'pl.DataFrame', *, window: 'tuple[float, float]' = (33.0, 46.0), go_floor: 'float' = 27.0, rules: 'str' = 'sdv', shot_clock: 'float' = 24.0) -> 'pl.DataFrame'`

Append the 2-for-1 choice and its end-of-period outcome to possessions (BB-D44).

Near a period's end, a team that gets the ball with about half a minute left can shoot
early, leaving more than a shot clock so it gets the ball back for the last shot (two
possessions to one), or run a normal possession and let the opponent hold for the last
shot. This marks every possession that faces that choice, which one the team made, and
what the rest of the period brought: NBA, G League and WNBA from 2006 (24-second shot clock,
quarters). A game whose first period runs over 15 minutes (WNBA halves and a 30-second shot
clock through 2005; All-Star-weekend exhibitions) gets no `two_for_one`, so no outcomes.
Every clock is seconds left in the period.

**change_clock** (Float64): the clock at the change of possession, the same moment
`seconds_to_first_shot` counts from (the previous possession's last event; a period's
first possession uses its own first event). **first_shot_clock** (Float64): the clock at the
possession's first field-goal attempt, null without one. **margin_at_change** (Int64): the
offense's score minus the defense's at the change of possession, from the pbp running score;
null for a game whose home side the score cannot tell. Set on every possession.

**two_for_one** (Utf8, null outside the window): with `rules="sdv"` the window is
`window[0] < change_clock <= window[1]`; `"went"` when `first_shot_clock >= go_floor`,
`"held"` when not went and the possession ends with 24 or fewer seconds left (the
opponent can hold for the last shot), `"other"` otherwise (an early turnover or foul
trip, or an end between 24 and `go_floor`). Early turnovers and foul trips stay `"other"`
because which teams were going cannot be read from them: second for second, turnovers come more
often here than in an ordinary possession (1.5 times the rate in the NBA, 1.2 in the WNBA), but
most would happen anyway (`tools/models/nba_two_for_one_early_ends.py`). `rules="strict_window"` is a narrower,
fixed-rule variant for comparison with tables built that way: the change clock rounded
half-to-even (as numpy does) in 34-40 s, `"went"` for a first shot within 7 s, `"held"`
for a later first shot and a rounded end clock of 24 or less, and in the 4th quarter only
when `|margin_at_change| <= 10`; `window` and `go_floor` are ignored
(`tools/models/nba_two_for_one_parity.py` checks it against a published 2025-26 table).

In the window: **extra_possession** (Boolean), the offense has the ball again after the
defense has had it, in the same period, on a possession whose change clock is above 0 (a
0.4-second heave counts; a team that keeps the ball does not); **sequence_points**
(Int64), the offense's points on this and its later possessions in the period;
**sequence_points_allowed** (Int64), the defense's points on its possessions after this one
in the period; **sequence_net** (Int64), the difference. All four are null outside it.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `possessions` | `DataFrame` |  | Every possession of each game (the previous possession's clock and the rest of the period are read from it; do not filter it first). Needs `game_id`, `period`, `possession_number`, `number_in_period`, `start_order_index`, `end_order_index`, `start_seconds_remaining`, `end_seconds_remaining`, `offense_team_id`, `defense_team_id` and `points`. |
| `pbp` | `DataFrame` |  | The play-by-play of those games. Needs `game_id`, `order_index`, `event_type`, `seconds_remaining`, `score_home` and `score_away`. |
| `window` | `tuple[float, float]` | `(33.0, 46.0)` | `(lo, hi]` on the change clock for `rules="sdv"`. Default `TWO_FOR_ONE_WINDOW`. |
| `go_floor` | `float` | `27.0` | The first-shot clock at or above which a possession went 2-for-1, for `rules="sdv"`. Default `TWO_FOR_ONE_GO_FLOOR`. |
| `rules` | `str` | `'sdv'` | `"sdv"` (default, the calibrated window and floor) or `"strict_window"` (the fixed 34-40 s, 7-second variant above). |
| `shot_clock` | `float` | `24.0` | Must be 24.0: the window and floor are calibrated for that shot clock only. College (30 seconds) raises: its teams show no window where they hurry. |

**Returns**

`possessions` with `TWO_FOR_ONE_SCHEMA` appended; every input column, value, row and row order is unchanged. An empty frame returns zero rows with those columns.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `possession_number` | Int64 | Possession number. |
| `offense_team_id` | Int64 | Unique identifier for offense team. |
| `defense_team_id` | Int64 | NBA Stats team id of the defending team for the possession. |
| `start_order_index` | Int64 | order_index of the play-by-play event that starts the possession. |
| `end_order_index` | Int64 | order_index of the play-by-play event that ends the possession. |
| `start_seconds_remaining` | Float64 | Seconds remaining in the period when the possession started. |
| `end_seconds_remaining` | Float64 | Seconds remaining in the period when the possession ended. |
| `points` | Int64 | Points scored. |
| `is_second_chance` | Boolean | Whether the row is a second-chance continuation following an offensive rebound. |
| `number_in_period` | Int64 | Possession number within the period, both teams counted, resetting to 1 at each period start. |
| `possession_start_type` | String | How the possession began (e.g. off a made shot, defensive rebound, turnover, or period start). |
| `count_as_possession` | Boolean | Whether the row counts as a true possession for per-possession rate stats. |
| `fg2a` | Int64 | Two-point field goal attempts during the possession. |
| `fg2m` | Int64 | Two-point field goals made during the possession. |
| `fg3a` | Int64 | Three-point field goal attempts. |
| `fg3m` | Int64 | Three-point field goals made. |
| `fta` | Int64 | Free throw attempts. |
| `ftm` | Int64 | Free throws made. |
| `oreb` | Int64 | Offensive rebounds. |
| `dreb` | Int64 | Defensive rebounds. |
| `tov` | Int64 | Turnovers. |
| `off_player_1` | Int64 | NBA Stats player id of offensive on-court player 1 of 5 for the possession. |
| `off_player_2` | Int64 | NBA Stats player id of offensive on-court player 2 of 5 for the possession. |
| `off_player_3` | Int64 | NBA Stats player id of offensive on-court player 3 of 5 for the possession. |
| `off_player_4` | Int64 | NBA Stats player id of offensive on-court player 4 of 5 for the possession. |
| `off_player_5` | Int64 | NBA Stats player id of offensive on-court player 5 of 5 for the possession. |
| `def_player_1` | Int64 | NBA Stats player id of defensive on-court player 1 of 5 for the possession. |
| `def_player_2` | Int64 | NBA Stats player id of defensive on-court player 2 of 5 for the possession. |
| `def_player_3` | Int64 | NBA Stats player id of defensive on-court player 3 of 5 for the possession. |
| `def_player_4` | Int64 | NBA Stats player id of defensive on-court player 4 of 5 for the possession. |
| `def_player_5` | Int64 | NBA Stats player id of defensive on-court player 5 of 5 for the possession. |
| `lineup_source` | String | Provenance of the on-court lineup identification for the row (how the five-man units were resolved). |
| `season` | Int64 | Season year. |
| `seconds_to_first_shot` | Float64 | Seconds from the change of possession to the possession's first field-goal attempt (add_possession_flags), passed through unchanged; null when it has no field-goal attempt. |
| `is_transition` | Boolean | The possessions table's transition flag (add_possession_flags), passed through unchanged. |
| `is_garbage_time` | Boolean | The possessions table's garbage-time flag (add_possession_flags), passed through unchanged. |
| `change_clock` | Float64 | Seconds left in the period at the change of possession (the previous possession's last event; a period's first possession uses its own first event), the moment seconds_to_first_shot counts from. Set on every possession. |
| `first_shot_clock` | Float64 | Seconds left in the period at the possession's first field-goal attempt (change_clock minus seconds_to_first_shot); null when it has no field-goal attempt. |
| `two_for_one` | String | The 2-for-1 choice, null outside the window (change_clock in (33, 46] by default). went when the first shot leaves at least go_floor (27) seconds, held when not and the possession ends with 24 or fewer left (the opponent can hold for the last shot), other otherwise (an early turnover or foul trip, or an end between 24 and 27). |
| `extra_possession` | Boolean | In the window, whether the offense has the ball again after the defense has had it, in the same period, on a possession whose change clock is above 0 (a last-second heave counts; keeping the ball does not); null outside it. |
| `sequence_points` | Int64 | In the window, the offense's points on this possession and its later ones in the period; null outside it. |
| `sequence_points_allowed` | Int64 | In the window, the defense's points on its possessions after this one in the period; null outside it. |
| `sequence_net` | Int64 | sequence_points minus sequence_points_allowed; null outside the window. |
| `margin_at_change` | Int64 | The offense's score minus the defense's at the change of possession, from the play-by-play running score. Set on every possession, except null for a game whose home side the score cannot tell. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a needed column is missing, a column it would write already exists, `game_id` differs in dtype between the frames, `offense_team_id` and `defense_team_id` differ in dtype, `rules` is unknown, `shot_clock` is not 24, or a possession has no event in `pbp` (the wrong season, a filtered frame). |

**Example**

```python
from sportsdataverse.nba import load_nba_stats_pbp, load_nba_stats_possessions
from sportsdataverse.nba.nba_possession_flags import TWO_FOR_ONE_SCHEMA, add_two_for_one_flags

raw = load_nba_stats_possessions(2026).drop(*TWO_FOR_ONE_SCHEMA, strict=False)
poss = add_two_for_one_flags(raw, load_nba_stats_pbp(2026))
print(poss.group_by("two_for_one").len())

# The fixed-rule variant, for comparison

strict = add_two_for_one_flags(raw, load_nba_stats_pbp(2026), rules="strict_window")
```

### box_features {#box_features}

`box_features(player_logs: 'pl.DataFrame', team_logs: 'pl.DataFrame', *, game_ids: 'Optional[List[str]]' = None) -> 'pl.DataFrame'`

Aggregate per-player per-100-possession box features over a set of games.

Restricting `game_ids` to a fold's games is the harness leakage guard.

Per-100 possessions are computed per game (so mid-window trades use each
game's own team pace), then summed — the result is fully deterministic.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `player_logs` | `DataFrame` |  | Per-player-per-game box lines (`game_id`, `team_id`, `player_id`, `min`, and the counting stats in `_STATS`). |
| `team_logs` | `DataFrame` |  | Per-team-per-game lines (`game_id`, `team_id`, `min`, `fga`, `oreb`, `tov`, `fta`) for the possession estimate. |
| `game_ids` | `Optional[List[str]]` | `None` | Optional subset of `game_id` to include (default: all). |

**Returns**

One row per player: `player_id`, the `_STATS` per-100 rates, `min` (total), `gp` (games). Empty frame with that schema on empty input.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `pts` | Float64 | Points scored. |
| `fg3m` | Float64 | Three-point field goals made. |
| `fga` | Float64 | Field goal attempts. |
| `fta` | Float64 | Free throw attempts. |
| `ast` | Float64 | Assists. |
| `oreb` | Float64 | Offensive rebounds. |
| `dreb` | Float64 | Defensive rebounds. |
| `stl` | Float64 | Steals. |
| `blk` | Float64 | Blocks. |
| `tov` | Float64 | Turnovers. |
| `pf` | Float64 | Personal fouls. |
| `min` | Float64 | Minutes played. |
| `gp` | Int64 | Games played. |

### build_play_context_shots {#build_play_context_shots}

`build_play_context_shots(possessions: 'pl.DataFrame', enhanced_pbp: 'pl.DataFrame', *, putback_seconds: 'float' = 2.0) -> 'pl.DataFrame'`

Build the per-shot frame carrying CTG's play context.

CTG assigns context **per play**, not per possession: one possession can
contain a transition miss, a halfcourt reset and a putback. This frame is the
play-level view — one row per field-goal attempt.

* `is_putback` — pbpstats `field_goal.py:112-144`: an **unassisted 2-point**
  attempt whose preceding event is a **real offensive rebound by the same
  player**, within `putback_seconds`. A three is never a putback.
* `is_second_chance_shot` — the shot follows an offensive rebound earlier in
  the same possession.
* `shot_context` — `transition` / `putback` / `halfcourt`. **Transition
  wins over putback**, reproducing CTG exactly: "if a team comes down in
  transition and misses a shot but gets a putback, that putback is classified
  as part of the overall transition event."

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `possessions` | `DataFrame` |  | Frame from `add_transition` (needs `is_transition_ctg`). |
| `enhanced_pbp` | `DataFrame` |  | The enhanced PBP frame the possessions were built from. |
| `putback_seconds` | `float` | `2.0` | Rebound-to-shot window. Default 2.0 (pbpstats). |

**Returns**

Polars DataFrame with schema `PLAY_CONTEXT_SHOTS_SCHEMA` — one row per field-goal attempt. Empty input returns the zero-row schema.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `possession_number` | Int64 | Possession number. |
| `order_index` | Int64 | Sequence position of the shot's event within the enhanced play-by-play, used to place the shot inside its possession's start and end order-index window. |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `team_id` | Int64 | Unique team identifier. |
| `person_id` | Int64 | Unique player identifier (V3 endpoints). |
| `shot_value` | Int64 | Point value of the shot (2 or 3). |
| `shot_made` | Boolean | True when the field-goal attempt was made and false when it was missed. |
| `ctg_shot_zone` | String | Cleaning the Glass shot-location zone: "at_rim" (under 4 ft), "short_mid" (4 to under 14 ft), "long_mid" (14 ft or more, inside the arc), "corner_3" or "arc_3" (any non-corner three). |
| `is_assisted` | Boolean | True when the shot was made and its play description credits an assist (contains "AST"); always false for misses. |
| `is_putback` | Boolean | True for an unassisted 2-point attempt whose previous substantive event is the same player's rebound within the putback window (2 seconds by default); a three is never a putback. |
| `is_second_chance_shot` | Boolean | True when the shooting team has a rebound earlier in the same possession, so the attempt follows an offensive rebound. |
| `shot_context` | String | Play context of the attempt: "transition", "putback" or "halfcourt". Transition takes precedence, so a putback inside a transition possession is labeled "transition". |

**Example**

```python
shots = build_play_context_shots(poss, pbp)
print(shots.group_by("shot_context").len())
print(shots.filter(pl.col("is_putback") == True).height)
```

### build_possession_shooting {#build_possession_shooting}

`build_possession_shooting(enhanced_pbp: 'pl.DataFrame') -> 'pl.DataFrame'`

Build the per-shooter companion frame from an enhanced play-by-play DataFrame.

Companion to `build_possessions`: instead of one team-level row per
possession, emits one row per distinct shooter (`player_id`) per
possession, with their own `fg2a/fg2m/fg3a/fg3m/fta/ftm` counts. Shares
the same possession-group traversal as `build_possessions` via
`_assemble` — the two frames are always built from a single
consistent pass over the play-by-play. Consumed by WP2's luck-adjusted
shooting response.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `enhanced_pbp` | `DataFrame` |  | Polars DataFrame with schema `ENHANCED_PBP_SCHEMA` (from `~sportsdataverse.nba.nba_enhanced_pbp.enhanced_pbp_from_payload`). An empty or malformed frame returns a zero-row frame with `POSSESSION_SHOOTING_SCHEMA` — never raises. |

**Returns**

Polars DataFrame with schema `POSSESSION_SHOOTING_SCHEMA`. One row per `(possession_number, player_id)` pair. Events with `person_id == 0` are skipped (unattributable to a shooter — they still count toward `build_possessions`' team-level totals). Per-possession sums of the six shooting columns match the corresponding `build_possessions` columns exactly.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `possession_number` | Int64 | Possession number. |
| `player_id` | Int64 | Unique player identifier. |
| `team_id` | Int64 | Unique team identifier. |
| `fg2a` | Int64 | Two-point field goal attempts by this shooter within the possession; summed across shooters, it equals the possession's team-level two-point attempt count. |
| `fg2m` | Int64 | Two-point field goals made by this shooter within the possession; summed across shooters, it equals the possession's team-level two-point makes. |
| `fg3a` | Int64 | Three-point field goal attempts. |
| `fg3m` | Int64 | Three-point field goals made. |
| `fta` | Int64 | Free throw attempts. |
| `ftm` | Int64 | Free throws made. |

**Example**

```python
import json, pathlib
from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload
from sportsdataverse.nba.nba_possessions import build_possession_shooting

payload = json.loads(pathlib.Path("playbyplayv3.json").read_text())
pbp = enhanced_pbp_from_payload(payload)
sh = build_possession_shooting(pbp)
print(sh.shape, sh.schema["player_id"])

# Per-player shooting totals

import polars as pl
totals = sh.group_by("player_id").agg(
    pl.col("fg3m").sum(), pl.col("ftm").sum()
)
print(totals.head())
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

`flag_garbage_time(possessions: 'pl.DataFrame', enhanced_pbp: 'pl.DataFrame', *, starters_on_court: 'Optional[dict[int, int]]' = None) -> 'pl.DataFrame'`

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
| `enhanced_pbp` | `DataFrame` |  | The enhanced PBP frame (supplies the running score). |
| `starters_on_court` | `Optional[dict[int, int]]` | `None` | Optional map `possession_number -> number of starters on the floor across BOTH teams`. When given, a possession is garbage time only if that count is <= `~nba_play_context_constants.GARBAGE_TIME_MAX_STARTERS`. |

**Returns**

`possessions` with Boolean `is_garbage_time_ctg` (also as the deprecated `is_garbage_time`) and Utf8 `garbage_time_basis` (`"margin_and_starters"` or `"margin_only"`) appended.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `possession_number` | Int64 | Possession number. |
| `offense_team_id` | Int64 | Unique identifier for offense team. |
| `defense_team_id` | Int64 |  |
| `start_order_index` | Int64 | Play-by-play order_index of the event that opens the possession; the running score at this event sets the margin used for the garbage-time test. |
| `end_order_index` | Int64 |  |
| `start_seconds_remaining` | Float64 | Game-clock seconds left in the period when the possession begins; the garbage-time minute bands are checked against this value. |
| `end_seconds_remaining` | Float64 |  |
| `points` | Int64 | Points scored. |
| `is_second_chance` | Boolean |  |
| `number_in_period` | Int64 |  |
| `possession_start_type` | String |  |
| `count_as_possession` | Boolean |  |
| `fg2a` | Int64 |  |
| `fg2m` | Int64 |  |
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
| `defense_team_id` | Int64 |  |
| `start_order_index` | Int64 |  |
| `end_order_index` | Int64 |  |
| `start_seconds_remaining` | Float64 | Seconds left on the period's game clock when the possession began. |
| `end_seconds_remaining` | Float64 |  |
| `points` | Int64 | Points scored. |
| `is_second_chance` | Boolean |  |
| `number_in_period` | Int64 |  |
| `possession_start_type` | String |  |
| `count_as_possession` | Boolean |  |
| `fg2a` | Int64 |  |
| `fg2m` | Int64 |  |
| `fg3a` | Int64 | Three-point field goal attempts. |
| `fg3m` | Int64 | Three-point field goals made. |
| `fta` | Int64 | Free throw attempts. |
| `ftm` | Int64 | Free throws made. |
| `oreb` | Int64 | Offensive rebounds. |
| `dreb` | Int64 | Defensive rebounds. |
| `tov` | Int64 | Turnovers. |
| `off_player_1` | Int64 |  |
| `off_player_2` | Int64 |  |
| `off_player_3` | Int64 |  |
| `off_player_4` | Int64 |  |
| `off_player_5` | Int64 |  |
| `def_player_1` | Int64 |  |
| `def_player_2` | Int64 |  |
| `def_player_3` | Int64 |  |
| `def_player_4` | Int64 |  |
| `def_player_5` | Int64 |  |
| `lineup_source` | String |  |
| `is_heave_possession` | Boolean | True when the possession starts with 4 or fewer seconds left on the clock in one of the first three quarters (Cleaning the Glass's projected heave possessions). Fourth-quarter and overtime possessions are always False, and rows with a missing period or clock value are False. |

**Example**

```python
poss = flag_heave_possessions(poss)
clean = poss.filter(pl.col("is_heave_possession") == False)
```
