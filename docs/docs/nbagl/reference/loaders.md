---
title: NBAGL dataset loaders
sidebar_label: Loaders
description: "NBAGL dataset loaders in sdv-py: the load_* functions that read the SportsDataverse release assets."
sidebar_position: 1
toc_max_heading_level: 2
---
# NBAGL dataset loaders

Pipeline: scrape / raw → enrich → release asset → `load_*()`

## Automation status

| Dataset | Release tag | Pipeline |
|---|---|---|
| `load_nbagl_stats_schedules` | [nbagl_stats_schedules](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nbagl_stats_schedules) | — |
| `load_nbagl_stats_pbp` | [nbagl_stats_pbp](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nbagl_stats_pbp) | — |
| `load_nbagl_stats_possessions` | [nbagl_stats_possessions](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nbagl_stats_possessions) | — |
| `load_nbagl_stats_lineups` | [nbagl_stats_lineups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nbagl_stats_lineups) | — |
| `load_nbagl_stats_transactions` | [nbagl_stats_transactions](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nbagl_stats_transactions) | — |
| `load_nbagl_stats_referee_assignments` | [nbagl_stats_referee_assignments](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nbagl_stats_referee_assignments) | — |

## load_nbagl_stats_schedules

Release: [nbagl_stats_schedules](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nbagl_stats_schedules) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nbagl_stats_schedules/nbagl_schedule_{season + 1}.parquet`

:::caution[Coverage]
NBA G League regular season, cup and playoff games; the running season also lists the games still to be played. Finished games of a kind the league's ids don't name (13 in 2021-22, one each in 2025-26 and 2026-27) are left out.
:::

### Returns {#load_nbagl_stats_schedules-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | String | NBA Stats game id, ten characters starting with 20 (the G League). |
| `season` | Int64 | Season END year: 2026 is the 2025-26 season. |
| `season_type` | String | regular-season, cup (tip-off tournament and winter showcase) or playoffs. Preseason and all-star games are left out. |
| `game_date` | String | Game date (YYYY-MM-DD). |
| `matchup` | String | The two teams, home team first (e.g. 'CLC vs. SBL'). |
| `home_team_id` | Int64 | NBA Stats team id of the home team. |
| `home_team_abbreviation` | String | Three-letter abbreviation of the home team (e.g. "CLC"). |
| `home_team_name` | String | City and name of the home team; null where the league's schedule names neither. |
| `home_pts` | Int64 | Final points scored by the home team. |
| `home_wl` | String | Home team's result for the game (W or L). |
| `away_team_id` | Int64 | NBA Stats team id of the away team. |
| `away_team_abbreviation` | String | Three-letter abbreviation of the away team (e.g. "SBL"). |
| `away_team_name` | String | City and name of the away team; null where the league's schedule names neither. |
| `away_pts` | Int64 | Final points scored by the away team. |
| `away_wl` | String | Away team's result for the game (W or L). |

```python
load_nbagl_stats_schedules(seasons=2025)
```

## load_nbagl_stats_pbp

Release: [nbagl_stats_pbp](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nbagl_stats_pbp) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nbagl_stats_pbp/nbagl_play_by_play_{season + 1}.parquet`

:::caution[Coverage]
Nearly every overtime since 2022-23, and the fourth quarter of 31 cup games in 2022-23, has no clock in the league's own file, so ``seconds_remaining`` is null there.
:::

### Returns {#load_nbagl_stats_pbp-returns}

| col_name | type | description |
|---|---|---|
| `order_index` | Int64 | Stable within-game ordering index for events after pbpstats-style reordering of the raw feed. |
| `action_number` | Int64 | The league's own number of the action; paired events (block and miss, steal and turnover) share one. |
| `clock` | String | Time left in the period as the league writes it (e.g. 'PT03M36.00S'). |
| `period` | Int64 | Period of the game (1 to 4; 5 and up are overtimes). |
| `team_id` | Int64 | NBA Stats team id of the team the event belongs to; 0 when it belongs to none. |
| `team_tricode` | String | Three-letter code of that team (e.g. 'CLC'); empty when there is none. |
| `person_id` | Int64 | NBA Stats player id of the event's player; the team's id, or 0, on a team event. |
| `player_name` | String | Family name of the event's player. |
| `player_name_i` | String | First initial and family name of the event's player (e.g. 'J. Thor'). |
| `x_legacy` | Int64 | Shot location across the court, in tenths of a foot from the basket. |
| `y_legacy` | Int64 | Shot location along the court, in tenths of a foot from the basket. |
| `shot_distance` | Int64 | Shot distance from the basket, in feet. |
| `shot_result` | String | Result of a field-goal attempt ('Made' or 'Missed'); empty on other events. |
| `is_field_goal` | Int64 | 1 if the event is a field-goal attempt, 0 otherwise. |
| `score_home` | String | Home team's score after the event, as text. |
| `score_away` | String | Away team's score after the event, as text. |
| `points_total` | Int64 | Both teams' points added together after a score; 0 on events that score nothing. |
| `location` | String | Side of the event's team: h (home), v (visitor) or empty. |
| `description` | String | The event in the league's own words. |
| `action_type` | String | The league's event type (e.g. 'Made Shot', 'Substitution'). |
| `sub_type` | String | The league's finer type (e.g. 'Driving Dunk Shot'). 'Free Throw 2PT' and 'Free Throw 3PT' are one free throw worth two or three points. |
| `video_available` | Int64 | 1 if the league lists video for the event, 0 otherwise. |
| `shot_value` | Int64 | Points the field-goal attempt is worth (2 or 3); 0 on other events. |
| `action_id` | Int64 | The league's running id of the event within the game. |
| `game_id` | String | NBA Stats game id, ten characters starting with 20 (the G League). |
| `seconds_remaining` | Float64 | Seconds left in the period; null in a period without a clock. |
| `event_type` | String | Event type in snake case (made_shot, missed_shot, free_throw, rebound, turnover, foul, substitution, timeout and so on). |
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
| `order_repair` | String | The event-order repair that moved this row, when one did: sub_before_last_ft, putback_reb_before_make, reb_after_its_miss, replay_at_typed_position, period_row_at_typed_position, ft_in_typed_order, ft_in_trip_order or own_sub_after_own_events; null on a row left in its period, clock and action_id order. |
| `is_steal` | Boolean | True on a v3 steal row (an empty action_type, X STEAL (n STL)); the turnover just before it is is_live_ball_turnover. False otherwise. |
| `is_block` | Boolean | True on a v3 block row (an empty action_type, X BLOCK (n BLK)); the miss just before it is is_blocked. False otherwise. |
| `shot_family` | String | Family of the field-goal attempt from sub_type, first match wins: heave, dunk, tip, hook, layup (a finger roll too), else jump_shot; the ESPN vocabulary. Null off field goals. |
| `is_driving` | Boolean | True when the field-goal attempt's sub_type says driving (Driving Layup Shot); False otherwise, and off field goals. |
| `is_pullup` | Boolean | True when the field-goal attempt's sub_type says pull-up (Pullup Jump Shot); False otherwise, and off field goals. |
| `is_step_back` | Boolean | True when the field-goal attempt's sub_type says step-back (Step Back Jump Shot); False otherwise, and off field goals. |
| `is_floater` | Boolean | True when the field-goal attempt's sub_type says floater (Floating Jump Shot); False otherwise, and off field goals. |
| `is_turnaround` | Boolean | True when the field-goal attempt's sub_type says turnaround (Turnaround Jump Shot); False otherwise, and off field goals. |
| `is_fadeaway` | Boolean | True when the field-goal attempt's sub_type says fadeaway (Fade Away Jump Shot); False otherwise, and off field goals. |
| `is_running` | Boolean | True when the field-goal attempt's sub_type says running (Running Layup Shot); False otherwise, and off field goals. |
| `is_cutting` | Boolean | True when the field-goal attempt's sub_type says cutting (Cutting Dunk Shot); False otherwise, and off field goals. |
| `is_alley_oop` | Boolean | True when the field-goal attempt's sub_type says alley-oop (Alley Oop Dunk Shot); False otherwise, and off field goals. |
| `is_putback_type` | Boolean | True when the field-goal attempt's sub_type says putback (Putback Layup Shot; the shot's type, not is_putback's timing); False otherwise, and off field goals. |
| `is_tip` | Boolean | True when the field-goal attempt's sub_type says tip (tip, tip-in, tipped) (Tip Dunk Shot); False otherwise, and off field goals. |
| `is_bank` | Boolean | True when the field-goal attempt's sub_type says bank (Driving Floating Bank Jump Shot); False otherwise, and off field goals. |
| `is_reverse` | Boolean | True when the field-goal attempt's sub_type says reverse (Reverse Layup Shot); False otherwise, and off field goals. |
| `is_finger_roll` | Boolean | True when the field-goal attempt's sub_type says finger roll (Finger Roll Layup Shot); False otherwise, and off field goals. |
| `is_assisted` | Boolean | True on a made field goal whose description credits an assist ((X n AST)); False otherwise. |
| `is_blocked` | Boolean | True on a missed field goal whose next row in the event order is a block row; False otherwise. |
| `ft_number` | Int32 | Which free throw of the trip this attempt is (the 1 of Free Throw 1 of 2; 1 on the G League's one-shot Free Throw 2PT); null on technical and other free throws without an n of m, and off free throws. |
| `ft_attempts` | Int32 | Free throws in the trip (the 2 of Free Throw 1 of 2; 1 on the G League's one-shot Free Throw 2PT); null where ft_number is. |
| `ft_kind` | String | Kind of free throw from sub_type: technical, flagrant or regular; null off free throws and on a free throw with no sub_type. |
| `foul_class` | String | Foul class from sub_type, first match wins, the ESPN and NCAA vocabulary: double_technical, defensive_three_seconds, flagrant_2, flagrant_1, transition_take, take, shooting_block, blocking, technical, shooting, charge, offensive, loose_ball, away_from_play, clear_path, double_personal, inbound or personal. Null on non-foul rows and on a foul whose sub_type is blank or names no class. |
| `is_shooting_foul` | Boolean | True on a shooting foul (foul_class shooting or shooting_block); False otherwise, a foul with no class included. |
| `is_offensive_foul` | Boolean | True on an offensive foul or charge; False otherwise, a foul with no class included. |
| `is_flagrant` | Boolean | True on a flagrant 1 or 2 foul; False otherwise, a foul with no class included. |
| `is_technical` | Boolean | True on a technical foul (technical, double technical or defensive three seconds); False otherwise, a foul with no class included. |
| `is_take_foul` | Boolean | True on a take or transition-take foul; False otherwise, a foul with no class included. |
| `is_looseball_foul` | Boolean | True on a loose-ball foul; False otherwise, a foul with no class included. |
| `turnover_type_std` | String | Canonical turnover type from sub_type, the ESPN vocabulary (bad_pass, lost_ball, traveling, shot_clock, offensive_foul, also for a bare Foul, out_of_bounds_bad_pass, out_of_bounds_lost_ball, out_of_bounds_step, backcourt, three_seconds, five_seconds, eight_seconds, ten_seconds, palming, double_dribble, discontinued_dribble, kicked_ball, inbound, lane_violation, jump_ball_violation, illegal_assist, illegal_screen, basket_from_below, too_many_players, excess_timeout, offensive_goaltending or out_of_bounds); unspecified when it names none; null off turnovers. |
| `is_live_ball_turnover` | Boolean | True on a turnover whose next row in the event order is a steal row; False otherwise. |
| `is_team_turnover` | Boolean | True on a turnover charged to the team: a person_id set and either equal to team_id or with team_id 0 (the team's id is in person_id); False otherwise. |
| `violation_type` | String | Violation kind on a Violation row from sub_type: kicked_ball, delay_of_game, defensive_goaltending, lane, double_lane or jump_ball; null on other rows and on a kind not mapped. |
| `timeout_type` | String | Timeout kind: full (Regular), short, official (Official and Official TV) or challenge. Null on other rows and on a kind not mapped (the WNBA's Reset, blank). |
| `challenge_outcome` | String | Ruling of an Instant Replay row from sub_type: overturned (Overturn, the G League's Changed), stands or supported; null off replay rows and on one that names no ruling. |
| `is_ref_review` | Boolean | True on an Instant Replay row that is not a coach's challenge (the referees' own review); False otherwise. |
| `challenge_timeout_retained` | Boolean | False except on a coach's challenge, where it is null: v3 does not say whether the challenger kept its timeout. |
| `is_offensive_rebound` | Boolean | True on a rebound by the team of the last missed shot or free throw in the event order, team rebounds included; False otherwise. Independent of is_deadball_rebound: the dead-ball board after a shooter's non-final miss is their team's, so offensive too. |
| `is_deadball_rebound` | Boolean | True on a rebound after a missed free throw that is not the trip's last (its ft_number below ft_attempts); False otherwise. |
| `is_team_play` | Boolean | True on a rebound, turnover, field goal or free throw credited to the team: a person_id set and either equal to team_id or with team_id 0; False otherwise. |
| `player_fouls` | Int32 | On a foul row, the fouler's personal fouls so far, this one included, from the description's (P4.T3) (the 4); null on other rows and on a foul whose description carries no counter. |
| `team_fouls_period` | Int32 | On a foul row, the fouling team's fouls in the period from the description's (P4.T3) (the 3); null on other rows, on a foul in the penalty ((P2.PN), no count) and on one that ships (P2) only. |
| `in_penalty` | Boolean | On a foul row with a team counter, True when it reads PN ((P2.PN): the fouling team is in the penalty) and False when it reads a count ((P4.T3)); null on other rows and on a foul with no team counter ((P2) only, or none). |
| `official_name` | String | Name of the official stats.nba.com lists on the row, first initial and last name (e.g. J.Goble), read from the end of the description; null when none is named. |
| `assist_player_name` | String | On a made field goal, the assister's name from the description's (Miller 3 AST); null elsewhere and on an unassisted make. |
| `timeouts_remaining_full` | Int32 | On a timeout row, the team's full timeouts left from the description's (Full 6 Short 0) / (Reg.5 Short 0) (the 6 / 5); null elsewhere and when the description carries no counter. |
| `timeouts_remaining_short` | Int32 | On a timeout row, the team's short timeouts left from the description's (Full 6 Short 0) (the 0); null elsewhere and when the description carries no counter. |
| `jump_ball_recoverer_name` | String | On a jump-ball row, the player who gained the tip, from the description's Tip to X; null elsewhere and when none is named. |
| `possession_number` | Int64 | Number of the possession the event belongs to, within the game. |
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
| `possession_start_type` | String | How the row's possession began: period_start for a period's first possession; otherwise the last hand-over since the previous possession began: after_made_fg, after_made_ft (not a technical or flagrant free throw, after which the ball stays), after_live_ball_turnover, after_dead_ball_turnover, after_jump_ball, or after_def_rebound for a miss that a player rebounded; after_other_dead_ball when a team rebound won the miss (out of bounds, an inbound) or no hand-over came. A held ball that opens the possession on a team rebound, or with no hand-over, makes it after_jump_ball. Null on a row outside every possession (period rows and the opening jump ball). |
| `is_ato` | Boolean | True on every row of a possession that begins after a team timeout (not an official one) called between the hand-over and the possession's first field-goal attempt, free throw or turnover; False otherwise. Null on a row outside every possession (period rows and the opening jump ball). |
| `seconds_into_possession` | Float64 | Game-clock seconds since the possession began: since the hand-over, the start of the period for period_start, or the rebound or held ball when the possession's first row is one; never negative. Null on a row outside every possession (period rows and the opening jump ball). |
| `is_putback` | Boolean | True on an unassisted field-goal attempt whose previous attempt, rebound, free throw or timeout is a live (not dead-ball) offensive rebound in the same possession at most 3 seconds earlier; False otherwise. |
| `is_and_one` | Boolean | True on a made field goal with a foul by the other team at its clock whose team then shoots the next free throw alone and regular (1 of 1) within 5 seconds, or listed that lone free throw just before the make at the same clock; False when that free throw is a technical or flagrant one, and on other rows. |
| `ft_trip_id` | Int64 | On free-throw rows, the trip, numbered 1, 2, ... in the game by its first row: one team's free throws, each within 5 seconds of the last, split by kind and length, so a technical taken inside a trip is its own trip. Null off free throws. |
| `ft_trip_kind` | String | The trip's kind, on its free-throw rows: technical or flagrant (the free throw says so), and_one, away_from_play, shooting (the other team's foul at that clock is a shooting foul) or bonus (a classed non-shooting foul); null off free throws and when no foul tells the kind. |
| `is_end_period_heave` | Boolean | True on a field-goal attempt with 4 seconds or less left in the period that is typed a heave or comes from 40 feet or more; False on other attempts and off field goals; null on an attempt with no period clock. |
| `is_clutch` | Boolean | True in the last 5:00 of the fourth quarter or of an overtime, with the score within 5 points before the play; False otherwise. |
| `is_foul_to_give` | Boolean | True on a non-shooting defensive foul (personal, take, loose ball, blocking or inbound; never a transition take or clear-path foul) that leaves the fouling team short of the penalty, with 24 seconds or less left in the period; False otherwise. Null on a row with no clock. |
| `is_intentional_foul` | Boolean | True on a non-shooting defensive foul by the trailing team, down 1 to 10 points before the play, in the last 60 seconds of the fourth quarter or of an overtime: the foul to stop the clock, not a call by the officials. False otherwise. Null on a row with no clock. |
| `season` | Int64 | Season END year: 2026 is the 2025-26 season. |

```python
load_nbagl_stats_pbp(seasons=2025)
```

## load_nbagl_stats_possessions

Release: [nbagl_stats_possessions](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nbagl_stats_possessions) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nbagl_stats_possessions/nbagl_possessions_{season + 1}.parquet`

:::caution[Coverage]
Nearly every overtime since 2022-23 has no clock in the league's own file, so the start and end seconds are null there.
:::

### Returns {#load_nbagl_stats_possessions-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | String | NBA Stats game id, ten characters starting with 20 (the G League). |
| `period` | Int64 | Period of the game (1 to 4; 5 and up are overtimes). |
| `possession_number` | Int64 | Number of the possession within the game. |
| `offense_team_id` | Int64 | NBA Stats team id of the team with the ball. |
| `defense_team_id` | Int64 | NBA Stats team id of the defending team for the possession. |
| `start_order_index` | Int64 | order_index of the play-by-play event that starts the possession. |
| `end_order_index` | Int64 | order_index of the play-by-play event that ends the possession. |
| `start_seconds_remaining` | Float64 | Seconds remaining in the period when the possession started. |
| `end_seconds_remaining` | Float64 | Seconds remaining in the period when the possession ended. |
| `points` | Int64 | Points the offense scored in the possession (its score step), plus any score it made while on defense since its previous possession (a technical free throw, say), credited here with its shots. |
| `is_second_chance` | Boolean | Whether the row is a second-chance continuation following an offensive rebound. |
| `number_in_period` | Int64 | Sequential possession number for the offense within the period. |
| `possession_start_type` | String | How the possession began (e.g. off a made shot, defensive rebound, turnover, or period start). |
| `count_as_possession` | Boolean | Whether the row counts as a true possession for per-possession rate stats. |
| `fg2a` | Int64 | Two-point field goal attempts during the possession. |
| `fg2m` | Int64 | Two-point field goals made during the possession. |
| `fg3a` | Int64 | Three-point field goal attempts during the possession. |
| `fg3m` | Int64 | Three-point field goals made during the possession. |
| `fta` | Int64 | Free throws taken during the possession. One worth two or three points counts once, so don't read points from it. |
| `ftm` | Int64 | Free throws made during the possession. One worth two or three points counts once, so don't read points from it. |
| `oreb` | Int64 | Offensive rebounds during the possession. |
| `dreb` | Int64 | Defensive rebounds during the possession. |
| `tov` | Int64 | Turnovers during the possession. |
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
| `lineup_source` | String | Where the ten players come from: rotation (the league's rotation file) or pbp (starters and substitutions, for a game without a usable rotation file). |
| `season` | Int64 | Season END year: 2026 is the 2025-26 season. |
| `seconds_to_first_shot` | Float64 | Seconds from the change of possession (change_clock) to the possession's first field-goal attempt; null when it has none. |
| `is_transition` | Boolean | True when the possession starts off a made shot, a missed shot or a live-ball turnover, is not its period's first, and gets its first field-goal attempt within 8 seconds. |
| `is_garbage_time` | Boolean | True from the possession where the game goes out of reach to its end: a lead of 25 or more with 10:00 or less left in regulation, 20 with 5:00, or 15 with 2:00 or in overtime, and at most 3 of the 10 starters on the floor. |
| `change_clock` | Float64 | Seconds left in the period at the change of possession (the previous possession's last event; a period's first possession uses its own first event), the moment seconds_to_first_shot counts from. Set on every possession. |
| `first_shot_clock` | Float64 | Seconds left in the period at the possession's first field-goal attempt (change_clock minus seconds_to_first_shot); null when it has no field-goal attempt. |
| `two_for_one` | String | The 2-for-1 choice, null outside the window, a change_clock above 33 and up to 46 seconds. went when the first shot leaves at least 27 seconds, held when not and the possession ends with 24 or fewer left (the opponent can hold for the last shot), other otherwise (an early turnover or foul trip, or an end between 24 and 27). |
| `extra_possession` | Boolean | In the two_for_one window, whether the offense has the ball again after the defense has had it, in the same period, on a possession whose change clock is above 0 (a last-second heave counts; keeping the ball does not); null outside it. |
| `sequence_points` | Int64 | In the two_for_one window, the offense's points on this possession and its later ones in the period; null outside it. |
| `sequence_points_allowed` | Int64 | In the two_for_one window, the defense's points on its possessions after this one in the period; null outside it. |
| `sequence_net` | Int64 | sequence_points minus sequence_points_allowed; null outside the window. |
| `margin_at_change` | Int64 | The offense's score minus the defense's at the change of possession, from the play-by-play running score. Set on every possession, except null for a game whose home side the score cannot tell. |

```python
load_nbagl_stats_possessions(seasons=2025)
```

## load_nbagl_stats_lineups

Release: [nbagl_stats_lineups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nbagl_stats_lineups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nbagl_stats_lineups/nbagl_lineups_{season + 1}.parquet`

:::caution[Coverage]
The ten players on the floor for each row of load_nbagl_stats_pbp, joined on (game_id, order_index).
:::

### Returns {#load_nbagl_stats_lineups-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | String | NBA Stats game id, ten characters starting with 20 (the G League). |
| `action_number` | Int64 | The league's own number of the action; it repeats on paired events, so join on order_index. |
| `order_index` | Int64 | The row's event order within the game. One row per row of load_nbagl_stats_pbp, joined on (game_id, order_index). |
| `period` | Int64 | Period of the game (1 to 4; 5 and up are overtimes). |
| `home_player_1` | Int64 | NBA Stats player id of the home on-court player 1 of 5 for the row. |
| `home_player_2` | Int64 | NBA Stats player id of the home on-court player 2 of 5 for the row. |
| `home_player_3` | Int64 | NBA Stats player id of the home on-court player 3 of 5 for the row. |
| `home_player_4` | Int64 | NBA Stats player id of the home on-court player 4 of 5 for the row. |
| `home_player_5` | Int64 | NBA Stats player id of the home on-court player 5 of 5 for the row. |
| `away_player_1` | Int64 | NBA Stats player id of the away on-court player 1 of 5 for the row. |
| `away_player_2` | Int64 | NBA Stats player id of the away on-court player 2 of 5 for the row. |
| `away_player_3` | Int64 | NBA Stats player id of the away on-court player 3 of 5 for the row. |
| `away_player_4` | Int64 | NBA Stats player id of the away on-court player 4 of 5 for the row. |
| `away_player_5` | Int64 | NBA Stats player id of the away on-court player 5 of 5 for the row. |
| `season` | Int64 | Season END year: 2026 is the 2025-26 season. |

```python
load_nbagl_stats_lineups(seasons=2025)
```

## load_nbagl_stats_transactions

Release: [nbagl_stats_transactions](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nbagl_stats_transactions) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nbagl_stats_transactions/nbagl_transactions_{season + 1}.parquet`

:::caution[Coverage]
The G League's own transaction log since August 3, 2021: assignments, call-ups and recalls, waivers, trades, two-way signings and drafts, one row per player moved. Most waivers have two rows, "Waived" and then "Waivers Cleared", both typed Waived/Buyout: count the ones whose transaction_description is "Waived". A season runs from July 1 to June 30. Files carry the season's END year, so seasons=2025 returns season 2026 (2025-26). Built daily, all year, by hoopR-nba-stats-data.
:::

### Returns {#load_nbagl_stats_transactions-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (Int64), keyed by its END year (2026 for 2025-26); it starts on July 1. |
| `transaction_date` | Date | Day the league dates the move (Date). |
| `transaction_id` | String | The league's id of the move, its kind and a number ("Trade 2021020"). Not unique: a trade is one id with a row per player. Five trades from 2024 to 2026 have the text "None" for an id. |
| `transaction_type` | String | Kind of move, as the league writes it: Acquired/Assigned, Waived/Buyout, Call-Up/Recall, Trade, Two-Way Signing or Drafted. |
| `transaction_description` | String | The league's text on the move. |
| `team_id` | Int64 | NBA Stats team id of the G League team of the move (Int64), on a trade the one that received the player. On call-ups, recalls and two-way signings the NBA team is other_team_id. Null on nearly all "Waivers Cleared" rows. |
| `team_slug` | String | That team's short name in the league's site addresses. |
| `other_team_id` | Int64 | Id of the other team, where the log names one (Int64): an NBA team on call-ups, recalls and two-way signings, a G League team on trades. |
| `player_id` | Int64 | NBA Stats player id (Int64). |
| `player_slug` | String | The player's name in the league's site addresses. |

```python
load_nbagl_stats_transactions(seasons=2025)
```

## load_nbagl_stats_referee_assignments

Release: [nbagl_stats_referee_assignments](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nbagl_stats_referee_assignments) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nbagl_stats_referee_assignments/nbagl_referee_assignments_{season + 1}.parquet`

:::caution[Coverage]
One row per official per G League game, the crew the league announced that day, from December 21, 2017 on. A few officials have no id at the source, and more have no jersey number. Files carry the season's END year, so seasons=2025 returns season 2026 (2025-26). Built by hoopR-nba-stats-data from official.nba.com.
:::

### Returns {#load_nbagl_stats_referee_assignments-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (Int64), keyed by its END year (2026 for 2025-26). |
| `season_type_id` | String | Season type code, the third digit of game_id (String): "2" regular season, "4" playoffs, "5" Showcase Cup, "6" the cup's final from 2025-26 on ("5" before). |
| `game_id` | String | G League game id (String, 10 characters, e.g. 2022500001). |
| `game_date` | Date | Date the game was played (Date, US Eastern). |
| `home_team_id` | Int64 | Home team's id at the league's stats site (Int64). |
| `away_team_id` | Int64 | Away team's id at the league's stats site (Int64). |
| `home_team_abbr` | String | Home team's three-letter code. |
| `away_team_abbr` | String | Away team's three-letter code. |
| `crew_position` | Int64 | Place in the league's crew list, 1 to 4. The first is the crew chief by custom and the fourth the alternate; the source does not name the roles. |
| `official_id` | Int64 | NBA Stats id of the official (Int64); null where the source gives none. |
| `official_name` | String | The official's full name. |
| `jersey_num` | String | The official's jersey number; null where the source gives none. |

```python
load_nbagl_stats_referee_assignments(seasons=2025)
```
