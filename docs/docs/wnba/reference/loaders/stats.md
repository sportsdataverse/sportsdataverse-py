---
title: "WNBA dataset loaders — Stats: coaches–shot"
sidebar_label: "Stats: coaches–shot"
sidebar_position: 4
description: "WNBA dataset loaders — Stats: coaches–shot — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# WNBA dataset loaders — Stats: coaches–shot

## load_wnba_stats_coaches

Release: [wnba_stats_coaches](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_coaches) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_stats_coaches/coaches_{season}.parquet`

:::caution[Coverage]
Published seasons: every season from the floor except 2019, which the release has no asset for; a request for one is skipped with a warning. Each file is the staff list stats.wnba.com gave when the season was captured. For a finished season that is usually after it ended, so the list can hold the next season's hires and leave out a coach replaced during the season: 2021 lists Becky Hammon at Las Vegas, who took over for 2022. Don't use it to say who coached a season's games; ``wnba_coach_seasons`` works that out.
:::

### Returns {#load_wnba_stats_coaches-returns}

| col_name | type | description |
|---|---|---|
| `team_id` | Int64 | Unique team identifier. |
| `season` | Int32 | Season as a 4-digit starting year (integer). A 'YYYY-YY' string is not accepted. |
| `coach_id` | Int64 | Unique identifier for coach. |
| `first_name` | String | Player's first name. |
| `last_name` | String | Player's last name. |
| `coach_name` | String | Full name of the staff member as the feed renders it, exactly first_name plus a space plus last_name on every published row. |
| `is_assistant` | Int64 | Numeric staff-role code rather than a boolean flag: 1 head coach, 2 assistant coach, 3 trainer, 9 associate head coach, mapping one-to-one onto coach_type. |
| `coach_type` | String | Job title of the staff member, one of Head Coach, Associate Head Coach, Assistant Coach or Trainer in the published data. |
| `sort_sequence` | Null | Ordering field passed through unchanged from the stats.wnba.com coaches result set; it arrives empty, so every published row is null. |
| `sub_sort_sequence` | Int64 | Secondary display-ordering rank that tracks coach_type exactly: 1 head coach, 2 associate head coach, 5 assistant coach, 7 trainer. |
| `season_type` | String | Season type (1=pre-season, 2=regular season, 3=postseason, 4=off-season for ESPN; or string label for WNBA Stats). |

```python
load_wnba_stats_coaches(seasons=2026)
```

## load_wnba_stats_draft

Release: [wnba_stats_draft](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_draft) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_stats_draft/draft_{season}.parquet`
### Returns {#load_wnba_stats_draft-returns}

| col_name | type | description |
|---|---|---|
| `person_id` | Int64 | Unique player identifier (V3 endpoints). |
| `player_name` | String | Player name. |
| `season` | Int32 | Season as a 4-digit starting year (integer). A 'YYYY-YY' string is not accepted. |
| `round_number` | Int64 | Numeric round. |
| `round_pick` | Int64 | Round pick. |
| `overall_pick` | Int64 | Overall pick. |
| `draft_type` | String | CONSTANT in the published asset: every row reads 'Draft', so it does not currently distinguish the main draft from any other selection event. |
| `team_id` | Int64 | Unique team identifier. |
| `team_city` | String | Team city or region (e.g. 'Las Vegas'). |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `organization` | String | Organization. |
| `organization_type` | String | Organization type. |
| `player_profile_flag` | Int64 | Player profile flag. |

```python
load_wnba_stats_draft(seasons=2025)
```

## load_wnba_stats_game_rosters

Release: [wnba_stats_game_rosters](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_game_rosters) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_stats_game_rosters/game_rosters_{season}.parquet`
### Returns {#load_wnba_stats_game_rosters-returns}

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `first_name` | String | Player's first name. |
| `last_name` | String | Player's last name. |
| `jersey_num` | String | Jersey number worn by the player. |
| `team_id` | Int64 | Unique team identifier. |
| `team_city` | String | Team city or region (e.g. 'Las Vegas'). |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `season` | Int32 | Season as a 4-digit starting year (integer). A 'YYYY-YY' string is not accepted. |
| `game_id` | String | Unique game identifier. |

```python
load_wnba_stats_game_rosters(seasons=2026)
```

## load_wnba_stats_metric_curves

Release: [wnba_stats_metric_curves](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_metric_curves) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_stats_metric_curves/metric_curves_{season}.parquet`

:::caution[Coverage]
One row per (entity, metric, shot-distance bucket): the fg_pct_by_shot_distance curve, at league, team and player level, that sportsdataverse.analytics.metric_curves.metric_curves builds from the WNBA Stats shots. entity_id and team_id are the WNBA Stats team / person ids, cast to Int64: a player row's entity_id joins person_id in load_wnba_stats_shots and player_id in load_wnba_stats_rosters, and team_id joins their team_id.
:::

### Returns {#load_wnba_stats_metric_curves-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season the curve covers, the ENDING year as the nba_stats assets key it (1997 = 1996-97); WNBA rows carry the calendar year. |
| `entity_type` | String | Aggregation level of the row: "league" (every shot), "team" or "player". |
| `entity_id` | Int64 | Id of the entity the row describes, Int64 - the stats team_id on team rows and the person_id on player rows; null on league rows. |
| `entity_name` | String | Display name of the player or team as the stats shots carry it; null on league rows. |
| `team_id` | Int64 | On player rows, the stats team_id of most of the player's shots that season (Int64); null on league and team rows. |
| `id_source` | String | Id system of entity_id / team_id, 'nba_stats' (NBA) or 'wnba_stats' (WNBA). |
| `metric` | String | Curve name; every row is 'fg_pct_by_shot_distance'. |
| `down` | Int64 | Not used for shots (a football axis of the shared schema); always null. |
| `x_lo` | Float64 | Inclusive lower edge of the shot-distance bucket, in feet (edges fixed in metric_curves.BUCKET_EDGES). |
| `x_hi` | Float64 | Exclusive upper edge of the shot-distance bucket, in feet; a shot at exactly x_hi belongs to the next bucket up. |
| `attempts` | Int64 | Field-goal attempts in the bucket; always positive, since an empty bucket has no row. |
| `successes` | Int64 | Made field goals in the bucket. |
| `rate` | Float64 | successes divided by attempts (field-goal percentage), computed exactly with no smoothing. |
| `epa_per_att` | Float64 | Not used for shots; always null. |

```python
load_wnba_stats_metric_curves(seasons=2025)
```

## load_wnba_stats_officials

Release: [wnba_stats_officials](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_officials) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_stats_officials/officials_{season}.parquet`
### Returns {#load_wnba_stats_officials-returns}

| col_name | type | description |
|---|---|---|
| `official_id` | Int64 | Unique official / referee identifier. |
| `first_name` | String | Player's first name. |
| `last_name` | String | Player's last name. |
| `jersey_num` | String | Jersey number worn by the player. |
| `season` | Int32 | Season as a 4-digit starting year (integer). A 'YYYY-YY' string is not accepted. |
| `game_id` | String | Unique game identifier. |

```python
load_wnba_stats_officials(seasons=2026)
```

## load_wnba_stats_pbp

Release: [wnba_stats_pbp](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_pbp) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_stats_pbp/wnba_play_by_play_{season}.parquet`
### Returns {#load_wnba_stats_pbp-returns}

| col_name | type | description |
|---|---|---|
| `order_index` | Int64 | Stable ordering index of the event within the game's stats.wnba.com play-by-play. |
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
| `location` | String | Filter results by game location. |
| `description` | String | Long-form description text. |
| `action_type` | String | Action type label (e.g. 'Made Shot', 'Substitution'). |
| `sub_type` | String | Action sub-type label. |
| `video_available` | Int64 | Video available. |
| `shot_value` | Int64 | Point value of the shot (2 or 3). |
| `action_id` | Int64 | Unique action identifier within a game (V3 PBP). |
| `game_id` | String | Unique game identifier. |
| `seconds_remaining` | Float64 | Seconds remaining in the period. |
| `event_type` | String | Event / play type code (V2 PBP). |
| `is_made_shot` | Boolean | True when the event is a made field goal. |
| `is_missed_shot` | Boolean | True when the event is a missed field goal. |
| `is_free_throw` | Boolean | True when the event is a free throw attempt. |
| `is_rebound` | Boolean | True when the event is a rebound (player or team). |
| `is_turnover` | Boolean | True when the event is a turnover. |
| `is_foul` | Boolean | True when the event is a foul. |
| `is_substitution` | Boolean | True when the event is a substitution. |
| `is_jump_ball` | Boolean | True when the event is a jump ball. |
| `is_timeout` | Boolean | True when the event is a timeout. |
| `is_period` | Boolean | True for period-start and period-end marker events. |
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
| `official_name` | String | Name of the official the description lists on the row, first initial and last name; null when none is named, which is every row of the 2026 file. |
| `assist_player_name` | String | On a made field goal, the assister's name from the description's (Miller 3 AST); null elsewhere and on an unassisted make. |
| `timeouts_remaining_full` | Int32 | On a timeout row, the team's full timeouts left from the description's (Full 6 Short 0) / (Reg.5 Short 0) (the 6 / 5); null elsewhere and when the description carries no counter. |
| `timeouts_remaining_short` | Int32 | On a timeout row, the team's short timeouts left from the description's (Full 6 Short 0) (the 0); null elsewhere and when the description carries no counter. |
| `jump_ball_recoverer_name` | String | On a jump-ball row, the player who gained the tip, from the description's Tip to X; null elsewhere and when none is named. |
| `possession_start_type` | String | How the row's possession began: period_start for a period's first possession; otherwise the last hand-over since the previous possession began: after_made_fg, after_made_ft (not a technical or flagrant free throw, after which the ball stays), after_live_ball_turnover, after_dead_ball_turnover, after_jump_ball, or after_def_rebound for a miss that a player rebounded; after_other_dead_ball when a team rebound won the miss (out of bounds, an inbound) or no hand-over came. A held ball that opens the possession on a team rebound, or with no hand-over, makes it after_jump_ball. Null on a row outside every possession (period rows and the opening jump ball). |
| `is_ato` | Boolean | True on every row of a possession that begins after a team timeout (not an official one) called between the hand-over and the possession's first field-goal attempt, free throw or turnover; False otherwise. Null on a row outside every possession (period rows and the opening jump ball). |
| `seconds_into_possession` | Float64 | Game-clock seconds since the possession began: since the hand-over, the start of the period for period_start, or the rebound or held ball when the possession's first row is one; never negative. Null on a row outside every possession (period rows and the opening jump ball). |
| `is_putback` | Boolean | True on an unassisted field-goal attempt whose previous attempt, rebound, free throw or timeout is a live (not dead-ball) offensive rebound in the same possession at most 3 seconds earlier; False otherwise. |
| `is_and_one` | Boolean | True on a made field goal with a foul by the other team at its clock whose team then shoots the next free throw alone and regular (1 of 1) within 5 seconds, or listed that lone free throw just before the make at the same clock; False when that free throw is a technical or flagrant one, and on other rows. |
| `ft_trip_id` | Int64 | On free-throw rows, the trip, numbered 1, 2, ... in the game by its first row: one team's free throws, each within 5 seconds of the last, split by kind and length, so a technical taken inside a trip is its own trip. Null off free throws. |
| `ft_trip_kind` | String | The trip's kind, on its free-throw rows: technical or flagrant (the free throw says so), and_one, away_from_play, shooting (the other team's foul at that clock is a shooting foul) or bonus (a classed non-shooting foul); null off free throws and when no foul tells the kind. |
| `is_end_period_heave` | Boolean | True on a field-goal attempt with 4 seconds or less left in the period that is typed a heave or comes from 40 feet or more; False on other attempts and off field goals; null on an attempt with no period clock. |
| `is_clutch` | Boolean | True in the last 5:00 of the fourth quarter (the second half in a WNBA season played in halves) or of an overtime, with the score within 5 points before the play; False otherwise. |
| `is_foul_to_give` | Boolean | True on a non-shooting defensive foul (personal, take, loose ball, blocking or inbound; never a transition take or clear-path foul) that leaves the fouling team short of the penalty, with 24 seconds or less left in the period; False otherwise. Null on a row with no clock. |
| `is_intentional_foul` | Boolean | True on a non-shooting defensive foul by the trailing team, down 1 to 10 points before the play, in the last 60 seconds of the fourth quarter (the second half in a WNBA season played in halves) or of an overtime: the foul to stop the clock, not a call by the officials. False otherwise. Null on a row with no clock. |
| `season` | Int64 | Season as a 4-digit starting year (integer). A 'YYYY-YY' string is not accepted. |

```python
load_wnba_stats_pbp(seasons=2025)
```

## load_wnba_stats_possessions

Release: [wnba_stats_possessions](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_possessions) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_stats_possessions/wnba_possessions_{season}.parquet`

:::caution[Coverage]
Read possessions from here, not from the wehoop-wnba-stats-data repository: the files committed there are older than this release.
:::

### Returns {#load_wnba_stats_possessions-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `possession_number` | Int64 | Possession number. |
| `offense_team_id` | Int64 | Unique identifier for offense team. |
| `defense_team_id` | Int64 | stats.wnba.com identifier of the defending team for the possession. |
| `start_order_index` | Int64 | order_index of the first event in the possession; joins to the wnba_stats_pbp table. |
| `end_order_index` | Int64 | order_index of the last event in the possession; joins to the wnba_stats_pbp table. |
| `start_seconds_remaining` | Float64 | Seconds remaining in the period when the possession began. |
| `end_seconds_remaining` | Float64 | Seconds remaining in the period when the possession ended. |
| `points` | Int64 | Points the offense scored in the possession (its score step), plus any score it made while on defense since its previous possession (a technical free throw, say), credited here with its shots. |
| `is_second_chance` | Boolean | True when the possession continued after an offensive rebound (contains a second-chance segment). |
| `number_in_period` | Int64 | Possession number within the period, resetting to 1 at each period start. |
| `possession_start_type` | String | How the possession began: OffDeadball, OffTimeout, OffMadeShot, OffMissedShot, or OffLiveBallTurnover. |
| `count_as_possession` | Boolean | False only for a possession starting with 2 seconds or less left in the period and no made basket before the period ends. |
| `fg2a` | Int64 | Two-point field goals attempted by the offense during the possession. |
| `fg2m` | Int64 | Two-point field goals made by the offense during the possession. |
| `fg3a` | Int64 | Three-point field goal attempts. |
| `fg3m` | Int64 | Three-point field goals made. |
| `fta` | Int64 | Free throw attempts. |
| `ftm` | Int64 | Free throws made. |
| `oreb` | Int64 | Offensive rebounds. |
| `dreb` | Int64 | Defensive rebounds. |
| `tov` | Int64 | Turnovers. |
| `off_player_1` | Int64 | stats.wnba.com identifier of offensive on-court player 1 of 5 for the possession (unordered slot). |
| `off_player_2` | Int64 | stats.wnba.com identifier of offensive on-court player 2 of 5 for the possession (unordered slot). |
| `off_player_3` | Int64 | stats.wnba.com identifier of offensive on-court player 3 of 5 for the possession (unordered slot). |
| `off_player_4` | Int64 | stats.wnba.com identifier of offensive on-court player 4 of 5 for the possession (unordered slot). |
| `off_player_5` | Int64 | stats.wnba.com identifier of offensive on-court player 5 of 5 for the possession (unordered slot). |
| `def_player_1` | Int64 | stats.wnba.com identifier of defensive on-court player 1 of 5 for the possession (unordered slot). |
| `def_player_2` | Int64 | stats.wnba.com identifier of defensive on-court player 2 of 5 for the possession (unordered slot). |
| `def_player_3` | Int64 | stats.wnba.com identifier of defensive on-court player 3 of 5 for the possession (unordered slot). |
| `def_player_4` | Int64 | stats.wnba.com identifier of defensive on-court player 4 of 5 for the possession (unordered slot). |
| `def_player_5` | Int64 | stats.wnba.com identifier of defensive on-court player 5 of 5 for the possession (unordered slot). |
| `season` | Int64 | Season as a 4-digit starting year (integer). A 'YYYY-YY' string is not accepted. |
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
load_wnba_stats_possessions(seasons=2025)
```

## load_wnba_stats_game_lineups

Release: [wnba_stats_game_lineups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_game_lineups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_stats_game_lineups/wnba_lineups_{season}.parquet`
### Returns {#load_wnba_stats_game_lineups-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `action_number` | Int64 | Sequential action number within a game (V3 PBP). |
| `order_index` | Int64 | The pbp row's own event order within the game (absent from releases built before the lineups carried it; null where the pbp had no usable row key). One row per pbp row; action_number repeats on paired events (block + miss, steal + turnover), so join the pbp on (game_id, order_index) when both releases come from the same build. |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `home_player_1` | Int64 | stats.wnba.com identifier of home on-court player 1 of 5 for the lineup stint. |
| `home_player_2` | Int64 | stats.wnba.com identifier of home on-court player 2 of 5 for the lineup stint. |
| `home_player_3` | Int64 | stats.wnba.com identifier of home on-court player 3 of 5 for the lineup stint. |
| `home_player_4` | Int64 | stats.wnba.com identifier of home on-court player 4 of 5 for the lineup stint. |
| `home_player_5` | Int64 | stats.wnba.com identifier of home on-court player 5 of 5 for the lineup stint. |
| `away_player_1` | Int64 | stats.wnba.com identifier of away on-court player 1 of 5 for the lineup stint. |
| `away_player_2` | Int64 | stats.wnba.com identifier of away on-court player 2 of 5 for the lineup stint. |
| `away_player_3` | Int64 | stats.wnba.com identifier of away on-court player 3 of 5 for the lineup stint. |
| `away_player_4` | Int64 | stats.wnba.com identifier of away on-court player 4 of 5 for the lineup stint. |
| `away_player_5` | Int64 | stats.wnba.com identifier of away on-court player 5 of 5 for the lineup stint. |
| `season` | Int64 | Season as a 4-digit starting year (integer). A 'YYYY-YY' string is not accepted. |

```python
load_wnba_stats_game_lineups(seasons=2025)
```

## load_wnba_stats_player_boxscores

Release: [wnba_stats_player_boxscores](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_player_boxscores) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_stats_player_boxscores/player_boxscores_{season}.parquet`
### Returns {#load_wnba_stats_player_boxscores-returns}

| col_name | type | description |
|---|---|---|
| `team_id` | Int64 | Unique team identifier. |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
| `team_tricode` | String | Three-letter team code (e.g. 'LAS' / 'NYL'). |
| `side` | String | Side label (e.g. 'home', 'away', or 'overUnder'). |
| `person_id` | Int64 | Unique player identifier (V3 endpoints). |
| `first_name` | String | Player's first name. |
| `family_name` | String | Player's family / last name. |
| `name_i` | String | Initialed name (e.g. 'A. Wilson'). |
| `player_slug` | String | URL-safe player identifier. |
| `position` | String | Listed roster position (G, F, C, etc.). |
| `comment` | String | Player status / inactive reason (e.g. 'DNP - Coach's Decision', 'Inactive'). |
| `jersey_num` | String | Jersey number worn by the player. |
| `minutes` | String | Minutes played, formatted MM:SS (V3 PT-duration parsed) or decimal minutes (V2). |
| `field_goals_made` | Int64 | Field goals made (2-pt + 3-pt). |
| `field_goals_attempted` | Int64 | Field goal attempts (2-pt + 3-pt). |
| `field_goals_percentage` | Float64 | Field goal percentage (0-1 decimal). |
| `three_pointers_made` | Int64 | Three-point field goals made. |
| `three_pointers_attempted` | Int64 | Three-point field goal attempts. |
| `three_pointers_percentage` | Float64 | Three-point field goal percentage (0-1 decimal). |
| `free_throws_made` | Int64 | Free throws made. |
| `free_throws_attempted` | Int64 | Free throw attempts. |
| `free_throws_percentage` | Float64 | Free throw percentage (0-1 decimal). |
| `rebounds_offensive` | Int64 | Offensive rebounds. |
| `rebounds_defensive` | Int64 | Defensive rebounds. |
| `rebounds_total` | Int64 | Total rebounds. |
| `assists` | Int64 | Total assists. |
| `steals` | Int64 | Total steals. |
| `blocks` | Int64 | Total blocks. |
| `turnovers` | Int64 | Total turnovers. |
| `fouls_personal` | Int64 | Personal fouls. |
| `points` | Int64 | Points scored. |
| `plus_minus_points` | Float64 | Plus/minus point differential while on court. |
| `game_id` | String | Unique game identifier. |
| `season` | Int32 | Season as a 4-digit starting year (integer). A 'YYYY-YY' string is not accepted. |

```python
load_wnba_stats_player_boxscores(seasons=2026)
```

## load_wnba_stats_player_game_logs

Release: [wnba_stats_player_game_logs](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_player_game_logs) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_stats_player_game_logs/player_game_logs_{season}.parquet`
### Returns {#load_wnba_stats_player_game_logs-returns}

| col_name | type | description |
|---|---|---|
| `season_id` | String | Unique season identifier. |
| `team_id` | Int64 | Unique team identifier. |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
| `game_id` | String | Unique game identifier. |
| `game_date` | String | Game date (YYYY-MM-DD). |
| `matchup` | String | Matchup. |
| `wl` | String | Wl. |
| `min` | Int64 | Minutes played. |
| `fgm` | Int64 | Field goals made. |
| `fga` | Int64 | Field goals attempted. |
| `fg_pct` | Float64 | Field-goal percentage. |
| `fg3m` | Int64 | Three-point field goals made. |
| `fg3a` | Int64 | Three-point field goals attempted. |
| `fg3_pct` | Float64 | Three-point percentage. |
| `ftm` | Int64 | Free throws made. |
| `fta` | Int64 | Free throws attempted. |
| `ft_pct` | Float64 | Free-throw percentage. |
| `oreb` | Int64 | Offensive rebounds collected. |
| `dreb` | Int64 | Defensive rebounds collected. |
| `reb` | Int64 | Total rebounds collected. |
| `ast` | Int64 | Assists credited. |
| `stl` | Int64 | Steals recorded. |
| `blk` | Int64 | Total shots blocked. |
| `tov` | Int64 | Turnovers committed. |
| `pf` | Int64 | Personal fouls committed. |
| `pts` | Int64 | Total points scored. |
| `plus_minus` | Int64 | Plus-minus point differential. |
| `video_available` | Int64 | Video available. |
| `season` | Int32 | Season as a 4-digit starting year (integer). A 'YYYY-YY' string is not accepted. |
| `season_type` | String | Season type (1=pre-season, 2=regular season, 3=postseason, 4=off-season for ESPN; or string label for WNBA Stats). |
| `player_id` | Int64 | Unique player identifier. |
| `player_name` | String | Player name. |
| `fantasy_pts` | Float64 | Fantasy points. |
| `measure_type` | String | Stats API measure-type slice the row was pulled from (e.g. 'Base'). |

```python
load_wnba_stats_player_game_logs(seasons=2025)
```

## load_wnba_stats_rolling_windows

Release: [wnba_stats_rolling_windows](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_rolling_windows) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_stats_rolling_windows/rolling_windows_{season}.parquet`

:::caution[Coverage]
One row per (player, metric, window unit, window size): the rolling-window shooting form (fg_pct over field-goal attempts, fg3_pct over three-point attempts) that sportsdataverse.analytics.rolling_windows.rolling_windows builds from the WNBA Stats shots through the season's last game (as_of_date). entity_id and team_id are cast to Int64, the WNBA Stats person / team id dtype: entity_id joins person_id in load_wnba_stats_shots and player_id in load_wnba_stats_rosters.
:::

### Returns {#load_wnba_stats_rolling_windows-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season the rows describe, the ENDING year as the nba_stats assets key it (2026 = 2025-26); WNBA rows carry the calendar year. |
| `entity_type` | String | Aggregation level of the row; every published row is 'player'. |
| `entity_id` | Int64 | The player's stats person_id (Int64). |
| `entity_name` | String | The player's name on their latest shot through the season. |
| `team_id` | Int64 | Stats team_id (Int64) of the player's latest shot through the season, so a player traded mid-season carries the new team. |
| `metric` | String | Rate the window averages, 'fg_pct' (field-goal attempts) or 'fg3_pct' (three-point attempts). |
| `window_unit` | String | Event the window counts, 'fga' or 'fg3a'. |
| `window_n` | Int64 | Window size, in window_unit events. |
| `cur` | Float64 | Mean of the player's last window_n events through the season. |
| `prev` | Float64 | Mean of the window_n events immediately before cur's window; null unless a full window of earlier history exists. |
| `season_start` | Float64 | Mean of the window_n events immediately before the season started (form entering the season). |
| `career_baseline` | Float64 | Mean of every event before cur's window, earlier events in the same season included; null unless a full window of history precedes it. |
| `delta_prev` | Float64 | cur minus prev. |
| `delta_season` | Float64 | cur minus season_start. |
| `delta_career` | Float64 | cur minus career_baseline. |
| `delta_prev_rank` | Int64 | Rank of delta_prev among qualified rows of the same metric and window (1 = biggest riser, ties share the lowest rank); null unless qualified and prev exists. |
| `n` | Int64 | Events in cur's window; below window_n for a short career. |
| `qualified` | Boolean | True when n equals window_n (the window is full); filter on it before building a hottest-players list. |
| `last_event_date` | Date | Date of the player's latest event in the window. |
| `as_of_date` | Date | Date of the latest event in the season's shots, the cutoff every row is computed through. |
| `id_source` | String | Id system of entity_id / team_id, 'nba_stats' (NBA) or 'wnba_stats' (WNBA). |

```python
load_wnba_stats_rolling_windows(seasons=2025)
```

## load_wnba_stats_rosters

Release: [wnba_stats_rosters](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_rosters) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_stats_rosters/rosters_{season}.parquet`
### Returns {#load_wnba_stats_rosters-returns}

| col_name | type | description |
|---|---|---|
| `team_id` | Int64 | Unique team identifier. |
| `season` | Int32 | Season as a 4-digit starting year (integer). A 'YYYY-YY' string is not accepted. |
| `league_id` | String | League identifier ('10' = WNBA). |
| `player` | String | Player name. |
| `nickname` | String | Team or athlete nickname. |
| `player_slug` | String | URL-safe player identifier. |
| `num` | String | Jersey number worn by the player. |
| `position` | String | Listed roster position (G, F, C, etc.). |
| `height` | String | Player height (string e.g. '6-2' or inches). |
| `weight` | String | Player weight in pounds. |
| `birth_date` | String | Date of birth (YYYY-MM-DD). |
| `age` | Float64 | Player age (in years). |
| `exp` | String | Years of WNBA playing experience entering the season ('R' = rookie). |
| `school` | String | Player's school / college (when distinct from 'college'). |
| `player_id` | Int64 | Unique player identifier. |
| `how_acquired` | String | How the team acquired the player (draft, trade, free agency). |
| `supplemental_status` | Int64 | Numeric supplemental roster-status code from the stats.wnba.com roster feed. |
| `season_type` | String | Season type (1=pre-season, 2=regular season, 3=postseason, 4=off-season for ESPN; or string label for WNBA Stats). |

```python
load_wnba_stats_rosters(seasons=2026)
```

## load_wnba_stats_schedules

Release: [wnba_stats_schedules](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_schedules) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_stats_schedules/wnba_schedule_{season}.parquet`
### Returns {#load_wnba_stats_schedules-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `season` | Int64 | Season as a 4-digit starting year (integer). A 'YYYY-YY' string is not accepted. |
| `season_type` | String | Season type (1=pre-season, 2=regular season, 3=postseason, 4=off-season for ESPN; or string label for WNBA Stats). |
| `game_date` | String | Game date (YYYY-MM-DD). |
| `matchup` | String | Matchup. |
| `home_team_id` | Int64 | Unique identifier for the home team. |
| `home_team_abbreviation` | String | Three-letter abbreviation of the home team (e.g., "WAS"). |
| `home_team_name` | String | Home team name. |
| `home_pts` | Int64 | Final points scored by the home team. |
| `home_wl` | String | Result for the home team ('W' or 'L'); null before the game is final. |
| `away_team_id` | Int64 | Unique identifier for the away team. |
| `away_team_abbreviation` | String | Three-letter abbreviation of the away team (e.g., "ATL"). |
| `away_team_name` | String | Away team name. |
| `away_pts` | Int64 | Final points scored by the away team. |
| `away_wl` | String | Result for the away team ('W' or 'L'); null before the game is final. |

```python
load_wnba_stats_schedules(seasons=2025)
```

## load_wnba_stats_shots

Release: [wnba_stats_shots](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_shots) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_stats_shots/shots_{season}.parquet`

:::caution[Coverage]
Through 2010 the feed files a shot whose location was not recorded at x_legacy = y_legacy = 0 with shot_distance 0 (19 to 30% of a season's shots; none in the seasons just after). By sub_type 95 to 99.8% of a season's were at the rim; the others are jumpers, hooks, threes and a few untyped shots with no known spot. add_shot_zones and the shot-zone profiles handle both; a model on distance should drop them.
:::

### Returns {#load_wnba_stats_shots-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `season` | Int32 | Season as a 4-digit starting year (integer). A 'YYYY-YY' string is not accepted. |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `clock` | String | Game clock value. |
| `team_id` | Int64 | Unique team identifier. |
| `team_tricode` | String | Three-letter team code (e.g. 'LAS' / 'NYL'). |
| `person_id` | Int64 | Unique player identifier (V3 endpoints). |
| `player_name` | String | Player name. |
| `action_type` | String | Action type label (e.g. 'Made Shot', 'Substitution'). |
| `sub_type` | String | Action sub-type label. |
| `shot_result` | String | Shot result ('Made' / 'Missed'). |
| `shot_value` | Int64 | Point value of the shot (2 or 3). |
| `shot_distance` | Int64 | Shot distance from the basket, in feet. |
| `x_legacy` | Int64 | V2-format X coordinate (preserved for V3-to-V2 compatibility). |
| `y_legacy` | Int64 | V2-format Y coordinate (preserved for V3-to-V2 compatibility). |
| `description` | String | Long-form description text. |
| `score_home` | String | Score home. |
| `score_away` | String | Score away. |

```python
load_wnba_stats_shots(seasons=2026)
```

### See Also {#load_wnba_stats_shots-see-also}

- [sdvplot](https://sdvplot.sportsdataverse.org/) — court_coords() converts x_legacy / y_legacy to the court surface("wnba") draws

## load_wnba_stats_team_boxscores

Release: [wnba_stats_team_boxscores](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_team_boxscores) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_stats_team_boxscores/team_boxscores_{season}.parquet`
### Returns {#load_wnba_stats_team_boxscores-returns}

| col_name | type | description |
|---|---|---|
| `team_id` | Int64 | Unique team identifier. |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
| `team_tricode` | String | Three-letter team code (e.g. 'LAS' / 'NYL'). |
| `side` | String | Side label (e.g. 'home', 'away', or 'overUnder'). |
| `minutes` | String | Minutes played, formatted MM:SS (V3 PT-duration parsed) or decimal minutes (V2). |
| `field_goals_made` | Int64 | Field goals made (2-pt + 3-pt). |
| `field_goals_attempted` | Int64 | Field goal attempts (2-pt + 3-pt). |
| `field_goals_percentage` | Float64 | Field goal percentage (0-1 decimal). |
| `three_pointers_made` | Int64 | Three-point field goals made. |
| `three_pointers_attempted` | Int64 | Three-point field goal attempts. |
| `three_pointers_percentage` | Float64 | Three-point field goal percentage (0-1 decimal). |
| `free_throws_made` | Int64 | Free throws made. |
| `free_throws_attempted` | Int64 | Free throw attempts. |
| `free_throws_percentage` | Float64 | Free throw percentage (0-1 decimal). |
| `rebounds_offensive` | Int64 | Offensive rebounds. |
| `rebounds_defensive` | Int64 | Defensive rebounds. |
| `rebounds_total` | Int64 | Total rebounds. |
| `assists` | Int64 | Total assists. |
| `steals` | Int64 | Total steals. |
| `blocks` | Int64 | Total blocks. |
| `turnovers` | Int64 | Total turnovers. |
| `fouls_personal` | Int64 | Personal fouls. |
| `points` | Int64 | Points scored. |
| `plus_minus_points` | Float64 | Plus/minus point differential while on court. |
| `game_id` | String | Unique game identifier. |
| `season` | Int32 | Season as a 4-digit starting year (integer). A 'YYYY-YY' string is not accepted. |

```python
load_wnba_stats_team_boxscores(seasons=2026)
```

## load_wnba_stats_shot_quality

Release: [wnba_stats_shot_quality](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_shot_quality) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_stats_shot_quality/shot_quality_{season}.parquet`

:::caution[Coverage]
One row per qualified shooter per season type from stats.wnba.com's shotqualityleaders endpoint (LeagueID 10, the WNBA twin of nba.com's shot difficulty page), built by wehoop-wnba-stats-data; columns and slugs match load_nba_stats_shot_quality. Published for seasons 2025-2026 (calendar-year seasons; earlier seasons answer HTTP 500), regular season and playoffs; a season with no asset is skipped. Unlike the NBA table, avg_rotation_degrees is filled (regular season) and fg2m_rank is unreliable; the tracking averages have no published unit and may change scale between seasons. Ids are returned as published (no casts).
:::

### Returns {#load_wnba_stats_shot_quality-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season as its calendar year (2026 = the 2026 WNBA season), equal to the loader's seasons argument and the asset filename (Int64). |
| `season_type` | String | Season type of the capture as the raw store's slug: regular-season or playoffs. |
| `player_id` | Int64 | stats.wnba.com person id of the shooter (Int64); joins player_id / person_id in the other wnba_stats_* loaders. |
| `first_name` | String | Player's first name, as the wnba.com feed spells it. |
| `last_name` | String | Player's last name, as the wnba.com feed spells it. |
| `player_name` | String | Player's display name; first_name + " " + last_name on every row. |
| `jersey_num` | String | Player's jersey number as text. |
| `position` | String | Player's listed position ("G", "F-C"). |
| `team_id` | Int64 | stats.wnba.com team id of the player's team (Int64, e.g. 1611661313 = New York Liberty). |
| `team_city` | String | City or region of the player's team. |
| `team_name` | String | Nickname of the player's team. |
| `team_abbreviation` | String | Three-letter abbreviation of the player's team ("NYL"). |
| `avg_shot_quality` | Float64 | Mean shot quality (wnba.com's modeled make probability of each shot, 0-1) over the player's field-goal attempts: the expected FG%. |
| `avg_made_shot_quality` | Float64 | Mean shot quality (wnba.com's modeled make probability, 0-1) of the player's made field goals. |
| `avg_missed_shot_quality` | Float64 | Mean shot quality (wnba.com's modeled make probability, 0-1) of the player's missed field goals. |
| `min_shot_quality_on_make` | Float64 | Lowest shot quality (modeled make probability, 0-1) among the player's made field goals: the hardest make. |
| `avg_shot_quality_2pt` | Float64 | Mean shot quality (modeled make probability, 0-1) of the player's two-point attempts. |
| `avg_made_shot_quality_2pt` | Float64 | Mean shot quality (modeled make probability, 0-1) of the player's made two-point field goals. |
| `avg_missed_shot_quality_2pt` | Float64 | Mean shot quality (modeled make probability, 0-1) of the player's missed two-point field goals. |
| `avg_shot_quality_3pt` | Float64 | Mean shot quality (modeled make probability, 0-1) of the player's three-point attempts. 0 for a player with no three-point attempts. |
| `avg_made_shot_quality_3pt` | Float64 | Mean shot quality (modeled make probability, 0-1) of the player's made three-point field goals. |
| `avg_missed_shot_quality_3pt` | Float64 | Mean shot quality (modeled make probability, 0-1) of the player's missed three-point field goals. |
| `fg2m` | Int64 | Two-point field goals made in the season type. |
| `fg2m_rank` | Int64 | Meant as the rank of fg2m (1 = the most), but wnba.com fills it with the fg2a rank (equal to fg2a_rank) on every 2025 row (per the producer docs) and every 2026 regular-season row; only the 2026 playoff rows rank fg2m. Rank fg2m yourself. |
| `fg2a` | Int64 | Two-point field goals attempted in the season type. |
| `fg2a_rank` | Int64 | Rank of fg2a among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `fg3m` | Int64 | Three-point field goals made in the season type. |
| `fg3m_rank` | Int64 | Rank of fg3m among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `fg3a` | Int64 | Three-point field goals attempted in the season type (0 for a few players). |
| `fg3a_rank` | Int64 | Rank of fg3a among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `fgm` | Int64 | Field goals made in the season type (fg2m + fg3m). |
| `fgm_rank` | Int64 | Rank of fgm among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `fga` | Int64 | Field goals attempted in the season type (fg2a + fg3a); the endpoint lists only players above a server-side volume bar (the 2026 playoff rows go as low as 7). |
| `fga_rank` | Int64 | Rank of fga among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `fg_pct` | Float64 | Field-goal percentage, fgm / fga, as a decimal (0-1). |
| `fg_pct_above_expected` | Float64 | fg_pct minus avg_shot_quality (to within 0.001): positive = the player made more than the shots' difficulty predicts. |
| `fg3_pct` | Float64 | Three-point percentage, fg3m / fg3a, as a decimal (0-1); 0 when fg3a is 0. |
| `fg3_pct_above_expected` | Float64 | fg3_pct minus avg_shot_quality_3pt (to within 0.001): three-point shooting above the threes' expected rate. |
| `avg_defensive_hand_height` | Float64 | wnba.com's AVGDEFENSIVEHANDHEIGHT, passed through: mean height of the closest defender's hand at the player's shots; unit not published (35.6-83.0 in 2026, well below the NBA table's range; sdv-py's endpoint docs saw WNBA values near 6.5 in an earlier capture, so check the scale per season). |
| `avg_defender_ball_distance` | Float64 | wnba.com's AVGDEFENDERBALLDISTANCE, passed through: mean distance from the closest defender to the ball at the player's shots; unit not published (22.6-59.1 in 2026; sdv-py's endpoint docs saw WNBA values near 3 in an earlier capture). |
| `avg_shooter_speed` | Float64 | wnba.com's AVGSHOOTERSPEED, passed through: the shooter's mean speed at the shot; unit not published (2.1-9.1 in 2026). |
| `avg_rotation_degrees` | Float64 | Mean shooter body rotation at the shot, in degrees (-7.5 to 57.7 on the 2026 regular-season rows); 0.0 on every 2026 playoff row, where avg_rotation_degrees_rank is 1 for everyone. |
| `avg_defender_pressure_score` | Float64 | Mean defender pressure score on the player's attempts, wnba.com's own composite (unpublished formula; 0.76-0.90 in 2026). |
| `avg_shot_quality_rank` | Int64 | Rank of avg_shot_quality among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `avg_made_shot_quality_rank` | Int64 | Rank of avg_made_shot_quality among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `avg_missed_shot_quality_rank` | Int64 | Rank of avg_missed_shot_quality among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `min_shot_quality_on_make_rank` | Int64 | Rank of min_shot_quality_on_make among the season type's rows (1 = the lowest value; tied values share a rank), as nba.com ranks it. |
| `avg_shot_quality_2pt_rank` | Int64 | Rank of avg_shot_quality_2pt among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `avg_made_shot_quality_2pt_rank` | Int64 | Rank of avg_made_shot_quality_2pt among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `avg_missed_shot_quality_2pt_rank` | Int64 | Rank of avg_missed_shot_quality_2pt among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `avg_shot_quality_3pt_rank` | Int64 | Rank of avg_shot_quality_3pt among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `avg_made_shot_quality_3pt_rank` | Int64 | Rank of avg_made_shot_quality_3pt among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `avg_missed_shot_quality_3pt_rank` | Int64 | Rank of avg_missed_shot_quality_3pt among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `fg_pct_rank` | Int64 | Rank of fg_pct among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `fg_pct_above_expected_rank` | Int64 | Rank of fg_pct_above_expected among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `fg3_pct_rank` | Int64 | Rank of fg3_pct among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `fg3_pct_above_expected_rank` | Int64 | Rank of fg3_pct_above_expected among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `avg_defensive_hand_height_rank` | Int64 | Rank of avg_defensive_hand_height among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `avg_defender_ball_distance_rank` | Int64 | Rank of avg_defender_ball_distance among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `avg_shooter_speed_rank` | Int64 | Rank of avg_shooter_speed among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `avg_rotation_degrees_rank` | Int64 | Rank of avg_rotation_degrees among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. 1 on every 2026 playoff row (all 0.0 there). |
| `avg_defender_pressure_score_rank` | Int64 | Rank of avg_defender_pressure_score among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |

```python
load_wnba_stats_shot_quality(seasons=2026)
```
