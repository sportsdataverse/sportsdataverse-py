---
title: "NBA dataset loaders — Stats: pbp–standings"
sidebar_label: "Stats: pbp–standings"
sidebar_position: 7
description: "NBA dataset loaders — Stats: pbp–standings — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NBA dataset loaders — Stats: pbp–standings

## load_nba_stats_pbp_v3

Release: [nba_stats_pbp](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_pbp) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_pbp/nba_play_by_play_{season + 1}.parquet`
### Returns {#load_nba_stats_pbp_v3-returns}

| col_name | type | description |
|---|---|---|
| `order_index` | Int64 | Stable within-game ordering index for events after pbpstats-style reordering of the raw feed. |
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
| `season` | Int64 | Season year. |

```python
load_nba_stats_pbp_v3(seasons=2025)
```

## load_nba_stats_player_boxscores

Release: [nba_stats_player_boxscores](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_player_boxscores) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_player_boxscores/player_boxscores_{season + 1}.parquet`

:::caution[Coverage]
Regular season, playoffs, play-in and NBA Cup final only: no preseason or All-Star games.
:::

### Returns {#load_nba_stats_player_boxscores-returns}

| col_name | type | description |
|---|---|---|
| `team_id` | Int64 | Unique team identifier. |
| `team_city` | String | City/market of the team ("Indiana"); pair with `team_name` for the full club name. |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
| `team_tricode` | String | Three-letter team code (e.g. 'LAS' / 'NYL'). |
| `team_slug` | String | URL slug of the team ("pacers"). |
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
| `season` | Int32 | Season year. |
| `season_type_id` | String | Season-type digit: the 3rd character of game_id (and the leading digit of season_id). 1 = preseason, 2 = regular season, 3 = All-Star, 4 = playoffs, 5 = play-in, 6 = NBA Cup final, 9 = international. |

```python
load_nba_stats_player_boxscores(seasons=2025)
```

## load_nba_stats_player_game_logs

Release: [nba_stats_player_game_logs](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_player_game_logs) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_player_game_logs/player_game_logs_{season + 1}.parquet`
### Returns {#load_nba_stats_player_game_logs-returns}

| col_name | type | description |
|---|---|---|
| `season_id` | String | stats.nba.com composite season id: season-type digit + start year ('22023' = 2023-24 regular season). |
| `player_id` | Int64 | stats.nba.com person id of the player. |
| `player_name` | String | Player display name, e.g. 'LeBron James'. |
| `team_id` | Int64 | stats.nba.com id of the player's team. |
| `team_abbreviation` | String | Three-letter team abbreviation. |
| `team_name` | String | Team name as stats.nba.com ships it (nickname or full name, by season). |
| `game_id` | String | stats.nba.com game id (10-digit string, leading zeros kept). |
| `game_date` | String | Game date, 'YYYY-MM-DD'. |
| `matchup` | String | Matchup from the team's side: 'BOS vs. NYK' at home, 'BOS @ NYK' away. |
| `wl` | String | Game result for the player's team: 'W' or 'L'. |
| `min` | Int64 | Minutes played. |
| `fgm` | Int64 | Field goals made. |
| `fga` | Int64 | Field goals attempted. |
| `fg_pct` | Float64 | Field-goal percentage (0-1). |
| `fg3m` | Int64 | Three-point field goals made. |
| `fg3a` | Int64 | Three-point field goals attempted. |
| `fg3_pct` | Float64 | Three-point percentage (0-1). |
| `ftm` | Int64 | Free throws made. |
| `fta` | Int64 | Free throws attempted. |
| `ft_pct` | Float64 | Free-throw percentage (0-1). |
| `oreb` | Int64 | Offensive rebounds collected. |
| `dreb` | Int64 | Defensive rebounds collected. |
| `reb` | Int64 | Total rebounds collected. |
| `ast` | Int64 | Assists credited. |
| `stl` | Int64 | Steals recorded. |
| `blk` | Int64 | Total shots blocked. |
| `tov` | Int64 | Turnovers committed. |
| `pf` | Int64 | Personal fouls committed. |
| `pts` | Int64 | Total points scored. |
| `plus_minus` | Int64 | Team point differential while the player was on court. |
| `fantasy_pts` | Float64 | Fantasy points (stats.nba.com scoring). |
| `video_available` | Int64 | 1 when stats.nba.com has video for the game, else 0. |
| `season` | Int32 | Season as its 4-digit END year (2025 = 2024-25), the published asset's stamp. |
| `season_type` | String | Portion of the season: 'regular-season' or 'playoffs'. |

```python
load_nba_stats_player_game_logs(seasons=2025)
```

## load_nba_stats_team_game_logs

Release: [nba_stats_team_game_logs](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_team_game_logs) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_team_game_logs/team_game_logs_{season + 1}.parquet`
### Returns {#load_nba_stats_team_game_logs-returns}

| col_name | type | description |
|---|---|---|
| `season_id` | String | stats.nba.com composite season id: season-type digit + start year ('22023' = 2023-24 regular season). |
| `team_id` | Int64 | stats.nba.com team id. |
| `team_abbreviation` | String | Three-letter team abbreviation. |
| `team_name` | String | Team name as stats.nba.com ships it (nickname or full name, by season). |
| `game_id` | String | stats.nba.com game id (10-digit string, leading zeros kept). |
| `game_date` | String | Game date, 'YYYY-MM-DD'. |
| `matchup` | String | Matchup from the team's side: 'BOS vs. NYK' at home, 'BOS @ NYK' away. |
| `wl` | String | Game result for the team: 'W' or 'L'. |
| `min` | Int64 | Minutes played. |
| `fgm` | Int64 | Field goals made. |
| `fga` | Int64 | Field goals attempted. |
| `fg_pct` | Float64 | Field-goal percentage (0-1). |
| `fg3m` | Int64 | Three-point field goals made. |
| `fg3a` | Int64 | Three-point field goals attempted. |
| `fg3_pct` | Float64 | Three-point percentage (0-1). |
| `ftm` | Int64 | Free throws made. |
| `fta` | Int64 | Free throws attempted. |
| `ft_pct` | Float64 | Free-throw percentage (0-1). |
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
| `video_available` | Int64 | 1 when stats.nba.com has video for the game, else 0. |
| `season` | Int32 | Season as its 4-digit END year (2025 = 2024-25), the published asset's stamp. |
| `season_type` | String | Portion of the season: 'regular-season' or 'playoffs'. |

```python
load_nba_stats_team_game_logs(seasons=2025)
```

## load_nba_stats_player_season_stats

Release: [nba_stats_player_season_stats](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_player_season_stats) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_player_season_stats/player_season_stats_{season + 1}.parquet`
### Returns {#load_nba_stats_player_season_stats-returns}

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `player_name` | String | Player name. |
| `nickname` | String | Team or athlete nickname. |
| `team_id` | Int64 | Unique team identifier. |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `age` | Float64 | Player age (in years). |
| `gp` | Int64 | Games played. |
| `w` | Int64 | Wins. |
| `l` | Int64 | Losses. |
| `w_pct` | Float64 | Wins percentage (0-1 decimal). |
| `min` | Float64 | Minutes played. |
| `e_off_rating` | Float64 | Estimated offensive rating (NBA Stats estimated-metrics family) over the split. |
| `off_rating` | Float64 | Offensive rating (points scored per 100 possessions) over the split. |
| `sp_work_off_rating` | Float64 | Offensive rating carried in the stats API's SP_WORK column set (mirrors off_rating) over the split. |
| `e_def_rating` | Float64 | Estimated defensive rating (NBA Stats estimated-metrics family) over the split. |
| `def_rating` | Float64 | Defensive rating (points allowed per 100 possessions) over the split. |
| `sp_work_def_rating` | Float64 | Defensive rating carried in the stats API's SP_WORK column set (mirrors def_rating) over the split. |
| `e_net_rating` | Float64 | Estimated net rating (NBA Stats estimated-metrics family) over the split. |
| `net_rating` | Float64 | Net rating (off rating - def rating). |
| `sp_work_net_rating` | Float64 | Net rating carried in the stats API's SP_WORK column set (mirrors net_rating) over the split. |
| `ast_pct` | Float64 | Assist percentage. |
| `ast_to` | Float64 | Assist-to-turnover ratio over the split. |
| `ast_ratio` | Float64 | Assist ratio (assists per 100 possessions used) over the split. |
| `oreb_pct` | Float64 | Offensive rebound percentage over the split, as a decimal. |
| `dreb_pct` | Float64 | Defensive rebound percentage over the split, as a decimal. |
| `reb_pct` | Float64 | Total rebound percentage over the split, as a decimal. |
| `tm_tov_pct` | Float64 | Team turnover percentage (turnovers per 100 possessions) over the split, as a decimal. |
| `e_tov_pct` | Float64 | Estimated turnover percentage (NBA Stats estimated-metrics family) over the split, as a decimal. |
| `efg_pct` | Float64 | Effective field goal percentage over the split, as a decimal. |
| `ts_pct` | Float64 | True shooting percentage (0-1). |
| `usg_pct` | Float64 | Usage percentage (share of team plays used while on the floor) over the split, as a decimal. |
| `e_usg_pct` | Float64 | Estimated usage percentage (NBA Stats estimated-metrics family) over the split, as a decimal. |
| `e_pace` | Float64 | Estimated pace (NBA Stats estimated-metrics family) over the split. |
| `pace` | Float64 | Possessions per 48 minutes. |
| `pace_per40` | Float64 | Pace per40. |
| `sp_work_pace` | Float64 | Pace carried in the stats API's SP_WORK column set (mirrors pace) over the split. |
| `pie` | Float64 | Player Impact Estimate (0-1). |
| `poss` | Int64 | Poss. |
| `fgm` | Float64 | Field goals made. |
| `fga` | Float64 | Field goal attempts. |
| `fgm_pg` | Float64 | Field goals made per game over the split. |
| `fga_pg` | Float64 | Field goals attempted per game over the split. |
| `fg_pct` | Float64 | Field goal percentage (0-1). |
| `gp_rank` | Int64 | League rank of the row's games played for the season and split. |
| `w_rank` | Int64 | League rank of the row's wins for the season and split. |
| `l_rank` | Int64 | League rank of the row's losses for the season and split. |
| `w_pct_rank` | Int64 | League rank of the row's win percentage for the season and split. |
| `min_rank` | Int64 | League rank of the row's minutes played for the season and split. |
| `e_off_rating_rank` | Int64 | League rank of the row's estimated offensive rating (NBA Stats estimated-metrics family) for the season and split. |
| `off_rating_rank` | Int64 | League rank of the row's offensive rating (points scored per 100 possessions) for the season and split. |
| `sp_work_off_rating_rank` | Int64 | League rank of the row's offensive rating carried in the stats API's SP_WORK column set (mirrors off_rating) for the season and split. |
| `e_def_rating_rank` | Int64 | League rank of the row's estimated defensive rating (NBA Stats estimated-metrics family) for the season and split. |
| `def_rating_rank` | Int64 | League rank of the row's defensive rating (points allowed per 100 possessions) for the season and split. |
| `sp_work_def_rating_rank` | Int64 | League rank of the row's defensive rating carried in the stats API's SP_WORK column set (mirrors def_rating) for the season and split. |
| `e_net_rating_rank` | Int64 | League rank of the row's estimated net rating (NBA Stats estimated-metrics family) for the season and split. |
| `net_rating_rank` | Int64 | League rank of the row's net rating (offensive minus defensive rating) for the season and split. |
| `sp_work_net_rating_rank` | Int64 | League rank of the row's net rating carried in the stats API's SP_WORK column set (mirrors net_rating) for the season and split. |
| `ast_pct_rank` | Int64 | League rank of the row's assist percentage (share of teammate field goals assisted while on the floor) for the season and split. |
| `ast_to_rank` | Int64 | League rank of the row's assist-to-turnover ratio for the season and split. |
| `ast_ratio_rank` | Int64 | League rank of the row's assist ratio (assists per 100 possessions used) for the season and split. |
| `oreb_pct_rank` | Int64 | League rank of the row's offensive rebound percentage for the season and split. |
| `dreb_pct_rank` | Int64 | League rank of the row's defensive rebound percentage for the season and split. |
| `reb_pct_rank` | Int64 | League rank of the row's total rebound percentage for the season and split. |
| `tm_tov_pct_rank` | Int64 | League rank of the row's team turnover percentage (turnovers per 100 possessions) for the season and split. |
| `e_tov_pct_rank` | Int64 | League rank of the row's estimated turnover percentage (NBA Stats estimated-metrics family) for the season and split. |
| `efg_pct_rank` | Int64 | League rank of the row's effective field goal percentage for the season and split. |
| `ts_pct_rank` | Int64 | League rank of the row's true shooting percentage for the season and split. |
| `usg_pct_rank` | Int64 | League rank of the row's usage percentage (share of team plays used while on the floor) for the season and split. |
| `e_usg_pct_rank` | Int64 | League rank of the row's estimated usage percentage (NBA Stats estimated-metrics family) for the season and split. |
| `e_pace_rank` | Int64 | League rank of the row's estimated pace (NBA Stats estimated-metrics family) for the season and split. |
| `pace_rank` | Int64 | League rank of the row's pace (possessions per 48 minutes) for the season and split. |
| `sp_work_pace_rank` | Int64 | League rank of the row's pace carried in the stats API's SP_WORK column set (mirrors pace) for the season and split. |
| `pie_rank` | Int64 | League rank of the row's Player Impact Estimate (PIE, the NBA Stats catch-all impact metric) for the season and split. |
| `fgm_rank` | Int64 | League rank of the row's field goals made for the season and split. |
| `fga_rank` | Int64 | League rank of the row's field goals attempted for the season and split. |
| `fgm_pg_rank` | Int64 | League rank of the row's field goals made per game for the season and split. |
| `fga_pg_rank` | Int64 | League rank of the row's field goals attempted per game for the season and split. |
| `fg_pct_rank` | Int64 | League rank of the row's field goal percentage for the season and split. |
| `team_count` | Int64 | Number of distinct teams aggregated into the split row. |
| `season` | Int32 | Season year. |
| `season_type` | String | Season type (1=pre-season, 2=regular season, 3=postseason, 4=off-season for ESPN; or string label for WNBA Stats). |
| `measure_type` | String | NBA Stats measure type the row was pulled from (e.g. Base, Advanced, Misc, Scoring, Opponent, Usage, Defense). |
| `per_mode` | String | NBA Stats per-mode of the row values (e.g. Totals, PerGame, Per100Possessions). |
| `fg3m` | Float64 | Three-point field goals made. |
| `fg3a` | Float64 | Three-point field goal attempts. |
| `fg3_pct` | Float64 | Three-point field goal percentage (0-1). |
| `ftm` | Float64 | Free throws made. |
| `fta` | Float64 | Free throw attempts. |
| `ft_pct` | Float64 | Free throw percentage (0-1). |
| `oreb` | Float64 | Offensive rebounds. |
| `dreb` | Float64 | Defensive rebounds. |
| `reb` | Float64 | Rebounds per game. |
| `ast` | Float64 | Assists. |
| `tov` | Float64 | Turnovers. |
| `stl` | Float64 | Steals. |
| `blk` | Float64 | Blocks. |
| `blka` | Float64 | Shot attempts blocked by opponents (blocks against). |
| `pf` | Float64 | Personal fouls. |
| `pfd` | Float64 | Personal fouls drawn. |
| `pts` | Float64 | Points scored. |
| `plus_minus` | Float64 | Plus/minus point differential while on court. |
| `nba_fantasy_pts` | Float64 | Fantasy points under the NBA's fantasy scoring formula. |
| `dd2` | Int64 | Double-doubles recorded over the split. |
| `td3` | Int64 | Triple-doubles recorded over the split. |
| `wnba_fantasy_pts` | Float64 | Fantasy points under the WNBA's fantasy scoring formula. |
| `fp_high_score` | Float64 | A second fantasy point total for the row, not a single-game high. On the totals rows it equals points + rebounds + 2 * assists + 3 * steals + 3 * blocks, with no charge for turnovers; nba_fantasy_pts weighs rebounds at 1.2, assists at 1.5 and turnovers at -1. Filled on measure_type "base" rows only, from the 2026-27 file on. |
| `fg3m_rank` | Int64 | League rank of the row's three-point field goals made for the season and split. |
| `fg3a_rank` | Int64 | League rank of the row's three-point field goals attempted for the season and split. |
| `fg3_pct_rank` | Int64 | League rank of the row's three-point field goal percentage for the season and split. |
| `ftm_rank` | Int64 | League rank of the row's free throws made for the season and split. |
| `fta_rank` | Int64 | League rank of the row's free throws attempted for the season and split. |
| `ft_pct_rank` | Int64 | League rank of the row's free throw percentage for the season and split. |
| `oreb_rank` | Int64 | League rank of the row's offensive rebounds for the season and split. |
| `dreb_rank` | Int64 | League rank of the row's defensive rebounds for the season and split. |
| `reb_rank` | Int64 | League rank of the row's total rebounds for the season and split. |
| `ast_rank` | Int64 | League rank of the row's assists for the season and split. |
| `tov_rank` | Int64 | League rank of the row's turnovers for the season and split. |
| `stl_rank` | Int64 | League rank of the row's steals for the season and split. |
| `blk_rank` | Int64 | League rank of the row's blocked shots for the season and split. |
| `blka_rank` | Int64 | League rank of the row's shot attempts blocked by opponents (blocks against) for the season and split. |
| `pf_rank` | Int64 | League rank of the row's personal fouls committed for the season and split. |
| `pfd_rank` | Int64 | League rank of the row's personal fouls drawn for the season and split. |
| `pts_rank` | Int64 | League rank of the row's points scored for the season and split. |
| `plus_minus_rank` | Int64 | League rank of the row's plus-minus point differential while on the floor for the season and split. |
| `nba_fantasy_pts_rank` | Int64 | League rank of the row's NBA fantasy points (league scoring formula) for the season and split. |
| `dd2_rank` | Int64 | League rank of the row's double-doubles for the season and split. |
| `td3_rank` | Int64 | League rank of the row's triple-doubles for the season and split. |
| `wnba_fantasy_pts_rank` | Int64 | League rank of the row's WNBA fantasy points (league scoring formula) for the season and split. |
| `fp_high_score_rank` | Int64 | League rank of the row's fp_high_score; 1 is the highest. Filled on measure_type "base" rows only, from the 2026-27 file on. |
| `pct_dreb` | Float64 | Share of the team's defensive rebounds accounted for by the player while on the floor, as a decimal. |
| `pct_stl` | Float64 | Share of the team's steals accounted for by the player while on the floor, as a decimal. |
| `pct_blk` | Float64 | Share of the team's blocked shots accounted for by the player while on the floor, as a decimal. |
| `opp_pts_off_tov` | Float64 | Opponent points scored off opponent turnovers allowed over the split. |
| `opp_pts_2nd_chance` | Float64 | Opponent second-chance points allowed over the split. |
| `opp_pts_fb` | Float64 | Opponent fast-break points allowed over the split. |
| `opp_pts_paint` | Float64 | Opponent points in the paint allowed over the split. |
| `def_ws` | Float64 | Defensive win shares credited to the player (NBA Stats defense dashboard metric). |
| `def_ws_raw` | Float64 | Unscaled (raw) defensive win shares value carried alongside def_ws by the NBA Stats API. |
| `pct_dreb_rank` | Int64 | League rank of the row's share of the team's defensive rebounds accounted for by the player while on the floor for the season and split. |
| `pct_stl_rank` | Int64 | League rank of the row's share of the team's steals accounted for by the player while on the floor for the season and split. |
| `pct_blk_rank` | Int64 | League rank of the row's share of the team's blocked shots accounted for by the player while on the floor for the season and split. |
| `opp_pts_off_tov_rank` | Int64 | League rank of the row's opponent points scored off opponent turnovers for the season and split. |
| `opp_pts_2nd_chance_rank` | Int64 | League rank of the row's opponent second-chance points for the season and split. |
| `opp_pts_fb_rank` | Int64 | League rank of the row's opponent fast-break points for the season and split. |
| `opp_pts_paint_rank` | Int64 | League rank of the row's opponent points in the paint for the season and split. |
| `def_ws_rank` | Int64 | League rank of the row's defensive win shares (NBA Stats defense dashboard metric) for the season and split. |
| `pts_off_tov` | Float64 | Points scored off opponent turnovers over the split. |
| `pts_2nd_chance` | Float64 | Second-chance points over the split. |
| `pts_fb` | Float64 | Fast-break points over the split. |
| `pts_paint` | Float64 | Points in the paint over the split. |
| `pts_off_tov_rank` | Int64 | League rank of the row's points scored off opponent turnovers for the season and split. |
| `pts_2nd_chance_rank` | Int64 | League rank of the row's second-chance points for the season and split. |
| `pts_fb_rank` | Int64 | League rank of the row's fast-break points for the season and split. |
| `pts_paint_rank` | Int64 | League rank of the row's points in the paint for the season and split. |
| `pct_fga_2pt` | Float64 | Share of field goal attempts taken as two-pointers, as a decimal. |
| `pct_fga_3pt` | Float64 | Share of field goal attempts taken as three-pointers, as a decimal. |
| `pct_pts_2pt` | Float64 | Share of points scored on two-point field goals, as a decimal. |
| `pct_pts_2pt_mr` | Float64 | Share of points scored on mid-range two-pointers, as a decimal. |
| `pct_pts_3pt` | Float64 | Share of points scored on three-pointers, as a decimal. |
| `pct_pts_fb` | Float64 | Share of points scored on fast breaks, as a decimal. |
| `pct_pts_ft` | Float64 | Share of points scored at the free throw line, as a decimal. |
| `pct_pts_off_tov` | Float64 | Share of points scored off opponent turnovers, as a decimal. |
| `pct_pts_paint` | Float64 | Share of points scored in the paint, as a decimal. |
| `pct_ast_2pm` | Float64 | Percentage of made two-pointers that were assisted, as a decimal. |
| `pct_uast_2pm` | Float64 | Percentage of made two-pointers that were unassisted, as a decimal. |
| `pct_ast_3pm` | Float64 | Percentage of made three-pointers that were assisted, as a decimal. |
| `pct_uast_3pm` | Float64 | Percentage of made three-pointers that were unassisted, as a decimal. |
| `pct_ast_fgm` | Float64 | Percentage of made field goals that were assisted, as a decimal. |
| `pct_uast_fgm` | Float64 | Percentage of made field goals that were unassisted, as a decimal. |
| `pct_fga_2pt_rank` | Int64 | League rank of the row's share of field goal attempts taken as two-pointers for the season and split. |
| `pct_fga_3pt_rank` | Int64 | League rank of the row's share of field goal attempts taken as three-pointers for the season and split. |
| `pct_pts_2pt_rank` | Int64 | League rank of the row's share of points scored on two-point field goals for the season and split. |
| `pct_pts_2pt_mr_rank` | Int64 | League rank of the row's share of points scored on mid-range two-pointers for the season and split. |
| `pct_pts_3pt_rank` | Int64 | League rank of the row's share of points scored on three-pointers for the season and split. |
| `pct_pts_fb_rank` | Int64 | League rank of the row's share of points scored on fast breaks for the season and split. |
| `pct_pts_ft_rank` | Int64 | League rank of the row's share of points scored at the free throw line for the season and split. |
| `pct_pts_off_tov_rank` | Int64 | League rank of the row's share of points scored off opponent turnovers for the season and split. |
| `pct_pts_paint_rank` | Int64 | League rank of the row's share of points scored in the paint for the season and split. |
| `pct_ast_2pm_rank` | Int64 | League rank of the row's percentage of made two-pointers that were assisted for the season and split. |
| `pct_uast_2pm_rank` | Int64 | League rank of the row's percentage of made two-pointers that were unassisted for the season and split. |
| `pct_ast_3pm_rank` | Int64 | League rank of the row's percentage of made three-pointers that were assisted for the season and split. |
| `pct_uast_3pm_rank` | Int64 | League rank of the row's percentage of made three-pointers that were unassisted for the season and split. |
| `pct_ast_fgm_rank` | Int64 | League rank of the row's percentage of made field goals that were assisted for the season and split. |
| `pct_uast_fgm_rank` | Int64 | League rank of the row's percentage of made field goals that were unassisted for the season and split. |
| `pct_fgm` | Float64 | Share of the team's field goals made accounted for by the player while on the floor, as a decimal. |
| `pct_fga` | Float64 | Share of the team's field goals attempted accounted for by the player while on the floor, as a decimal. |
| `pct_fg3m` | Float64 | Share of the team's three-point field goals made accounted for by the player while on the floor, as a decimal. |
| `pct_fg3a` | Float64 | Share of the team's three-point field goals attempted accounted for by the player while on the floor, as a decimal. |
| `pct_ftm` | Float64 | Share of the team's free throws made accounted for by the player while on the floor, as a decimal. |
| `pct_fta` | Float64 | Share of the team's free throws attempted accounted for by the player while on the floor, as a decimal. |
| `pct_oreb` | Float64 | Share of the team's offensive rebounds accounted for by the player while on the floor, as a decimal. |
| `pct_reb` | Float64 | Share of the team's total rebounds accounted for by the player while on the floor, as a decimal. |
| `pct_ast` | Float64 | Share of the team's assists accounted for by the player while on the floor, as a decimal. |
| `pct_tov` | Float64 | Share of the team's turnovers accounted for by the player while on the floor, as a decimal. |
| `pct_blka` | Float64 | Share of the team's shot attempts blocked by opponents (blocks against) accounted for by the player while on the floor, as a decimal. |
| `pct_pf` | Float64 | Share of the team's personal fouls committed accounted for by the player while on the floor, as a decimal. |
| `pct_pfd` | Float64 | Share of the team's personal fouls drawn accounted for by the player while on the floor, as a decimal. |
| `pct_pts` | Float64 | Share of the team's points scored accounted for by the player while on the floor, as a decimal. |
| `pct_fgm_rank` | Int64 | League rank of the row's share of the team's field goals made accounted for by the player while on the floor for the season and split. |
| `pct_fga_rank` | Int64 | League rank of the row's share of the team's field goals attempted accounted for by the player while on the floor for the season and split. |
| `pct_fg3m_rank` | Int64 | League rank of the row's share of the team's three-point field goals made accounted for by the player while on the floor for the season and split. |
| `pct_fg3a_rank` | Int64 | League rank of the row's share of the team's three-point field goals attempted accounted for by the player while on the floor for the season and split. |
| `pct_ftm_rank` | Int64 | League rank of the row's share of the team's free throws made accounted for by the player while on the floor for the season and split. |
| `pct_fta_rank` | Int64 | League rank of the row's share of the team's free throws attempted accounted for by the player while on the floor for the season and split. |
| `pct_oreb_rank` | Int64 | League rank of the row's share of the team's offensive rebounds accounted for by the player while on the floor for the season and split. |
| `pct_reb_rank` | Int64 | League rank of the row's share of the team's total rebounds accounted for by the player while on the floor for the season and split. |
| `pct_ast_rank` | Int64 | League rank of the row's share of the team's assists accounted for by the player while on the floor for the season and split. |
| `pct_tov_rank` | Int64 | League rank of the row's share of the team's turnovers accounted for by the player while on the floor for the season and split. |
| `pct_blka_rank` | Int64 | League rank of the row's share of the team's shot attempts blocked by opponents (blocks against) accounted for by the player while on the floor for the season and split. |
| `pct_pf_rank` | Int64 | League rank of the row's share of the team's personal fouls committed accounted for by the player while on the floor for the season and split. |
| `pct_pfd_rank` | Int64 | League rank of the row's share of the team's personal fouls drawn accounted for by the player while on the floor for the season and split. |
| `pct_pts_rank` | Int64 | League rank of the row's share of the team's points scored accounted for by the player while on the floor for the season and split. |

```python
load_nba_stats_player_season_stats(seasons=2025)
```

## load_nba_stats_possessions_v3

Release: [nba_stats_possessions](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_possessions) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_possessions/nba_possessions_{season + 1}.parquet`
### Returns {#load_nba_stats_possessions_v3-returns}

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
| `points` | Int64 | Points the offense scored in the possession (its score step), plus any score it made while on defense since its previous possession (a technical free throw, say), credited here with its shots. |
| `is_second_chance` | Boolean | Whether the row is a second-chance continuation following an offensive rebound. |
| `number_in_period` | Int64 | Sequential possession number for the offense within the period. |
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
load_nba_stats_possessions_v3(seasons=2025)
```

## load_nba_stats_rolling_windows

Release: [nba_stats_rolling_windows](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_rolling_windows) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_rolling_windows/rolling_windows_{season + 1}.parquet`

:::caution[Coverage]
One row per (player, metric, window unit, window size): the rolling-window shooting form (fg_pct over field-goal attempts, fg3_pct over three-point attempts) that sportsdataverse.analytics.rolling_windows.rolling_windows builds from the NBA Stats shots through the season's last game (as_of_date). entity_id and team_id are cast to Int64, the NBA Stats person / team id dtype: entity_id joins person_id in load_nba_stats_shots and player_id in load_nba_stats_rosters.
:::

### Returns {#load_nba_stats_rolling_windows-returns}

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
load_nba_stats_rolling_windows(seasons=2025)
```

## load_nba_stats_rosters

Release: [nba_stats_rosters](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_rosters) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_rosters/rosters_{season + 1}.parquet`
### Returns {#load_nba_stats_rosters-returns}

| col_name | type | description |
|---|---|---|
| `team_id` | Int64 | Unique team identifier. |
| `season` | Int32 | Season year. |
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
| `exp` | String | Years of NBA playing experience entering the season ('R' = rookie). |
| `school` | String | Player school / pre-draft team. |
| `player_id` | Int64 | Unique player identifier. |
| `how_acquired` | String | How the team acquired the player (e.g. draft, trade, free agency). |
| `supplemental_status` | Int64 | Numeric supplemental roster-status code from the stats.nba.com roster feed. |
| `season_type` | String | Season type (1=pre-season, 2=regular season, 3=postseason, 4=off-season for ESPN; or string label for WNBA Stats). |

```python
load_nba_stats_rosters(seasons=2025)
```

## load_nba_stats_shots

Release: [nba_stats_shots](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_shots) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_shots/shots_{season + 1}.parquet`

:::caution[Coverage]
Through 2009-10 the feed files a shot whose location was not recorded at x_legacy = y_legacy = 0 with shot_distance 0 (22 to 36% of a season's shots; none in the seasons just after). By sub_type 97 to 99.8% of a season's were at the rim; the others are jumpers, hooks, threes and a few untyped shots with no known spot. add_shot_zones and the shot-zone profiles handle both; a model on distance should drop them.
:::

### Returns {#load_nba_stats_shots-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `season` | Int32 | Season year. |
| `season_type_id` | String | Season-type digit: the 3rd character of game_id (and the leading digit of season_id). 1 = preseason, 2 = regular season, 3 = All-Star, 4 = playoffs, 5 = play-in, 6 = NBA Cup final, 9 = international. |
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
load_nba_stats_shots(seasons=2025)
```

### See Also {#load_nba_stats_shots-see-also}

- [sdvplot](https://sdvplot.sportsdataverse.org/) — court_coords() converts x_legacy / y_legacy to the court surface("nba") draws

## load_nba_stats_standings

Release: [nba_stats_standings](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_standings) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_standings/standings_{season + 1}.parquet`
### Returns {#load_nba_stats_standings-returns}

| col_name | type | description |
|---|---|---|
| `league_id` | String | League identifier ('10' = WNBA). |
| `season_id` | String | Unique season identifier. |
| `team_id` | Int64 | Unique team identifier. |
| `team_city` | String | Team city or region (e.g. 'Las Vegas'). |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
| `team_slug` | String | URL-safe team identifier (e.g. 'lasvegas-aces' / 'aces'). |
| `conference` | String | Conference name. |
| `conference_record` | String | Conference win-loss record. |
| `playoff_rank` | Int64 | League/season rank for playoff. |
| `clinch_indicator` | String | Playoff clinch indicator (e.g. 'x' clinched playoff, 'e' eliminated). |
| `division` | String | Team division. |
| `division_record` | String | Win-loss record against division opponents. |
| `division_rank` | Int64 | Team's rank within its division. |
| `wins` | Int64 | Total wins. |
| `losses` | Int64 | Total losses. |
| `win_pct` | Float64 | Win percentage (0-1 decimal). |
| `league_rank` | Int64 | Team's rank in the overall league standings. |
| `record` | String | Overall win-loss record. |
| `home` | String | Home. |
| `road` | String | Road. |
| `l10` | String | Last-ten record. |
| `last10_home` | String | Win-loss record over the team's last 10 home games. |
| `last10_road` | String | Win-loss record over the team's last 10 road games. |
| `ot` | String | Ot. |
| `three_pts_or_less` | String | Win-loss record in games decided by three points or fewer. |
| `ten_pts_or_more` | String | Win-loss record in games decided by ten points or more. |
| `long_home_streak` | Int64 | Longest home streak of the season (positive counts wins, negative losses). |
| `str_long_home_streak` | String | Longest home streak of the season as display text (e.g. "W 5"). |
| `long_road_streak` | Int64 | Longest road streak of the season (positive counts wins, negative losses). |
| `str_long_road_streak` | String | Longest road streak of the season as display text (e.g. "W 5"). |
| `long_win_streak` | Int64 | Longest winning streak of the season, in games. |
| `long_loss_streak` | Int64 | Longest losing streak of the season, in games. |
| `current_home_streak` | Int64 | Current home streak (positive counts wins, negative losses). |
| `str_current_home_streak` | String | Current home streak as display text (e.g. "L 2"). |
| `current_road_streak` | Int64 | Current road streak (positive counts wins, negative losses). |
| `str_current_road_streak` | String | Current road streak as display text (e.g. "W 3"). |
| `current_streak` | Int64 | Current overall streak (positive counts wins, negative losses). |
| `str_current_streak` | String | Current overall streak as display text (e.g. "W 4"). |
| `conference_games_back` | Float64 | Games behind the conference leader. |
| `division_games_back` | Float64 | Games behind the division leader. |
| `clinched_conference_title` | Int64 | Flag (1/0) for whether the team has clinched the conference title. |
| `clinched_division_title` | Int64 | Flag (1/0) for whether the team has clinched its division. |
| `clinched_playoff_birth` | Int64 | Flag (1/0) for whether the team has clinched a playoff berth. |
| `clinched_play_in` | Int64 | Flag (1/0) for whether the team has clinched a play-in tournament spot. |
| `eliminated_conference` | Int64 | Flag (1/0) for whether the team is eliminated from conference contention. |
| `eliminated_division` | Int64 | Flag (1/0) for whether the team is eliminated from division contention. |
| `ahead_at_half` | String | Win-loss record when leading at halftime. |
| `behind_at_half` | String | Win-loss record when trailing at halftime. |
| `tied_at_half` | String | Win-loss record when tied at halftime. |
| `ahead_at_third` | String | Win-loss record when leading after three quarters. |
| `behind_at_third` | String | Win-loss record when trailing after three quarters. |
| `tied_at_third` | String | Win-loss record when tied after three quarters. |
| `score100_pts` | String | Win-loss record when scoring 100 or more points. |
| `opp_score100_pts` | String | Win-loss record when the opponent scores 100 or more points. |
| `opp_over500` | String | Win-loss record against teams with winning (over .500) records. |
| `lead_in_fgpct` | String | Win-loss record when posting the higher field goal percentage. |
| `lead_in_reb` | String | Win-loss record when out-rebounding the opponent. |
| `fewer_turnovers` | String | Win-loss record when committing fewer turnovers than the opponent. |
| `points_pg` | Float64 | Points pg. |
| `opp_points_pg` | Float64 | Opponent points pg. |
| `diff_points_pg` | Float64 | Diff points pg. |
| `vs_east` | String | Win-loss record against Eastern Conference opponents. |
| `vs_atlantic` | String | Win-loss record against Atlantic Division opponents. |
| `vs_central` | String | Win-loss record against Central Division opponents. |
| `vs_southeast` | String | Win-loss record against Southeast Division opponents. |
| `vs_west` | String | Win-loss record against Western Conference opponents. |
| `vs_northwest` | String | Win-loss record against Northwest Division opponents. |
| `vs_pacific` | String | Win-loss record against Pacific Division opponents. |
| `vs_southwest` | String | Win-loss record against Southwest Division opponents. |
| `jan` | String | Win-loss record in games played in January. |
| `feb` | String | Win-loss record in games played in February. |
| `mar` | String | Win-loss record in games played in March. |
| `apr` | String | Win-loss record in games played in April. |
| `may` | Null | Win-loss record in games played in May. |
| `jun` | Null | Win-loss record in games played in June. |
| `jul` | Null | Win-loss record in games played in July. |
| `aug` | Null | Win-loss record in games played in August. |
| `sep` | Null | Win-loss record in games played in September. |
| `oct` | String | Win-loss record in games played in October. |
| `nov` | String | Win-loss record in games played in November. |
| `dec` | String | Win-loss record in games played in December. |
| `score_80_plus` | String | Win-loss record when scoring 80 or more points. |
| `opp_score_80_plus` | String | Win-loss record when the opponent scores 80 or more points. |
| `score_below_80` | String | Win-loss record when scoring fewer than 80 points. |
| `opp_score_below_80` | String | Win-loss record when holding the opponent below 80 points. |
| `total_points` | Int64 | Total points scored by the team over the season to date. |
| `opp_total_points` | Int64 | Total points allowed by the team over the season to date. |
| `diff_total_points` | Int64 | Season point differential (points scored minus points allowed). |
| `league_games_back` | Float64 | Games behind the overall league leader. |
| `playoff_seeding` | Int64 | Team's current playoff seed. |
| `clinched_post_season` | Int64 | Flag (1/0) for whether the team has clinched any postseason berth. |
| `neutral` | String | Neutral. |
| `season` | Int32 | Season year. |
| `season_type` | String | Season type (1=pre-season, 2=regular season, 3=postseason, 4=off-season for ESPN; or string label for WNBA Stats). |

```python
load_nba_stats_standings(seasons=2025)
```
