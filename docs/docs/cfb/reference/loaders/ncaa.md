---
title: "CFB dataset loaders — NCAA (stats.ncaa.org)"
sidebar_label: "NCAA (stats.ncaa.org)"
sidebar_position: 6
description: "CFB dataset loaders — NCAA (stats.ncaa.org) — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# CFB dataset loaders — NCAA (stats.ncaa.org)

## load_ncaa_mfb_pbp

Release: [ncaa_mfb_pbp](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_mfb_pbp) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_mfb_pbp/ncaa_mfb_pbp_{season}.parquet`
### Returns {#load_ncaa_mfb_pbp-returns}

| col_name | type | description |
|---|---|---|
| `contest_id` | String | NCAA contest identifier for the game, as a numeric string (e.g., "5336664"). |
| `drive_number` | Int64 | Sequence number of the drive within the game, starting at 1 and counting both teams' possessions. |
| `play_number` | Int64 | Sequence number of the play within its drive, starting at 1. |
| `offense` | String | Name of the team in possession on the drive, such as Boise St. |
| `drive_result` | String | Short code for how the drive containing the play ended, such as TD, PUNT or DOWNS. |
| `drive_scored` | Boolean | Whether the possession containing this play ended in points for the offense. |
| `down` | Int64 | Down on which the play was run, from 1 to 4. |
| `distance` | Int64 | Yards to gain for a first down (or to the goal line in goal-to-go situations). |
| `yard_line` | String | Ball position at the snap, written as the abbreviation of the team whose side it is on plus the yard line, such as BSU42. |
| `yard_line_side` | String | Abbreviation of the team whose side of the field the ball is on at the snap, such as MSU. |
| `yard_line_number` | Int64 | Yard line at the snap (0-50); pairs with yard_line_side for absolute field position. |
| `play_type` | String | Play type as a lower-case label, such as `rush`, `pass`, `kickoff`, `punt`, `extra_point` or `drive_start`. |
| `clock` | String | Game clock display value at the play (`MM:SS`). |
| `yards_gained` | Int64 | Yards gained by the offense on the play, negative for a loss. |
| `formation` | String | Formation named in the play text: "Shotgun", "No Huddle" or "No Huddle-Shotgun". |
| `passer` | String | Name of the player who threw the pass on the play, usually in "Last,First" form (e.g., "Rourke,Kurtis"). |
| `rusher` | String | Name of the ball carrier on a rushing play, usually in "Last,First" form (e.g., "Joseph,Lexington"). |
| `receiver` | String | Name of the targeted or receiving player on a pass play, usually in "Last,First" form (e.g., "Sarratt,Elijah"). |
| `kicker` | String | Name of the player who kicked off, punted, or attempted the field goal/PAT on this play. |
| `punter` | String | Name of the player who punted on this play. |
| `returner` | String | Name of the player who fielded or returned the kickoff or punt on this play. |
| `run_direction` | String | Direction of the run: "left", "middle" or "right"; null when the play text omits it. |
| `qb_scramble` | Boolean | Whether the play was a quarterback scramble; null on plays where it does not apply. |
| `pass_complete` | Boolean | Whether a pass attempt on this play was completed. |
| `pass_depth` | String | Depth classification of a pass attempt (e.g. 'short', 'deep'), when the narrative reports it. |
| `pass_direction` | String | Side of the field the pass was thrown to (e.g. 'left', 'middle', 'right'), when the narrative reports it. |
| `tackler_1` | String | Name of the primary (first-listed) tackler on the play. |
| `tackler_2` | String | Name of the secondary (assisting) tackler on the play, when the narrative credits an assist. |
| `hurrier_1` | String | Name of the defender the text says hurried the quarterback ("QB hurried by Last,First"). It records a hurried throw, not every pressure. |
| `hurrier_2` | String | Name of the second hurrier, when the text names two ("QB hurried by A and B"); null otherwise. |
| `broken_up_by` | String | Name of the defender the text says broke up the pass ("broken up by Last,First"), as the page prints it. |
| `forced_by` | String | Name of the defender the text says forced the fumble ("forced by Last,First"), as the page prints it. |
| `fumble_recovered_by` | String | Name of the player the play text says recovered the last fumble, as the page prints it; TEAM or null when the text names only the team. |
| `fumble_recovery_team` | String | Name of the team that recovered the last fumble; null when there was no recovery, or when the text calls the team by a name that can't be matched to either side. |
| `holder` | String | Name of the holder on a kick try or field goal, from the text's "(H: Last,First, LS: ...)" note. |
| `long_snapper` | String | Name of the long snapper on a kick try or field goal, from the text's "(H: ..., LS: Last,First)" note. |
| `air_yards` | Int64 | Yards from the line of scrimmage to the spot of the catch, or to the spot an incomplete pass was thrown to; negative behind the line. Null when the play text names no spot, or writes it in the wrong team's code. |
| `pass_breakup` | Int8 | 1 when the play text says a defender broke up the pass ("broken up by"), else 0. Null in a game whose text never uses the newer wording. |
| `qb_hurry` | Int8 | 1 when the play text says the quarterback was hurried ("QB hurried by"), else 0. |
| `kickoff_onside` | Int8 | 1 when the kickoff was an onside kick, else 0. |
| `touchback` | Int8 | 1 when the play text calls a touchback, else 0. End-zone interceptions and fumbles count as well as kicks. |
| `muffed` | Int8 | 1 when the play text says a kick was muffed, else 0. |
| `muffed_player_name` | String | Name of the player the play text says muffed the kick; null on other plays. |
| `kick_blocked` | Int8 | 1 when the play text says a punt, field goal or try was blocked, else 0. |
| `kick_block_player_name` | String | Name of the player the play text credits with blocking the kick; null when none is named and on other plays. |
| `penalty_declined` | Int8 | 1 when the play text says a penalty was declined, else 0. |
| `penalty_offset` | Int8 | 1 when the play text says penalties offset, else 0. |
| `replay_or_challenge` | Int8 | 1 when the play text mentions a replay review or a coach's challenge, else 0. Null in a game whose text never uses the newer wording. |
| `replay_or_challenge_result` | String | Outcome of the review or challenge as the play text gives it, such as "upheld" or "reversed"; null on other plays. |
| `timeout_team` | String | Team the play text charges the timeout to, without its ranking; null on an official's timeout and on other plays. |
| `qb_spike` | Int8 | 1 when the quarterback spiked the ball to stop the clock, else 0. Null in a game whose text never uses the newer wording. |
| `targeting` | Int8 | 1 when the ruling on the play includes a targeting foul, else 0; a review that only checks for targeting does not count. |
| `lateral` | Int8 | 1 when the play text describes a lateral, else 0. |
| `kick_yards` | Int64 | Yards traveled on a kickoff. |
| `return_yards` | Int64 | Return yards on a kickoff or punt, parsed from the play text's "return N yards"; null on all other plays (interception and fumble returns are not captured) and on kicks with no return. |
| `punt_yards` | Int64 | Gross yards traveled on a punt, before any return. |
| `fg_distance` | Int64 | Distance in yards of a field goal attempt. |
| `fg_made` | Boolean | True when the play was a successful field goal. |
| `is_first_down` | Boolean | Whether the play resulted in a first down for the offense. |
| `is_touchdown` | Boolean | Whether the play resulted in a touchdown. |
| `is_safety` | Boolean | Whether the play resulted in a safety. |
| `is_fumble` | Boolean | Whether a fumble occurred on the play, regardless of which team recovered it. |
| `is_turnover` | Boolean | True when the play is a turnover; null on most other plays. |
| `turnover_type` | String | Kind of turnover: `interception`, `fumble` or `downs`; null when there was none. |
| `out_of_bounds` | Boolean | True when the play text mentions "out of bounds", false otherwise; null on non-play rows (drive starts, period markers, timeouts, coin tosses). |
| `no_play` | Boolean | Whether the play was negated (e.g. by a penalty on the preceding down) and is excluded from drive/stat totals. |
| `fair_catch` | Boolean | Whether the returner called a fair catch on a kickoff or punt. |
| `penalty_flag` | Boolean | True when a penalty was called on the play. |
| `penalty_team` | String | Abbreviation of the penalized team (e.g., "IND"); null when no penalty was recorded. |
| `penalty_type` | String | Name of the penalty called on the play (e.g., "False Start", "Personal Foul"); null when no penalty occurred. |
| `penalty_player` | String | Name of the player penalized on the play, when a penalty occurred. |
| `penalty_yards` | Int64 | Yards assessed for the penalty on the play; null when no penalty occurred. |
| `end_yard_line` | String | Ball position at the end of the play, written as the abbreviation of the team whose side it is on plus the yard line, such as BSU34. |
| `play_text` | String | Play description as written on stats.ncaa.org. |
| `espn_game_id` | String | ESPN game id matched to the NCAA contest; null when no match was found. |
| `season` | Int64 | Season, as the year it starts in. |

```python
load_ncaa_mfb_pbp(seasons=2024)
```

## load_ncaa_mfb_pbp_cfbfastr

Release: [ncaa_mfb_pbp_cfbfastr](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_mfb_pbp_cfbfastr) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_mfb_pbp_cfbfastr/ncaa_mfb_pbp_cfbfastr_{season}.parquet`
### Returns {#load_ncaa_mfb_pbp_cfbfastr-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | stats.ncaa.org contest id of the game, as an integer. The ESPN id is in `espn_game_id`. |
| `id_play` | Int64 | Unique play identifier, made of the `game_id` followed by the `game_play_number` padded to four digits. |
| `drive_id` | Int64 | Unique drive identifier, made of the `game_id` followed by the `drive_number` padded to two digits. |
| `game_play_number` | Int64 | Sequential play number within the game (excludes timeouts/end markers). |
| `half_play_number` | Int64 | Sequential play number within the half. |
| `drive_play_number` | Int64 | Sequential play number within the drive. |
| `drive_number` | Int64 | Sequential drive number within the game, counting both teams' drives. |
| `season` | Int64 | Season, as the year it starts in. |
| `year` | Int64 | Season, as the year it starts in. |
| `week` | Int64 | Game week of the season. |
| `period` | Int64 | Period (quarter) number. |
| `half` | Int64 | Half of the game: 1 or 2, and 3 for overtime. |
| `clock.minutes` | Int64 | Minutes remaining on the game clock at the start of the play (cfbfastR schema column). |
| `clock.seconds` | Int64 | Seconds remaining within the current minute on the game clock at the start of the play (cfbfastR schema column). |
| `TimeSecsRem` | Int64 | Seconds remaining in regulation at the start of the play, counting down from 3600 across all four quarters. |
| `Under_two` | Boolean | True when 120 or fewer seconds remain in the half (`TimeSecsRem`). |
| `pos_team` | String | Name of the team with possession on the play. |
| `def_pos_team` | String | Name of the team defending against the team with possession (`pos_team`). |
| `offense_play` | String | Name of the team on offense for the play. |
| `defense_play` | String | Name of the team on defense for the play. |
| `home` | String | Home team name. |
| `away` | String | Away team name. |
| `pos_team_score` | Int64 | Game score of the team with possession (`pos_team`). |
| `def_pos_team_score` | Int64 | Game score of the team defending against the team with possession (`def_pos_team`). |
| `offense_score` | Int64 | Game score of the team on offense (`offense_play`). |
| `defense_score` | Int64 | Game score of the team on defense (`defense_play`). |
| `pos_score_diff` | Int64 | Score margin for the team with possession, `pos_team_score` minus `def_pos_team_score`, negative when it trails. |
| `score_pts` | Int64 | Net points on the play for the team in `pos_team`, its points minus the opponent's, such as 6, 3 or 1. Negative when the opponent scores, as on a defensive touchdown or a safety, and 0 when neither team scores. |
| `scoring_play` | Boolean | `TRUE` if the play resulted in a score. |
| `scoring` | Boolean | True on a scoring play; the same value as `scoring_play`. |
| `down` | Int64 | Down of the play, from 1 to 4. |
| `distance` | Int64 | Yards to gain for a first down (or to the goal line in goal-to-go situations). |
| `yard_line` | String | Field position at the start of the play, as the abbreviation of the team whose side of the field it is on plus the yard line, such as ISU35. |
| `yards_to_goal` | Int64 | Yards from the line of scrimmage to the opponent's goal line at the start of the play. |
| `yards_to_goal_end` | Int64 | Yards remaining to the goal line at the end of the play. |
| `Goal_To_Go` | Boolean | True when the play is a goal-to-go situation. |
| `log_ydstogo` | Float64 | Natural logarithm of the yards to go, so 0.0 means 1 yard to go. |
| `yards_gained` | Int64 | Yards gained on the play, negative for a loss. |
| `play_type` | String | CFBD play type label (e.g. "Rush", "Pass Reception", "Field Goal Good"). |
| `orig_play_type` | String | Play type as a lowercase category label, such as `rush`, `extra_point` or `period_marker`. |
| `play_text` | String | Play description as written on stats.ncaa.org. |
| `rush` | Boolean | True when the play is a rush. |
| `rush_td` | Boolean | True when the play is a rushing touchdown. |
| `pass` | Boolean | True when the play is a pass play. |
| `pass_td` | Boolean | True when the play is a passing touchdown. |
| `pass_attempt` | Boolean | True when the play counts as a pass attempt. |
| `completion` | Boolean | True when the play is a completed pass. |
| `target` | Boolean | True when the play has a pass target, meaning a pass thrown to a receiver. |
| `sack` | Boolean | True when the quarterback was sacked on the play. |
| `sack_vec` | Boolean | True on a sack; the same value as `sack`. |
| `int` | Boolean | True when a pass was intercepted on the play. |
| `int_td` | Boolean | True when the play had both an interception and a touchdown. Which team scored is not checked. |
| `turnover_vec` | Boolean | True when the play is flagged as a turnover. |
| `downs_turnover` | Boolean | True when the play ended in a turnover on downs. |
| `touchdown` | Boolean | True when a touchdown was scored on the play. |
| `td_play` | Boolean | True when a touchdown was scored on the play. |
| `safety` | Boolean | True when the play resulted in a safety. |
| `fumble_vec` | Boolean | True when there was a fumble on the play. |
| `punt` | Boolean | True when the play was a punt. |
| `punt_play` | Boolean | True when the play was a punting play. |
| `kickoff_play` | Boolean | True when the play was a kickoff. |
| `kick_play` | Boolean | True on field goal and extra point tries; kickoffs and punts are not counted. |
| `fg_inds` | Boolean | True when the play was a field goal attempt. |
| `fg_made` | Boolean | True when the field goal attempt was good, and False when it was not. |
| `punt_blocked` | Boolean | True when the punt was blocked. |
| `punt_fair_catch` | Boolean | True when the punt was fielded with a fair catch. |
| `firstD_by_yards` | Boolean | True when the play was a first down and no penalty was flagged on it. |
| `firstD_by_penalty` | Boolean | True when the play was a first down and a penalty was flagged on it. Whether the penalty caused the first down is not checked. |
| `penalty_flag` | Boolean | True when a penalty was called on the play. |
| `penalty_no_play` | Boolean | True when a penalty caused the down to be ruled no play. |
| `penalty_declined` | Boolean | True when a penalty on the play was declined. |
| `penalty_offset` | Boolean | True when penalties on the play offset each other. |
| `penalty_text` | String | Name of the penalty called on the play, such as Pass Interference. |
| `yds_penalty` | Int64 | Length of the penalty on the play, in yards. |
| `rusher_player_name` | String | Player who ran the ball on the play, as First Last. |
| `passer_player_name` | String | Player who threw the pass on the play, as First Last. |
| `receiver_player_name` | String | Receiver the play text names on a pass play, as First Last. |
| `interception_player_name` | String | Defender who intercepted the pass, as First Last. |
| `punter_player_name` | String | Player who punted the ball, as First Last. |
| `punt_returner_player_name` | String | Player named as the returner on a punt, as First Last; can be filled when `yds_punt_return` is null. |
| `fg_kicker_player_name` | String | Kicker on a field goal attempt, as First Last; can also be filled on rows where `yds_fg` is null. |
| `kickoff_player_name` | String | Player who kicked off, as First Last. |
| `kickoff_returner_player_name` | String | Player named as the returner on a kickoff, as First Last. |
| `solo_tackle_1_player_name` | String | The tackler, when the text names exactly one on a non-sack play, as "First Last" (ESPN's CFB encoding of a solo tackle). |
| `assist_tackle_1_player_name` | String | First of two tacklers the text names on a non-sack play ("First Last"). ESPN's CFB feed encodes a shared tackle as two assisted tackles, so two names fill assist_tackle_1/2 and leave solo_tackle_1 null. |
| `assist_tackle_2_player_name` | String | Second of two tacklers the text names on a non-sack play ("First Last"); see assist_tackle_1_player_name. |
| `sack_player_name` | String | The sacker -- the first name in a sack's tackler parentheses -- as "First Last". A sack's names are never also counted in the tackle columns. |
| `sack_player_name2` | String | The second sacker on a split sack (two names in a sack's parentheses), as "First Last". |
| `qb_hurry_player_name` | String | Defender the text says hurried the quarterback ("QB hurried by ..."), as "First Last". It records a hurried throw, not every pressure. |
| `qb_hurry_player_name2` | String | Second hurrier, when the text names two ("QB hurried by A and B"); null otherwise. |
| `pass_breakup_player_name` | String | Defender the text says broke up the pass ("broken up by ..."), as "First Last". An interceptor is in interception_player_name instead. |
| `fumble_forced_player_name` | String | Defender the text says forced the fumble ("forced by ..."), as "First Last". |
| `penalty_player_name` | String | Player the text names as penalized ("PENALTY TEAM Holding (Last,First) ..."), as "First Last"; null on a team penalty or a play without one. |
| `holder_player_name` | String | Holder on a kick try or field goal, from the text's "(H: ..., LS: ...)" note, as "First Last". The try is its own row here, so the holder sits on the try row. |
| `long_snapper_player_name` | String | Long snapper on a kick try or field goal, from the text's "(H: ..., LS: ...)" note, as "First Last". |
| `formation` | String | The page's own formation label at the start of the play text ('Shotgun', 'No Huddle-Shotgun', 'Wildcat', 'Pistol', ...); null when the text names none. |
| `out_of_bounds` | Boolean | Whether the play text says the ball carrier went out of bounds. |
| `qb_scramble` | Boolean | True when the play was a quarterback scramble, False on other runs; null on a play that was never a run. |
| `run_direction` | String | Direction of the run: "left", "middle" or "right"; null when the play text omits it. |
| `pass_depth` | String | Depth of the pass as the play text gives it, "short" or "deep"; null when the text omits it. |
| `pass_direction` | String | Side of the field the pass was thrown to, "left", "middle" or "right"; null when the play text omits it. |
| `air_yards` | Int64 | Yards from the line of scrimmage to the spot of the catch, or to the spot an incomplete pass was thrown to; negative behind the line. Null when the play text names no spot, or writes it in the wrong team's code. |
| `pass_breakup` | Boolean | True when the play text says a defender broke up the pass ("broken up by"), else False. Null in a game whose text never uses the newer wording. |
| `qb_hurry` | Boolean | True when the play text says the quarterback was hurried ("QB hurried by"), else False. Null on the rows that only sum up an overtime drive. |
| `kickoff_onside` | Boolean | True when the kickoff was an onside kick, else False. |
| `touchback` | Boolean | True when the play text calls a touchback, else False. End-zone interceptions and fumbles count as well as kicks. Null on the rows that only sum up an overtime drive. |
| `kickoff_tb` | Boolean | True on a kickoff ruled a touchback, and from 2018 on a kickoff caught by fair catch inside the 25, which the rules spot like a touchback; False on other rows. Null on the rows that only sum up an overtime drive. |
| `punt_tb` | Boolean | True on a punt ruled a touchback; False on other rows. Null on the rows that only sum up an overtime drive. |
| `kickoff_fair_catch` | Boolean | True when the kickoff was caught by fair catch; False on other rows. Null on the rows that only sum up an overtime drive. |
| `kickoff_oob` | Boolean | True when the text says the kickoff itself went out of bounds, not its returner; False on other rows. Null on the rows that only sum up an overtime drive. |
| `punt_oob` | Boolean | True when the text says the punt itself went out of bounds, not its returner; False on other rows. Null on the rows that only sum up an overtime drive. |
| `kickoff_downed` | Boolean | True when the text says the kickoff was downed; False when it states another outcome and on other rows; null on a kickoff with no stated outcome. |
| `punt_downed` | Boolean | True when the text says the punt was downed, which pages stopped saying about 2022; False when it states another outcome and on other rows; null on a punt with no stated outcome, which can be a downed one. |
| `muffed` | Boolean | True when the play text says a kick was muffed, else False. Null on the rows that only sum up an overtime drive. |
| `muffed_player_name` | String | Name of the player the play text says muffed the kick; null on other plays. |
| `kick_blocked` | Boolean | True when the play text says a punt, field goal or try was blocked, else False. Null on the rows that only sum up an overtime drive. |
| `kick_block_player_name` | String | Name of the player the play text credits with blocking the kick; null when none is named and on other plays. |
| `replay_or_challenge` | Int64 | 1 when the play text mentions a replay review or a coach's challenge, else 0. Null in a game whose text never uses the newer wording. |
| `replay_or_challenge_result` | String | Outcome of the review or challenge as the play text gives it, such as "upheld" or "reversed"; null on other plays. |
| `timeout_team` | String | Team the play text charges the timeout to, without its ranking; null on an official's timeout and on other plays. |
| `qb_spike` | Boolean | True when the quarterback spiked the ball to stop the clock, else False. Null in a game whose text never uses the newer wording. |
| `targeting` | Boolean | True when the ruling on the play includes a targeting foul, else False; a review that only checks for targeting does not count. Null on the rows that only sum up an overtime drive. |
| `lateral` | Boolean | True when the play text describes a lateral, else False. Null on the rows that only sum up an overtime drive. |
| `yds_rushed` | Int64 | Yards gained on the rush, negative when the play lost yardage. |
| `yds_receiving` | Int64 | Receiving yards gained on the play, negative when the catch lost yardage. |
| `yds_sacked` | Int64 | Yards lost on the sack, given as a positive number. |
| `yds_punted` | Int64 | Distance of the punt in yards, separate from any return yardage in `yds_punt_return`. |
| `yds_punt_return` | Int64 | Yards gained on the punt return. |
| `yds_kickoff` | Int64 | Distance of the kickoff in yards, separate from any return yardage in `yds_kickoff_return`. |
| `yds_kickoff_return` | Int64 | Yards gained on the kickoff return. |
| `yds_int_return` | Int64 | Yards gained on the interception return. |
| `yds_fg` | Int64 | Distance of the field goal attempt in yards. |
| `drive_result` | String | Short code for how the drive ended, such as PUNT, TD or DOWNS. |
| `drive_scoring` | Boolean | True when the drive ended in a score. |
| `ot_synthesized` | Boolean | Whether this row's overtime clock/period fields were synthesized rather than sourced directly -- stats.ncaa.org reports no running clock in overtime, so OT plays are assigned a synthetic countdown. |
| `game_completed` | Boolean | Whether the game is over, repeated on every row - the score is not tied and the page printed "End of game" in the fourth quarter or later (pages from 2021 also print it at halftime, which does not count) or, without that line, its last printed clock reads 0:00 in the fourth quarter or later with no touchdown waiting on its try. In overtime the line that ended regulation makes it true as soon as the overtime score is untied, even while overtime goes on. add_ep_wp reads it. |
| `lag_pos_team` | String | Team in possession on the previous play, the prior row's `pos_team`. |
| `lead_pos_team` | String | Name of the team in `pos_team` on the next play. |
| `lag_play_type` | String | Play type description of the previous play, such as Pass Reception. |
| `lead_play_type` | String | Play type description of the next play, such as Pass Incompletion. |
| `lag_play_text` | String | Play description text of the previous play. |
| `lead_play_text` | String | Play description text of the next play. |
| `change_of_pos_team` | Boolean | True when `pos_team` differs from the previous play's (`lag_pos_team`). |
| `play_after_turnover` | Boolean | True when the play comes right after a turnover. |
| `n_plays_in_game` | UInt32 | Total number of plays in the game this row belongs to, repeated on every row for convenience. |
| `espn_game_id` | String | ESPN game id matched to the NCAA contest; null when no match was found. |
| `ep_before` | Float64 | Expected points of the offense at the snap (kickoff from the touchback spot; try 0.92). An overtime snap outside a two-point shootout takes the overtime drive model's P(touchdown) x 7 + P(field goal) x 3 at its down, distance and yards to goal (4.67 at 1st and 10 from the 25), as the ESPN path does. |
| `ep_after` | Float64 | Expected points of the same offense after the play: the next live snap's EP (negated on a change of possession), the points on a scoring play or try, 0 at the end of a half and after an overtime possession that does not score; null on an unresolved transition (no later live play yet in a game not over), so a made field goal still carries 3. |
| `EPA` | Float64 | ep_after - ep_before; 0 on a timeout, period marker or other dead ball; null where ep_after is. |
| `wp_before` | Float64 | Offense win probability at the snap from wp_naive (no spread); timeouts counted from the page's "Timeout <team>" rows, starting at 3 per team per half and 1 per overtime window, each named timeout charging its team once (an adjacent repeat counts once, never below 0); a try holds the expected board at the ensuing kickoff. |
| `wp_after` | Float64 | Offense win probability after the play (the next live snap's WP from this offense's view); 1 or 0 (0.5 on a tie) once the game is over and no live play follows; an overtime try in a game not over carries the overtime rules' value; null on any other unresolved transition (no later live play yet in a game not over). |
| `wpa` | Float64 | wp_after - wp_before; 0 on a timeout, period marker or other dead ball; null where wp_after is. |
| `def_wp_before` | Float64 | Defense win probability at the snap (1 - wp_before). |
| `def_wp_after` | Float64 | Defense win probability after the play (1 - wp_after). |
| `home_wp_before` | Float64 | Home team win probability at the snap. |
| `away_wp_before` | Float64 | Away team win probability at the snap. |
| `home_wp_after` | Float64 | Home team win probability after the play. |
| `away_wp_after` | Float64 | Away team win probability after the play. |

```python
load_ncaa_mfb_pbp_cfbfastr(seasons=2024)
```

## load_ncaa_mfb_drives

Release: [ncaa_mfb_drives](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_mfb_drives) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_mfb_drives/ncaa_mfb_drives_{season}.parquet`
### Returns {#load_ncaa_mfb_drives-returns}

| col_name | type | description |
|---|---|---|
| `contest_id` | String | NCAA contest identifier of the game the drive belongs to, stored as a string (e.g., "5336664"). |
| `drive_number` | Int64 | Sequence number of the drive within the game, counted across both teams and starting at 1. |
| `quarter` | Int64 | Quarter in which the drive started (1-4 for regulation, 5+ for overtime periods). |
| `period` | Int64 | Period (quarter) number. |
| `team` | String | Name of the team in possession on the drive. |
| `start_period` | Int64 | Period of the game in which the drive started, with 1-4 for the four quarters. |
| `start_how` | String | How the drive began: KO (kickoff), PUNT, DOWNS, INT (interception), FUMB (fumble), FGA (field goal attempt) or UNKNOWN. |
| `start_clock` | String | Game clock when the drive started, as time remaining in the period in MM:SS format. |
| `start_yard_line` | String | Field position where the drive started, as a team abbreviation for the side of the field followed by the yard line, such as MSU25. |
| `end_period` | Int64 | Period of the game in which the drive ended, with 1-4 for the four quarters. |
| `end_how` | String | How the drive ended, such as PUNT, TD, FG, DOWNS, INT, FUMB or HALF. |
| `end_clock` | String | Game clock when the drive ended, as time remaining in the period in MM:SS format. |
| `end_yard_line` | String | Field position where the drive ended, as a team abbreviation for the side of the field followed by the yard line, such as DUQ31. |
| `n_plays` | Int64 | Number of plays run during the drive. |
| `yards` | Int64 | Net yards gained on the drive, negative when the team lost ground. |
| `espn_game_id` | String | ESPN game id matched to the NCAA contest; null when no match was found. |
| `season` | Int64 | Season, as the year it starts in. |

```python
load_ncaa_mfb_drives(seasons=2024)
```

## load_ncaa_mfb_schedule

Release: [ncaa_mfb_schedule](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_mfb_schedule) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_mfb_schedule/ncaa_mfb_schedule_{season}.parquet`
### Returns {#load_ncaa_mfb_schedule-returns}

| col_name | type | description |
|---|---|---|
| `team_id` | String | stats.ncaa.org team id for the season; not the ESPN team id. |
| `team_name` | String | Team name as shown on its stats.ncaa.org page, which can include the record and a bowl note. |
| `date` | String | Game date (MM/DD/YYYY). |
| `opponent_id` | String | stats.ncaa.org team id of the opponent; not the ESPN team id. |
| `opponent` | String | Opponent as listed on the schedule, with "@ " in front for road games. |
| `result` | String | Result as text, such as "L 21-24". |
| `outcome` | String | W when the row's team won, L when it lost. |
| `team_score` | Int64 | Final score of the row's team. |
| `opponent_score` | Int64 | Final score of the opponent. |
| `contest_id` | String | NCAA stats-site contest identifier for the game, stored as a numeric string (e.g., "5361965"); null for a few games. |
| `attendance` | Int64 | Reported attendance at the game. |
| `academic_year` | Int32 | Academic year the game was played in (the ENDING year of the fall/spring split, e.g. 2025 for the 2024 fall season) -- distinct from `season`, which is the STARTING year. |
| `espn_game_id` | String | ESPN game id matched to the NCAA contest; null when no match was found. |
| `season` | Int64 | Season, as the year it starts in. |

```python
load_ncaa_mfb_schedule(seasons=2024)
```

## load_ncaa_mfb_rosters

Release: [ncaa_mfb_rosters](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_mfb_rosters) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_mfb_rosters/ncaa_mfb_rosters_{season}.parquet`
### Returns {#load_ncaa_mfb_rosters-returns}

| col_name | type | description |
|---|---|---|
| `team_id` | String | stats.ncaa.org team id for the season; not the ESPN team id. |
| `team_name` | String | Name of the team as stats.ncaa.org lists it. |
| `player_id` | String | stats.ncaa.org player id. |
| `player_name` | String | Name of the player as listed on the roster. |
| `jersey` | String | Jersey number. |
| `statcrew_jersey` | String | Jersey number as recorded in the NCAA StatCrew roster feed; can differ from the number a player actually wears on a given game day. |
| `player_class` | String | Class year, such as "Fr.", "So.", "Jr." or "Sr."; "---" when not listed. |
| `position` | String | Position listed on the roster. |
| `height` | String | Height as feet and inches ("6-2"); "-" when not listed. |
| `weight` | Int64 | Listed weight (lbs). |
| `hometown` | String |  |
| `high_school` | String | Name of the high school the player attended, as listed on the NCAA roster (e.g., "Quince Orchard HS"); null when the roster omits it. |
| `games_played` | Int64 |  |
| `games_started` | Int64 | Number of games the player started during the season, as recorded on the NCAA roster (e.g., 12). |
| `academic_year` | Int32 | Academic year the roster snapshot covers (the ENDING year of the fall/spring split) -- distinct from `season`, which is the STARTING year. |
| `season` | Int64 | Season, as the year it starts in. |

```python
load_ncaa_mfb_rosters(seasons=2024)
```

## load_ncaa_mfb_teams

Release: [ncaa_mfb_teams](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_mfb_teams) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_mfb_teams/ncaa_mfb_teams_{season}.parquet`

:::caution[Coverage]
No conference column: for conference membership by season use load_cfb_team_group_seasons (the cfb_groups release).
:::

### Returns {#load_ncaa_mfb_teams-returns}

| col_name | type | description |
|---|---|---|
| `team_id` | String | stats.ncaa.org team id. It is issued per season, so a school's id changes from year to year; it is not an ESPN id. |
| `team_name` | String | School name as stats.ncaa.org lists it, without the mascot. |
| `academic_year` | Int32 | Academic year the team record covers (the ENDING year of the fall/spring split) -- distinct from `season`, which is the STARTING year. |
| `division` | Int32 | stats.ncaa.org division code, 11 = FBS and 12 = FCS; not a conference division (the table has no conference column). |
| `season` | Int64 | Season as a 4-digit starting year (integer). A 'YYYY-YY' string is not accepted. |

```python
load_ncaa_mfb_teams(seasons=2024)
```

## load_ncaa_mfb_player_crosswalk

Release: [ncaa_mfb_player_crosswalk](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_mfb_player_crosswalk) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_mfb_player_crosswalk/ncaa_mfb_player_crosswalk_{season}.parquet`

:::caution[Coverage]
One row per player on a stats.ncaa.org roster. A player no ESPN roster has keeps an empty espn_athlete_id, and unmatched_reason says why.
:::

### Returns {#load_ncaa_mfb_player_crosswalk-returns}

| col_name | type | description |
|---|---|---|
| `ncaa_team_id` | String | stats.ncaa.org team id, issued per season like the player's. |
| `team_name` | String | School name as stats.ncaa.org lists it. |
| `ncaa_player_id` | String | stats.ncaa.org player id. It is issued per season, so a player's id changes from year to year. |
| `player_name` | String | Name on the stats.ncaa.org roster. |
| `jersey` | String | Jersey number on the stats.ncaa.org roster. |
| `position` | String | Position on the stats.ncaa.org roster. |
| `espn_team_id` | Int64 | ESPN id of the player's school. |
| `espn_athlete_id` | Int64 | ESPN athlete id of the same player; empty when none was found (see `unmatched_reason`). |
| `match_method` | String | How the two rosters were matched: `name_jersey` (name and number), `name`, `last_jersey` (surname and number) or `jaro_winkler` (a close spelling); empty without a match. |
| `unmatched_reason` | String | Why there is no ESPN id: `no_espn_players` (ESPN's game rosters have no players for the school that season), `no_candidate`, `ambiguous` (several players fit) or `no_espn_team`; empty with a match. |
| `season` | Int64 | Season as a 4-digit starting year (integer). |

```python
load_ncaa_mfb_player_crosswalk(seasons=2024)
```

## load_ncaa_mfb_team_stats

Release: [ncaa_mfb_team_stats](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_mfb_team_stats) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_mfb_team_stats/ncaa_mfb_team_stats_{season}.parquet`
### Returns {#load_ncaa_mfb_team_stats-returns}

| col_name | type | description |
|---|---|---|
| `contest_id` | String | stats.ncaa.org contest identifier for the game, stored as a numeric string (e.g., "5336664"); it repeats on every row of the game, one row per category, stat and period. |
| `category` | String | stats.ncaa.org box-score section the stat belongs to (Passing, Rushing, First Downs, Total Offense, Kicking, Punt Returns, Kickoffs and KO Returns, Sacks, Passes Defended); not a CFBD category. |
| `stat` | String |  |
| `period` | String | Period the value covers: "total", a quarter such as "1st Quarter" or an overtime such as "1stOT". |
| `away_team` | String | Away team name. |
| `away_value` | String | Team-stat value for the away team; each row is one stat category for one game, wide by side. |
| `home_team` | String | Home team name. |
| `home_value` | String | Team-stat value for the home team; each row is one stat category for one game, wide by side. |
| `espn_game_id` | String | ESPN game id matched to the NCAA contest; null when no match was found. |
| `season` | Int64 | Season, as the year it starts in. |

```python
load_ncaa_mfb_team_stats(seasons=2024)
```

## load_ncaa_mfb_player_stats

Release: [ncaa_mfb_player_stats](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_mfb_player_stats) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_mfb_player_stats/ncaa_mfb_player_stats_{season}.parquet`

:::caution[Coverage]
The statistics depend on the season. The 2013 to 2019 files only list who played, with no numbers; 2020 to 2024 have rushing, passing and receiving; defense, kicking and punt returns start in 2025. For tackles for loss, sacks and other defensive credits before 2025, use load_ncaa_mfb_player_defense.
:::

### Returns {#load_ncaa_mfb_player_stats-returns}

| col_name | type | description |
|---|---|---|
| `contest_id` | String | NCAA stats contest identifier for the game (e.g., "5336664"). |
| `team_id` | String | stats.ncaa.org team id, which changes every season; not the ESPN team id. |
| `team` | String | Name of the player's team, as stats.ncaa.org lists it. |
| `player_id` | String | stats.ncaa.org player id, new every season; null on TEAM and team-name rows, which hold team totals. |
| `number` | String |  |
| `name` | String | Player name; "TEAM" and team-name rows hold team totals. |
| `position` | String | Position of the player as listed in the box score. |
| `g` | String | Games played, as text: "1" in almost every row. Filled only on the 2020 rushing rows and the 2023 rows of category "other", null elsewhere. |
| `rush_attempts` | String | Rushing attempts (carries) for the game. Populated only on this player-game's 'rushing' category row and null otherwise. |
| `rush_net_yards` | String | Net rushing yards, rush_yds_gained minus rush_yds_lost. Filled only in 2020; in other seasons subtract the two. |
| `rush_yds_gained` | String | Total positive rushing yards gained on carries, before subtracting yards lost to tackles for loss. |
| `rush_yds_lost` | String | Total rushing yards lost to tackles for loss on carries. |
| `yds_rush` | String | Net rushing yards per carry (rush_yds_gained minus rush_yds_lost, divided by rush_attempts), not the rushing total. |
| `rush_tds` | String | Rushing touchdowns for the game. Populated only on this player-game's 'rushing' category row (null on the 'passing'/'receiving' rows for the same player-game) -- the loader returns one row per player-game-category. |
| `rush_long` | String | Longest single rush of the game. |
| `category` | String | stats.ncaa.org box-score section of the row, such as passing, rushing, receiving, defense, kicking or other. Columns of other sections are null. |
| `espn_game_id` | String | ESPN game id matched to the NCAA contest; null when no match was found. |
| `pass_attempts` | String | Pass attempts for the game. Populated only on this player-game's 'passing' category row (null on the 'rushing'/'receiving' rows for the same player-game) -- the loader returns one row per player-game-category. |
| `completions` | String | Pass completions for the game. Populated only on this player-game's 'passing' category row and null otherwise. |
| `pass_yards` | String | Passing yards for the game. Populated only on this player-game's 'passing' category row and null otherwise. |
| `interceptions` | String | Interceptions thrown. |
| `pass_tds` | String | Passing touchdowns thrown for the game. Populated only on this player-game's 'passing' category row (null on the 'rushing'/'receiving' rows for the same player-game) -- the loader returns one row per player-game-category. |
| `pass_eff` | String | Passer efficiency rating for the game, per the NCAA passer-rating formula. |
| `yds_per_completion` | String | Passing yards divided by completions. |
| `pct` | String |  |
| `long_pass` | String | Longest completed pass of the game. |
| `rec` | String | Total receptions for the game. |
| `receiving_yards` | String | Player's receiving yards in the game, stored as a string (e.g., "18"); populated only on rows whose category is "receiving" and null on the rushing and passing rows. |
| `yards_per_reception` | String | Receiving yards divided by receptions. |
| `rec_td` | String | Receiving touchdowns. |
| `long_rec` | String | Longest reception of the game. |
| `yds` | String | Total offense yards, rushing and passing together (can be negative). |
| `plays` | String | Total offense plays. |
| `pbu` | String | Passes broken up. |
| `int` | String | Interceptions made on defense. |
| `intyds` | String | Interception return yards (can be negative). |
| `int_ret_tds` | String | Touchdowns scored on interception returns. |
| `pdef` | String | Passes defended, as emitted by the feed with a decimal component (e.g. '7.00'). |
| `ko_ret` | String | Kickoff returns. |
| `ko_ret_yds` | String | Kickoff return yards. |
| `kick_ret_tds` | String | Touchdowns scored on kick returns. |
| `long_kor` | String | Longest kickoff return, in yards. |
| `sacks` | String | Sacks credited on defense in the game, with half sacks counted as 0.5. |
| `solo_tack` | String | Solo (unassisted) tackles. |
| `asst_tack` | String | Assisted tackles. |
| `tackles` | String | Tackles recorded in the game, with solo and assisted tackles also listed separately in `solo_tack` and `asst_tack`. |
| `fgm` | String |  |
| `fga` | String |  |
| `fg_blocks_allowed` | String | Field goals blocked against the player's unit. |
| `punt_ret` | String | Punt returns fielded by the player. |
| `punt_ret_yds` | String | Punt return yards (can be negative). |
| `punt_ret_tds` | String | Touchdowns scored on punt returns. |
| `long_pr` | String | Longest punt return, in yards. |
| `season` | Int64 | Season, as the year it starts in. |

```python
load_ncaa_mfb_player_stats(seasons=2024)
```

## load_ncaa_mfb_player_defense

Release: [ncaa_mfb_player_defense](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_mfb_player_defense) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_mfb_player_defense/ncaa_mfb_player_defense_{season}.parquet`

:::caution[Coverage]
Tackles for loss, sacks, quarterback hurries, pass breakups, forced fumbles and fumble recoveries per player and game, counted from the stats.ncaa.org play text by cfb_ncaa_player_defense, for games of Division I teams. One row per player credited with at least one of them in a game, so a player with none has no row. These are not the official box score: they match the official team totals of 180 games from 2014 to 2019 in 92 to 99 percent of team-games, by statistic. Tackles are not counted; load_ncaa_mfb_player_stats has the official tackles, sacks and breakups from 2025 on. A sack that lost no yards counts as a sack but not as a tackle for loss, so sacks can be higher than tfl. Credits the text gives to nobody by name are on a TEAM row; drop it before ranking players. Names are as the page prints them and there is no player id, so one player can be spelled two ways from game to game. A game no player is credited in has no rows. Season is the year the season starts in.
:::

### Returns {#load_ncaa_mfb_player_defense-returns}

| col_name | type | description |
|---|---|---|
| `contest_id` | String | stats.ncaa.org contest id, as text. |
| `team` | String | Team the player was defending for, as the page's drive titles name it. |
| `player` | String | Defender's name as the page prints it. TEAM holds the credits the text gives to nobody by name. |
| `solo_tfl` | Int64 | Tackles for loss the player made alone. |
| `assist_tfl` | Int64 | Tackles for loss the player shared with one teammate. |
| `tfl` | Float64 | Tackles for loss, with a shared one counted as half. Sacks that lost yards are included. |
| `tfl_yards` | Float64 | Yards lost on the player's tackles for loss, halved when shared. It follows the play text, where a fumble rolling back can add dozens of yards. |
| `sacks` | Float64 | Sacks, with a shared one counted as half. A sack that lost no yards counts here but not in `tfl`. |
| `sack_yards` | Float64 | Yards lost on the player's sacks, halved when shared. |
| `qb_hurries` | Int64 | Quarterback hurries the play text credits to the player. |
| `pass_breakups` | Int64 | Passes the player broke up. |
| `forced_fumbles` | Int64 | Fumbles the play text credits to the player, or lost on a sack that names only the sacker. |
| `fumble_recoveries` | Int64 | Opponent fumbles the player recovered. A team falling on its own fumble does not count. |
| `espn_game_id` | String | ESPN game id matched to the NCAA contest, as text; null when no match was found. |
| `season` | Int64 | Season, as the year it starts in. |

```python
load_ncaa_mfb_player_defense(seasons=2024)
```

## load_ncaa_mfb_officials

Release: [ncaa_mfb_officials](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_mfb_officials) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_mfb_officials/ncaa_mfb_officials_{season}.parquet`
### Returns {#load_ncaa_mfb_officials-returns}

| col_name | type | description |
|---|---|---|
| `contest_id` | String | stats.ncaa.org contest (game) identifier for the game the official worked, stored as a numeric string (e.g., "5336664"). |
| `role` | String |  |
| `official` | String | Name of the official. |
| `espn_game_id` | String | ESPN game id matched to the NCAA contest; null when no match was found. |
| `season` | Int64 | Season, as the year it starts in. |

```python
load_ncaa_mfb_officials(seasons=2024)
```

## load_ncaa_mfb_linescore

Release: [ncaa_mfb_linescore](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_mfb_linescore) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_mfb_linescore/ncaa_mfb_linescore_{season}.parquet`
### Returns {#load_ncaa_mfb_linescore-returns}

| col_name | type | description |
|---|---|---|
| `contest_id` | String | NCAA stats contest identifier for the game, stored as a string (e.g., "5336664"). |
| `team` | String | Team name. |
| `home_away` | String | `home` or `away`. |
| `period` | String | Period: 1 to 4 for the quarters, then `1OT`, `2OT` and so on. |
| `points` | Int64 | Points the team scored in the period. |
| `final` | Int64 | Team's final score for the game, repeated on each period row of that team's linescore. |
| `game_date` | String | Scheduled kickoff as listed on stats.ncaa.org, as text ("MM/DD/YYYY HH:MM AM"). |
| `venue` | String | Stadium and city. |
| `attendance` | Int64 | Reported attendance at the game. |
| `espn_game_id` | String | ESPN game id matched to the NCAA contest; null when no match was found. |
| `season` | Int64 | Season, as the year it starts in. |

```python
load_ncaa_mfb_linescore(seasons=2024)
```
