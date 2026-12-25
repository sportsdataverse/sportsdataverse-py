---
title: "College football — additional Python functions — Analytics: add_play–calculate_cfb"
sidebar_label: "Analytics: add_play–calculate_cfb"
sidebar_position: 15
description: "College football — additional Python functions — Analytics: add_play–calculate_cfb — function reference in sdv-py, the SportsDataverse Python package."
---
# College football — additional Python functions — Analytics: add_play–calculate_cfb

### add_play_type_canonical {#add_play_type_canonical}

`add_play_type_canonical(df: 'pl.DataFrame', *, source: 'str' = 'type.text', with_family: 'bool' = True) -> 'pl.DataFrame'`

Append `play_type_canonical` (and optionally `play_type_family`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `df` | `DataFrame` |  | A play-by-play frame. |
| `source` | `str` | `'type.text'` | Name of the raw play-type column. |
| `with_family` | `bool` | `True` | Also append the coarse `play_type_family` column. |

**Returns**

The frame with the canonical column(s) appended. Returned unchanged when `source` is absent, so the helper is safe to apply to frames that have already been projected down.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (4-digit year). |
| `game_id` | Int64 | ESPN game identifier. |
| `game_play_number` | Int64 | Sequential play number within the game (excludes timeouts/end markers). |
| `pos_team_id` | Int64 | Team id of the offense (possession team) on the play. |
| `pos_team` | String | Team name in possession at the start of the play (offense, kickoff-aware). |
| `def_pos_team_id` | Int64 | Team id of the defense on the play. |
| `def_pos_team` | String | Name of the team on defense at the start of the play. |
| `pos_team_score` | Int64 | Score for the team in possession at the start of the play. |
| `def_pos_team_score` | Int64 | Score for the defensive team at the start of the play. |
| `half` | Int64 | Half indicator (1 or 2). |
| `period` | Int64 | Period (quarter) number. |
| `down` | Int64 | Down of the play (1-4). |
| `distance` | Int64 | Yards to gain for a first down (or to the goal line in goal-to-go situations). |
| `EPA` | Float64 | Expected Points Added on the play (cfbfastR EPA model output). |
| `wpa` | Float64 | Win probability added on the play for the team in possession, from the SportsDataverse model. |
| `wp_before` | Float64 | Win probability for the possession team before the play (0-1). |
| `wp_after` | Float64 | Win probability for the possession team after the play (0-1). |
| `def_wp_before` | Float64 | Win probability for the defensive team before the play (0-1). |
| `def_wp_after` | Float64 | Win probability for the defensive team after the play (0-1). |
| `penalty_detail` | String | Parsed penalty description extracted from play text. |
| `yds_penalty` | Int64 | Enforced penalty yards, signed by the fouling side in the offense's frame -- positive when penalized_team is the defense, negative when it is the offense. The yards are the clause's enforced yards ("15 yards to the ...", Fox's "4 yards, accepted"), else ESPN's statYardage less the play's own gain; 0 when every foul on the play is declined or offsetting; null when no penalty or above 25 yards (50 before 2014). Releases built before 2026-12 carry the play text's own sign instead (always positive before 2014). |
| `penalty_1st_conv` | Boolean | TRUE when the penalty resulted in a first down conversion. |
| `new_series` | Boolean | Binary flag for the start of a new series of downs. |
| `firstD_by_kickoff` | Boolean | Binary flag for a new first down arising from a kickoff. |
| `firstD_by_poss` | Boolean | Binary flag for a new first down via change of possession. |
| `firstD_by_penalty` | Boolean | Binary flag for a new first down via penalty. |
| `firstD_by_yards` | Boolean | Binary flag for a new first down via yards gained. |
| `def_EPA` | Float64 | EPA for the defensive team on the play (sign-flipped offense EPA). |
| `rz_play` | Boolean | True when the play started 20 yards or fewer from the opponent's end zone. |
| `scoring_opp` | Boolean | True when the play started 40 yards or fewer from the opponent's end zone. |
| `middle_8` | Boolean | TRUE for plays in the middle-8 window (final 4 min of 1H, first 4 min of 2H). |
| `stuffed_run` | Boolean | True on a rush (any play type the processor counts as a rush, not a kneel) that gained zero or fewer yards; its mean over scrimmage rushes (rush and scrimmage_play) is the stuff rate. |
| `change_of_pos_team` | Boolean | Binary flag for change of possession-team on the play. |
| `downs_turnover` | Boolean | Binary flag for a turnover on downs. |
| `pos_score_diff_start` | Int64 | Score differential for the possession team at the start of the play. |
| `pos_score_pts` | Int64 | Points scored on the play attributed to the possession team. |
| `home_wp_before` | Float64 | Home team win probability before the play (0-1). |
| `away_wp_before` | Float64 | Away team win probability before the play (0-1). |
| `home_wp_after` | Float64 | Home team win probability after the play (0-1). |
| `away_wp_after` | Float64 | Away team win probability after the play (0-1). |
| `end_of_half` | Boolean | Binary flag for the last play of a half. |
| `orig_play_type` | String | ESPN's play type before SportsDataverse corrected it. |
| `offense_score_play` | Boolean | Binary flag for an offensive scoring play. |
| `defense_score_play` | Boolean | Binary flag for a defensive scoring play. |
| `pos_score_diff` | Int64 | Score differential from the possession team's perspective. |
| `change_of_poss` | Boolean | True when the team in possession after the play differs from the one before it. |
| `rusher_player_name` | String | Name of the rusher on a rushing play. |
| `yds_rushed` | Int64 | Rushing yards gained on the play. |
| `passer_player_name` | String | Name of the passer on a passing play: ESPN's participant from 2014, else the play text. Text with no passer ("pass incomplete to X", mostly 2021-24) is filled from the box score when the team has exactly one passer there and the throws fit his official attempts. Else it reads TEAM, always so with two or more box passers. |
| `receiver_player_name` | String | Name of the receiver on a passing play. |
| `yds_receiving` | Int64 | Receiving yards gained on the play. |
| `yds_sacked` | Int64 | Yards lost on the sack. |
| `sack_players` | String | Combined names of all sack participants. |
| `sack_player_name` | String | Primary sack player name. |
| `sack_player_name2` | String | Secondary sack player name (when split between two defenders). |
| `pass_breakup_player_name` | String | Name of the defender credited with the pass breakup. |
| `interception_player_name` | String | Name of the defender credited with the interception. |
| `yds_int_return` | Int64 | Yards gained on an interception return. |
| `fumble_player_name` | String | Name of the player who fumbled. |
| `fumble_forced_player_name` | String | Name of the player who forced the fumble. |
| `fumble_recovered_player_name` | String | Name of the player who recovered the fumble. |
| `yds_fumble_return` | Int64 | Yards gained on a fumble return. |
| `punter_player_name` | String | Name of the player who punted. |
| `yds_punted` | Int64 | Yards the ball traveled on the punt. |
| `yds_punt_return` | Int64 | Yards gained on the punt return. |
| `yds_punt_gained` | Int64 | Net yards gained on the punt (punt distance minus return). |
| `punt_block_player_name` | String | Name of the player credited with blocking the punt. |
| `punt_block_return_player_name` | String | Name of the player returning a blocked punt. |
| `fg_kicker_player_name` | String | Name of the field goal kicker. |
| `yds_fg` | Int64 | Distance of the field goal attempt in yards. |
| `fg_block_player_name` | String | Name of the player credited with blocking the field goal. |
| `fg_return_player_name` | String | Name of the player returning the blocked/missed field goal. |
| `kickoff_player_name` | String | Name of the kickoff specialist. |
| `yds_kickoff` | Int64 | Yards the ball traveled on the kickoff. |
| `yds_kickoff_return` | Int64 | Yards gained on the kickoff return. |
| `rush` | Boolean | Binary flag for a rushing play. |
| `rush_td` | Boolean | Binary flag for a rushing touchdown. |
| `pass` | Boolean | Binary flag for a passing play (includes sacks). |
| `pass_td` | Boolean | Binary flag for a passing touchdown. |
| `completion` | Boolean | Binary flag for a completed pass. |
| `pass_attempt` | Boolean | Binary flag for a pass attempt. |
| `target` | Boolean | Binary flag for a targeted receiver on the play. |
| `sack` | Boolean | Binary flag for a sack (duplicate of sack_vec for downstream use). |
| `int` | Boolean | Binary flag for an interception. |
| `int_td` | Boolean | Binary flag for an interception returned for a touchdown. |
| `turnover_vec` | Boolean | Binary flag for any play classified as a turnover. |
| `kickoff_play` | Boolean | Binary flag for a kickoff play. |
| `scoring_play` | Boolean | `TRUE` if the play resulted in a score. |
| `td_play` | Boolean | Binary flag for a touchdown play. |
| `touchdown` | Boolean | Binary flag for a touchdown (duplicate of td_play for downstream use). |
| `safety` | Boolean | Binary flag for a safety. |
| `fumble_vec` | Boolean | Binary flag for a play involving a fumble. |
| `kickoff_tb` | Boolean | Binary flag for a kickoff touchback. |
| `kickoff_onside` | Boolean | Binary flag for an onside kickoff attempt. |
| `kickoff_oob` | Boolean | Binary flag for a kickoff out of bounds. |
| `kickoff_fair_catch` | Boolean | Binary flag for a kickoff fair catch. |
| `kickoff_downed` | Boolean | Binary flag for a kickoff downed in the field of play. |
| `kickoff_safety` | Boolean | Binary flag for a kickoff safety. |
| `punt` | Boolean | Binary flag for a punt play. |
| `punt_play` | Boolean | Binary flag for any punt-related play (includes blocks/returns). |
| `punt_tb` | Boolean | Binary flag for a punt touchback. |
| `punt_oob` | Boolean | Binary flag for a punt out of bounds. |
| `punt_fair_catch` | Boolean | Binary flag for a punt fair catch. |
| `punt_downed` | Boolean | Binary flag for a punt downed in the field of play. |
| `punt_safety` | Boolean | Binary flag for a punt safety. |
| `punt_blocked` | Boolean | Binary flag for a blocked punt. |
| `penalty_safety` | Boolean | Binary flag for a safety scored on a penalty. |
| `fg_made` | Boolean | TRUE when the field goal attempt was successful. |
| `fg_make_prob` | Float64 | Modeled probability of making the field goal (0-1). |
| `penalty_flag` | Boolean | TRUE when a penalty was flagged on the play. |
| `penalty_declined` | Boolean | TRUE when the penalty was declined. |
| `penalty_no_play` | Boolean | TRUE when the penalty nullified the play (no play counted). |
| `penalty_offset` | Boolean | TRUE when offsetting penalties were called. |
| `penalty_text` | String | The part of the play text that describes the penalty; null without one. |
| `lead_wp_before2` | Float64 | Value of wp_before 2 plays ahead, used for sequence-aware derivations. |
| `lead_wp_before` | Float64 | Value of wp_before on the next play, used for sequence-aware derivations. |
| `lead_pos_team2` | Int64 | Value of pos_team 2 plays ahead, used for sequence-aware derivations. |
| `id` | Int64 | 247Sports referencing id for the recruit. |
| `sequenceNumber` | Int64 | ESPN sequence number for the play within its game. |
| `text` | String | Full play description. |
| `awayScore` | Int64 | Away team's running score after the play -- ESPN's awayScore with feed errors repaired (a score rises only on or right after a scoring play); when the repaired score still misses the header final and ESPN's scoring summary adds up to it, rebuilt from that summary. |
| `homeScore` | Int64 | Home team's running score after the play -- ESPN's homeScore with feed errors repaired (a score rises only on or right after a scoring play); when the repaired score still misses the header final and ESPN's scoring summary adds up to it, rebuilt from that summary. |
| `scoringPlay` | Boolean | ESPN flag marking the play as a scoring play. |
| `priority` | Boolean | True when ESPN marks the play as a priority play. |
| `modified` | String | ISO timestamp the play record was last modified. |
| `wallclock` | String | Real-world ISO timestamp of the play. |
| `teamParticipants` | String | Raw ESPN team-level participants payload carried through from the plays feed, a list as the live feed sends it, stringified in the release files. |
| `isPenalty` | Boolean | ESPN's per-play flag that a penalty occurred on the play. |
| `statYardage` | Int64 | Yardage ESPN credits to the play for statistical purposes. |
| `isTurnover` | Boolean | ESPN's per-play turnover flag as shipped in the plays feed (broader than the giveaway-based is_turnover derivation). |
| `type.id` | String | ESPN's numeric identifier for the play type. |
| `type.text` | String | ESPN's text label for the play type. |
| `type.abbreviation` | String | ESPN's abbreviation for the play type. |
| `period.number` | Int64 | Period (quarter) number in which the play occurred. |
| `clock.displayValue` | String | Game clock at the play, as the displayed mm:ss string. |
| `start.down` | Int64 | ESPN's `down` value for the play state at the start of the play; on a Timeout row, the next snap's down when that snap is the same team's in the same half. |
| `start.distance` | Int64 | ESPN's `distance` value for the play state at the start of the play. |
| `start.yardLine` | Int64 | ESPN's `yardLine` value for the play state at the start of the play. |
| `start.yardsToEndzone` | Int64 | ESPN's `yardsToEndzone` value for the play state at the start of the play. |
| `start.team.id` | Int64 | ESPN's `team.id` value for the play state at the start of the play. |
| `end.down` | Int64 | ESPN's `down` value for the play state at the end of the play. |
| `end.distance` | Int64 | ESPN's `distance` value for the play state at the end of the play. |
| `end.yardLine` | Int64 | ESPN's `yardLine` value for the play state at the end of the play. |
| `end.yardsToEndzone` | Int64 | ESPN's `yardsToEndzone` value for the play state at the end of the play. |
| `end.downDistanceText` | String | ESPN's `downDistanceText` value for the play state at the end of the play. |
| `end.shortDownDistanceText` | String | ESPN's `shortDownDistanceText` value for the play state at the end of the play. |
| `end.possessionText` | String | ESPN's `possessionText` value for the play state at the end of the play. |
| `end.team.id` | Int64 | ESPN's `team.id` value for the play state at the end of the play. |
| `start.downDistanceText` | String | ESPN's `downDistanceText` value for the play state at the start of the play. |
| `start.shortDownDistanceText` | String | ESPN's `shortDownDistanceText` value for the play state at the start of the play. |
| `start.possessionText` | String | ESPN's `possessionText` value for the play state at the start of the play. |
| `scoringType.name` | String | ESPN's name for the scoring type (e.g. touchdown, field goal). |
| `scoringType.displayName` | String | ESPN's display label for the scoring type. |
| `scoringType.abbreviation` | String | ESPN's abbreviation for the scoring type. |
| `pointAfterAttempt.id` | Int64 | ESPN identifier for the point-after attempt type on the scoring play. |
| `pointAfterAttempt.text` | String | ESPN description of the point-after attempt and its result. |
| `pointAfterAttempt.abbreviation` | String | ESPN abbreviation of the point-after attempt type; drives the extra-point / two-point result derivation. |
| `pointAfterAttempt.value` | Int64 | Points ESPN credits for the point-after attempt (1.0 made extra point, 2.0 made two-point try). |
| `drive.id` | String | ESPN's `id` field for the drive containing this play. |
| `drive.displayResult` | String | ESPN's `displayResult` field for the drive containing this play. |
| `drive.isScore` | Boolean | ESPN's `isScore` field for the drive containing this play. |
| `drive.team.shortDisplayName` | String | ESPN's `team.shortDisplayName` field for the drive containing this play. |
| `drive.team.displayName` | String | ESPN's `team.displayName` field for the drive containing this play. |
| `drive.team.name` | String | ESPN's `team.name` field for the drive containing this play. |
| `drive.team.abbreviation` | String | ESPN's `team.abbreviation` field for the drive containing this play. |
| `drive.yards` | Int64 | ESPN's `yards` field for the drive containing this play. |
| `drive.offensivePlays` | Int64 | ESPN's `offensivePlays` field for the drive containing this play. |
| `drive.result` | String | ESPN's `result` field for the drive containing this play. |
| `drive.description` | String | ESPN's `description` field for the drive containing this play. |
| `drive.shortDisplayResult` | String | ESPN's `shortDisplayResult` field for the drive containing this play. |
| `drive.timeElapsed.displayValue` | String | ESPN's `timeElapsed.displayValue` field for the drive containing this play. |
| `drive.start.period.number` | Int64 | ESPN's `start.period.number` field for the drive containing this play. |
| `drive.start.period.type` | String | ESPN's `start.period.type` field for the drive containing this play. |
| `drive.start.yardLine` | Int64 | ESPN's `start.yardLine` field for the drive containing this play. |
| `drive.start.clock.displayValue` | String | ESPN's `start.clock.displayValue` field for the drive containing this play. |
| `drive.start.text` | String | ESPN's `start.text` field for the drive containing this play. |
| `drive.end.period.number` | Int64 | ESPN's `end.period.number` field for the drive containing this play. |
| `drive.end.period.type` | String | ESPN's `end.period.type` field for the drive containing this play. |
| `drive.end.yardLine` | Int64 | ESPN's `end.yardLine` field for the drive containing this play. |
| `drive.end.clock.displayValue` | String | ESPN's `end.clock.displayValue` field for the drive containing this play. |
| `seasonType` | Int64 | ESPN season type for the game (2 = regular season, 3 = postseason). |
| `week` | Int64 | Game week of the season. |
| `status_type_completed` | Boolean | True when ESPN's game status is marked as completed. |
| `homeTeamId` | Int64 | ESPN's home-team Id for the game, stamped on every play. |
| `awayTeamId` | Int64 | ESPN's away-team Id for the game, stamped on every play. |
| `homeFinalScore` | Int64 | Final score of the home team from the ESPN game header, repeated on every play of the game; the processing step checks the running score at the last play against it. |
| `awayFinalScore` | Int64 | Final score of the away team from the ESPN game header, repeated on every play of the game; the processing step checks the running score at the last play against it. |
| `homeTeamName` | String | ESPN's home-team Name for the game, stamped on every play. |
| `awayTeamName` | String | ESPN's away-team Name for the game, stamped on every play. |
| `homeTeamMascot` | String | ESPN's home-team Mascot for the game, stamped on every play. |
| `awayTeamMascot` | String | ESPN's away-team Mascot for the game, stamped on every play. |
| `homeTeamAbbrev` | String | ESPN's home-team Abbrev for the game, stamped on every play. |
| `awayTeamAbbrev` | String | ESPN's away-team Abbrev for the game, stamped on every play. |
| `homeTeamNameAlt` | String | ESPN's home-team NameAlt for the game, stamped on every play. |
| `awayTeamNameAlt` | String | ESPN's away-team NameAlt for the game, stamped on every play. |
| `gameSpread` | Float64 | Point spread used as an input to the win-probability model. |
| `homeFavorite` | Boolean | True when the home team was favored by the spread. |
| `gameSpreadAvailable` | Boolean | True when gameSpread / homeFavorite are a market line, False when no line was found and they are the neutral default model inputs. |
| `overUnder` | Float64 | Over/under total used as a model input. |
| `homeTeamSpread` | Float64 | ESPN's home-team Spread for the game, stamped on every play. |
| `clock.minutes` | Int64 | Minutes remaining on the game clock at the play. |
| `clock.seconds` | Int64 | Seconds component of the game clock at the play. |
| `lag_half` | Int64 | Value of half on the previous play, used for sequence-aware derivations. |
| `lead_half` | Int64 | Value of half on the next play, used for sequence-aware derivations. |
| `start.TimeSecsRem` | Int64 | Seconds remaining in the half from ESPN's clock stamp for this play, which is the end-of-play time in 2005 and 2007+ (the snap time in 2004 and most of 2006); tops out at 1800. |
| `start.adj_TimeSecsRem` | Int64 | ESPN's `adj_TimeSecsRem` value for the play state at the start of the play. |
| `lead_text` | String | Value of text on the next play, used for sequence-aware derivations. |
| `lead_start_team` | String | Value of start_team on the next play, used for sequence-aware derivations. |
| `lead_start_yardsToEndzone` | Int64 | Value of start_yardsToEndzone on the next play, used for sequence-aware derivations. |
| `lead_start_down` | Int64 | Value of start_down on the next play, used for sequence-aware derivations. |
| `lead_start_distance` | Int64 | Value of start_distance on the next play, used for sequence-aware derivations. |
| `lead_scoringPlay` | Boolean | Value of scoringPlay on the next play, used for sequence-aware derivations. |
| `text_dupe` | Boolean | Always False in the emitted frame -- the duplicate-row filter it gates runs before the column is returned, so it marks nothing and is retained only for schema stability. |
| `end_state_missing` | Boolean | Flag that ESPN's end-of-play state (end.team.id) was absent and the end state was imputed. |
| `start.pos_team.id` | Int64 | ESPN's `pos_team.id` value for the play state at the start of the play. |
| `start.def_pos_team.id` | Int64 | ESPN's `def_pos_team.id` value for the play state at the start of the play. |
| `end.def_pos_team.id` | Int64 | ESPN's `def_pos_team.id` value for the play state at the end of the play. |
| `end.pos_team.id` | Int64 | ESPN's `pos_team.id` value for the play state at the end of the play. |
| `start.pos_team.name` | String | ESPN's `pos_team.name` value for the play state at the start of the play. |
| `start.def_pos_team.name` | String | ESPN's `def_pos_team.name` value for the play state at the start of the play. |
| `end.pos_team.name` | String | ESPN's `pos_team.name` value for the play state at the end of the play. |
| `end.def_pos_team.name` | String | ESPN's `def_pos_team.name` value for the play state at the end of the play. |
| `start.is_home` | Boolean | ESPN's `is_home` value for the play state at the start of the play. |
| `end.is_home` | Boolean | ESPN's `is_home` value for the play state at the end of the play. |
| `homeTimeoutCalled` | Boolean | True when the home team called a timeout on the play. |
| `awayTimeoutCalled` | Boolean | True when the away team called a timeout on the play. |
| `end.homeTeamTimeouts` | Int64 | ESPN's `homeTeamTimeouts` value for the play state at the end of the play. |
| `end.awayTeamTimeouts` | Int64 | ESPN's `awayTeamTimeouts` value for the play state at the end of the play. |
| `start.homeTeamTimeouts` | Int64 | ESPN's `homeTeamTimeouts` value for the play state at the start of the play. |
| `start.awayTeamTimeouts` | Int64 | ESPN's `awayTeamTimeouts` value for the play state at the start of the play. |
| `end.TimeSecsRem` | Int64 | Seconds remaining in the half carried as this play's end state; currently the preceding row's clock stamp. |
| `end.adj_TimeSecsRem` | Int64 | ESPN's `adj_TimeSecsRem` value for the play state at the end of the play. |
| `start.posTeamTimeouts` | Int64 | ESPN's `posTeamTimeouts` value for the play state at the start of the play. |
| `start.defPosTeamTimeouts` | Int64 | ESPN's `defPosTeamTimeouts` value for the play state at the start of the play. |
| `end.posTeamTimeouts` | Int64 | ESPN's `posTeamTimeouts` value for the play state at the end of the play. |
| `end.defPosTeamTimeouts` | Int64 | ESPN's `defPosTeamTimeouts` value for the play state at the end of the play. |
| `firstHalfKickoffTeamId` | Int64 | ESPN id of the team that kicked the opening kickoff (it receives the second-half kickoff), one value per game. |
| `start.yard` | Int64 | ESPN's `yard` value for the play state at the start of the play. |
| `end.yard` | Int64 | ESPN's `yard` value for the play state at the end of the play. |
| `lag_scoringPlay` | Boolean | Value of scoringPlay on the previous play, used for sequence-aware derivations. |
| `down_1` | Boolean | True when it is 1st down at the start of the play. |
| `down_2` | Boolean | True when it is 2nd down at the start of the play. |
| `down_3` | Boolean | True when it is 3rd down at the start of the play. |
| `down_4` | Boolean | True when it is 4th down at the start of the play. |
| `down_1_end` | Boolean | True when it is 1st down at the end of the play. |
| `down_2_end` | Boolean | True when it is 2nd down at the end of the play. |
| `down_3_end` | Boolean | True when it is 3rd down at the end of the play. |
| `down_4_end` | Boolean | True when it is 4th down at the end of the play. |
| `td_check` | Boolean | Internal flag used while reconciling whether the play produced a touchdown. |
| `forced_fumble` | Boolean | True when the defense forced a fumble on the play. |
| `is_home` | Boolean | True when the team in possession (`pos_team`) is the home team. |
| `lag_HA_score_diff` | Int64 | Value of HA_score_diff on the previous play, used for sequence-aware derivations. |
| `HA_score_diff` | Int64 | Home score minus away score for the play. |
| `net_HA_score_pts` | Int64 | Net points the play added to the home-minus-away score margin. |
| `H_score_diff` | Int64 | Home team's score minus the away team's, from the home perspective. |
| `A_score_diff` | Int64 | Away team's score minus the home team's, from the away perspective. |
| `lag_homeScore` | Int64 | Value of homeScore on the previous play, used for sequence-aware derivations. |
| `lag_awayScore` | Int64 | Value of awayScore on the previous play, used for sequence-aware derivations. |
| `start.homeScore` | Int64 | Home team's score at the start of the play -- the previous play's repaired `homeScore` (0 on the first play). |
| `start.awayScore` | Int64 | Away team's score at the start of the play -- the previous play's repaired `awayScore` (0 on the first play). |
| `end.homeScore` | Int64 | Home team's score at the end of the play -- the repaired `homeScore` (not the raw ESPN value). |
| `end.awayScore` | Int64 | Away team's score at the end of the play -- the repaired `awayScore` (not the raw ESPN value). |
| `start.pos_team_score` | Int64 | ESPN's `pos_team_score` value for the play state at the start of the play. |
| `start.def_pos_team_score` | Int64 | ESPN's `def_pos_team_score` value for the play state at the start of the play. |
| `start.pos_score_diff` | Int64 | ESPN's `pos_score_diff` value for the play state at the start of the play. |
| `end.pos_team_score` | Int64 | ESPN's `pos_team_score` value for the play state at the end of the play. |
| `end.def_pos_team_score` | Int64 | ESPN's `def_pos_team_score` value for the play state at the end of the play. |
| `end.pos_score_diff` | Int64 | ESPN's `pos_score_diff` value for the play state at the end of the play. |
| `start.pos_team_receives_2H_kickoff` | Boolean | ESPN's `pos_team_receives_2H_kickoff` value for the play state at the start of the play. |
| `end.pos_team_receives_2H_kickoff` | Boolean | ESPN's `pos_team_receives_2H_kickoff` value for the play state at the end of the play. |
| `penalty_in_text` | Boolean | True when the play description mentions a penalty. |
| `penalty_count` | Int64 | Number of penalties flagged on the play (0-4 observed). |
| `penalty_declined_count` | Int64 | Number of the flagged penalties that were declined. |
| `penalty_all_declined` | Boolean | Whether every penalty flagged on the play was declined. |
| `penalty_enforcement` | String | How the penalty was resolved: one of no_play, declined, offsetting, negating_foul, play_stands, unknown. |
| `penalty_negated_play` | Boolean | Whether the penalty negated the play's result. |
| `pass_breakup` | Boolean | True when a defender broke up the pass. |
| `pass_depth` | String | Thrown-pass depth parsed from ESPN play text ("short" or "deep"); null when the text omits it (sacks, screens, pre-2025 text). |
| `pass_direction` | String | Pass direction parsed from ESPN play text ("left", "middle", or "right"); null when the text omits it. |
| `rush_direction` | String | Rush direction parsed from ESPN play text ("left", "middle", or "right"); null when the text omits it. |
| `qb_hurry` | Boolean | Whether ESPN's play text says the quarterback was hurried into the throw ("hurried by ..."). It records hurried incompletions, not every pressure: on 2026 FBS Weeks 1-12 it is on 8.6% of dropbacks (7.7-9.7% by conference), 21.8% of incompletions, 1.0% of completions and 2.8% of sacks, and 236 of 1,517 FBS defense-games have none. A count of it is a floor, not a pressure rate. |
| `fg_attempt` | Boolean | True when the play was a field-goal attempt. |
| `pos_unit` | String | Unit on the field for the team in possession, for example "Offense" or "Punt Offense". |
| `def_pos_unit` | String | Unit on the field for the other team, for example "Defense" or "Punt Return". |
| `sp` | Boolean | True on a special teams play (kickoff, punt or field goal attempt). |
| `play` | Boolean | Binary flag indicating the row is a counted play (excludes end markers/timeouts/penalties). |
| `cleaned_text` | String | Play description with overturned-call prefixes stripped; the text the name and team extractors run against. |
| `kneel_down` | Boolean | Whether the play is an offensive kneel, from explicit kneel text plus an end-of-half TEAM-rush heuristic. |
| `scrimmage_play` | Boolean | True when the play is a play from scrimmage rather than a special-teams or administrative row. |
| `pos_score_diff_end` | Int64 | Score differential from the possessing team's perspective at the end of the play. |
| `fumble_lost` | Boolean | True when a fumble on the play was lost to the other team. |
| `fumble_recovered` | Boolean | True when a fumble on the play was recovered. |
| `field_goal_result` | String | Outcome of the field goal attempt on the play, recorded as made or missed. |
| `extra_point_result` | String | Result of the extra point kick after the touchdown on the play: `good`, `blocked` or `failed`. Null when there was no kick or ESPN labels no kick on the play. |
| `two_point_conv_result` | String | String result of the two-point conversion attempt: success, failure, or safety (touchback in the defensive end zone). |
| `defensive_two_point_attempt` | Boolean | True when the defense returned a conversion try for two points. Only successful returns are flagged, so it always equals `defensive_two_point_conv`. |
| `defensive_two_point_conv` | Boolean | True when the defense scored two points by returning the offense's conversion try. |
| `yds_punted_source` | String | Provenance of yds_punted: "text" when the value was present before the special-teams derivation step (parsed from the play text, or set by a flag convention such as a blocked punt's 0), "derived" when that step filled it from field position, null when there is no value. |
| `yds_kickoff_source` | String | Provenance of yds_kickoff: "text" when the value was present before the special-teams derivation step (parsed from the play text, or set by a flag convention such as a blocked punt's 0), "derived" when that step filled it from field position, null when there is no value. |
| `yds_punt_return_source` | String | Provenance of yds_punt_return: "text" when the value was present before the special-teams derivation step (parsed from the play text, or set by a flag convention such as a blocked punt's 0), "derived" when that step filled it from field position, null when there is no value. |
| `air_yardsToEndzone` | Int64 | Yards to the endzone at the catch spot, parsed from the 2025+ vendor catch-spot text; null before 2025 or when unresolvable. |
| `air_yards` | Int64 | Yards the pass traveled in the air relative to the line of scrimmage, negative when targeted behind it. |
| `yards_after_catch` | Int64 | Yards the receiver gained after catching the pass. |
| `kickoff_return_player_name` | String | Name of the player returning the kickoff, when the play was returned. |
| `punt_return_player_name` | String | Name of the player returning the punt, when the punt was returned. |
| `xp_attempt` | Boolean | Whether an extra-point kick was attempted on the play. |
| `xp_made` | Boolean | Whether the extra-point kick was successful. |
| `xp_kicker_player_name` | String | Name of the kicker attempting the extra point. |
| `kicking_team` | Int64 | Team id of the kicking team on kickoff, punt, and field-goal plays. |
| `return_team` | Int64 | Team id of the returning side; set on interception, fumble, kickoff, punt, and blocked-kick returns. |
| `fumble_or_muff` | Boolean | Whether the play includes a fumble or a muffed kick or punt (widened beyond ESPN's fumble play types). |
| `recovery_team` | Int64 | Team id parsed from the play text as recovering the fumble or muff. |
| `recovery_team_2` | Int64 | Team id of the second recovery in a multi-recovery scramble, parsed from the play text. |
| `penalty_spot_yardline` | Int64 | Yard line (0-50) at which the penalty was spotted. |
| `penalty_spot_side` | String | Side of the field the penalty was spotted on: 'home', 'away' or 'mid' (midfield). |
| `penalty_spot_yardsToEndzone` | Int64 | Yards from the penalty spot to the end zone (0-100). |
| `fumbling_team` | Int64 | Team id of the side that fumbled or muffed the ball, parsed from the play text. |
| `int_turnover` | Boolean | Whether the play is an interception giveaway. |
| `pos_fumble_lost` | Boolean | Whether the possession team fumbled and lost the ball. |
| `def_fumble_lost` | Boolean | Whether the defending team (e.g. a returner after a takeaway) fumbled and lost the ball back. |
| `is_pos_team_turnover` | Boolean | Whether the possession team committed a giveaway (interception or fumble lost). |
| `is_def_pos_team_turnover` | Boolean | Whether the defending team gave the ball back via a lost fumble. |
| `is_turnover` | Boolean | True when the play is a giveaway-based turnover (interception thrown or fumble lost); blocked kicks recovered by the defense are carried by the blocked-kick fields instead. |
| `turnover_team` | Int64 | Team id charged with the giveaway on the play. |
| `is_st_turnover` | Boolean | Whether the giveaway happened on a special-teams play (kick or punt snap, or a return). |
| `is_blocked_punt_turnover` | Boolean | Blocked-punt possession loss (blocked-punt TD, or the defense recovered); kept out of is_turnover to match ESPN's giveaway-only box. |
| `is_blocked_fg_turnover` | Boolean | Blocked-field-goal possession loss (blocked-FG TD, or the defense recovered); kept out of is_turnover to match ESPN's giveaway-only box. |
| `sack_team` | Int64 | Team id credited with the sack (the defense). |
| `interception_team` | Int64 | Team id credited with the interception (the defense). |
| `pass_breakup_team` | Int64 | Team id credited with the pass breakup (the defense). |
| `forced_fumble_team` | Int64 | Team id credited with forcing the fumble -- the side opposite the fumbling player (the covering team on returns). |
| `fumble_recovery_team` | Int64 | Team id that recovered the fumble or muff, from parsed text with a giveaway / own-recovery fallback. |
| `punt_return_team` | Int64 | Team id of the punt-returning side. |
| `kick_return_team` | Int64 | Team id of the kick-returning side. |
| `fg_team` | Int64 | Team id attempting the field goal (the kicking team). |
| `punt_team` | Int64 | Team id punting the ball (the kicking team). |
| `penalized_team` | Int64 | Team id the penalty was assessed against, from the home/away text resolver with a foul-direction fallback. |
| `penalty_yards_signed` | Int64 | yds_penalty as an integer, 0 when none -- signed by the fouling side in the offense's frame (positive when penalized_team is the defense, negative when it is the offense). |
| `penalty_side` | String | Which side committed the penalty -- 'off' (offense) or 'def' (defense). |
| `penalty_yards_net` | Int64 | Net yardage assessed for the penalty, signed relative to the possession team (observed -25 to 25). |
| `penalty_team_id` | Int64 | Team id of the side that committed the penalty. |
| `new_down` | Int64 | Down after the play, including any penalty enforcement. |
| `new_distance` | Int64 | Distance to go after the play, including any penalty enforcement. |
| `under_2` | Boolean | Whether the play began with two minutes or less remaining in the half. |
| `goal_to_go` | Boolean | True when the play is a goal-to-go situation, with the goal line as the line to gain. |
| `stopped_run` | Boolean | True on a rush (any play type the processor counts as a rush, not a kneel) that gained two or fewer yards; a rushing touchdown of one or two yards counts. |
| `opportunity_run` | Boolean | True when a rush reached 4 yards -- the carries on which the blocking did its job. Matches cfbfastR's espn_cfb_15 definition. Assets published before the 2026-08 fix carry the inverted (4 yards or fewer) flag. |
| `highlight_run` | Boolean | True when the rush gained 8 or more yards. |
| `adj_rush_yardage` | Int64 | Rushing yards capped at 10, the input to the line-yards decomposition. Assets published before the 2026-10 line-yards fix cap at 8. |
| `line_yards` | Float64 | Yards credited to the offensive line on a rush, on the standard adjusted-line-yards band: 1.2x the yardage on a loss, all of yards 0-4, half of each yard from 5 to 10, and nothing beyond 10 (a 7-yard ceiling). Line, second-level and open-field yards sum to the carry on every gain. Assets published before the 2026-10 line-yards fix carry the old band (all of yards 0-3, half of 4-8, a 5.5-yard ceiling). |
| `second_level_yards` | Float64 | The ball carrier's half of yards 5-10 of a rush (the line takes the other half); 0 on carries of 4 yards or fewer. Assets published before the 2026-10 line-yards fix carry the old band here: half of yards 4-8 in college football, half of yards 5-8 in the NFL (where the old parts came up half a yard short of the carry). |
| `open_field_yards` | Int64 | Rushing yards gained beyond 10, credited to the ball carrier rather than the line. Assets published before the 2026-10 line-yards fix count the yards beyond 8. |
| `highlight_yards` | Float64 | Second-level plus open-field yards -- the yardage credited to the carrier. |
| `opp_highlight_yards` | Float64 | Highlight yards earned on opportunity runs, isolating carrier production on carries where the blocking succeeded. Assets published before the 2026-08 fix are identically 0 here, because the inverted opportunity_run gate could never co-occur with non-zero highlight yards. |
| `short_rush_success` | Boolean | True when a short-yardage rush gained the yardage needed. |
| `short_rush_attempt` | Boolean | True when the play is a rush in a short-yardage situation. |
| `early_down` | Boolean | True when the play is a scrimmage play on first or second down. |
| `late_down` | Boolean | True when the play is a scrimmage play on third or fourth down. |
| `power_rush_attempt` | Boolean | True when the play is a short-yardage power rushing attempt. |
| `power_rush_success` | Boolean | True when a power rushing attempt gained the yardage needed. |
| `early_down_pass` | Boolean | True when the play is a pass on an early down. |
| `early_down_rush` | Boolean | True when the play is a rush on an early down. |
| `late_down_pass` | Boolean | True when the play is a pass on a late down. |
| `late_down_rush` | Boolean | True when the play is a rush on a late down. |
| `standard_down` | Boolean | True when the offense is on schedule for the series -- first down, second down needing fewer than 8, or third/fourth down needing fewer than 5. |
| `passing_down` | Boolean | True when the offense is behind schedule for the series -- second down needing 8 or more, or third/fourth down needing 5 or more. |
| `TFL` | Boolean | True when the play was a tackle for loss. |
| `TFL_pass` | Boolean | True when the play was a tackle for loss on a pass play (a sack). |
| `TFL_rush` | Boolean | True when the play was a tackle for loss on a rush play. |
| `havoc` | Boolean | True when the defense disrupted the play: a pass breakup, tackle for loss, interception or forced fumble. |
| `first_down_yards` | Boolean | Whether the play gained enough yardage to earn a first down. |
| `first_down_penalty` | Boolean | True when the play produced a first down via penalty. |
| `first_down_earned` | Boolean | Whether the play earned a first down, by yards or by penalty. |
| `start.pos_team_spread` | Float64 | ESPN's `pos_team_spread` value for the play state at the start of the play. |
| `start.elapsed_share` | Float64 | ESPN's `elapsed_share` value for the play state at the start of the play. |
| `start.spread_time` | Float64 | ESPN's `spread_time` value for the play state at the start of the play. |
| `end.pos_team_spread` | Float64 | ESPN's `pos_team_spread` value for the play state at the end of the play. |
| `end.elapsed_share` | Float64 | ESPN's `elapsed_share` value for the play state at the end of the play. |
| `end.spread_time` | Float64 | ESPN's `spread_time` value for the play state at the end of the play. |
| `penalty_assessed_on_kickoff` | Boolean | Whether a penalty was assessed on a kickoff; such plays take the kickoff/touchback win-probability handling. |
| `start.yardsToEndzone.touchback` | Int64 | ESPN's `yardsToEndzone.touchback` value for the play state at the start of the play. |
| `EP_start_touchback` | Float64 | Expected points the offense would have had from a touchback on this play. |
| `EP_start` | Float64 | Expected points for the offense at the start of the play. An overtime snap outside a two-point shootout takes the overtime drive model's P(touchdown) x 7 + P(field goal) x 3 at its down, distance and yards to goal (4.67 at 1st and 10 from the 25), since the EP model reads a clock overtime does not have. |
| `EP_end` | Float64 | Expected points for the offense at the end of the play. In overtime outside a two-point shootout: the drive model at the end state while the offense keeps the ball, the points on a scoring play, 0 when the possession ends without points. |
| `EP_penalty_cf` | Float64 | Counterfactual expected points for the penalty branch -- the EP had the alternative penalty outcome been taken (null unless a penalty decision existed). |
| `penalty_cf_yardsToEndzone` | Int64 | Yards to the end zone in the counterfactual penalty branch. |
| `lag_EP_end` | Float64 | Value of EP_end on the previous play, used for sequence-aware derivations. |
| `EP_between` | Float64 | Change in expected points across the play, before penalty adjustment. |
| `EPA_scrimmage` | Float64 | EPA credited to the play on plays from scrimmage. |
| `EPA_rush` | Float64 | EPA credited to the play on rush plays. |
| `EPA_pass` | Float64 | EPA credited to the play on pass plays. |
| `EPA_explosive` | Boolean | True when the play was explosive. |
| `EPA_non_explosive` | Float64 | EPA credited to the play on non-explosive plays. |
| `EPA_explosive_pass` | Boolean | True when the pass play was explosive. |
| `EPA_explosive_rush` | Boolean | True when the rush play was explosive. |
| `first_down_created` | Boolean | True when the play gave the offense a first down, by yards or by penalty, as ESPN's box counts them: a touchdown counts when it passed the line to gain, a goal-to-go touchdown does not. |
| `EPA_success` | Boolean | True when the play was successful by EPA. |
| `EPA_success_early_down` | Boolean | True when the play on an early down was successful by EPA. |
| `EPA_success_early_down_pass` | Boolean | True when the pass play on an early down was successful by EPA. |
| `EPA_success_early_down_rush` | Boolean | True when the rush play on an early down was successful by EPA. |
| `EPA_success_late_down` | Boolean | True when the play on a late down was successful by EPA. |
| `EPA_success_late_down_pass` | Boolean | True when the pass play on a late down was successful by EPA. |
| `EPA_success_late_down_rush` | Boolean | True when the rush play on a late down was successful by EPA. |
| `EPA_success_standard_down` | Boolean | True when the play on a standard down was successful by EPA. |
| `EPA_success_passing_down` | Boolean | True when the play on a passing down was successful by EPA. |
| `EPA_success_pass` | Boolean | True when the pass play was successful by EPA. |
| `EPA_success_rush` | Boolean | True when the rush play was successful by EPA. |
| `EPA_success_EPA` | Float64 | EPA on successful plays. |
| `EPA_success_standard_down_EPA` | Float64 | EPA on successful plays on a standard down. |
| `EPA_success_passing_down_EPA` | Float64 | EPA on successful plays on a passing down. |
| `EPA_success_pass_EPA` | Float64 | EPA on successful pass plays. |
| `EPA_success_rush_EPA` | Float64 | EPA on successful rush plays. |
| `EPA_middle_8_success` | Boolean | True when the play in the middle eight was successful by EPA. |
| `EPA_middle_8_success_pass` | Boolean | True when the pass play in the middle eight was successful by EPA. |
| `EPA_middle_8_success_rush` | Boolean | True when the rush play in the middle eight was successful by EPA. |
| `EPA_penalty` | Float64 | EPA credited to the play attributable to penalties. |
| `EPA_penalty_direct` | Float64 | EPA attributable directly to the penalty on the play, separated from the EPA of the play itself (observed -11.7 to 8.05; null when no penalty applied). |
| `EPA_sp` | Float64 | EPA credited to the play on special-teams plays. |
| `EPA_fg` | Float64 | EPA credited to the play on field-goal attempts. |
| `EPA_punt` | Float64 | EPA credited to the play on punt plays. |
| `EPA_kickoff` | Float64 | EPA credited to the play on kickoff plays. |
| `start.ExpScoreDiff_touchback` | Float64 | ESPN's `ExpScoreDiff_touchback` value for the play state at the start of the play. |
| `start.ExpScoreDiff` | Float64 | ESPN's `ExpScoreDiff` value for the play state at the start of the play. |
| `start.ExpScoreDiff_Time_Ratio_touchback` | Float64 | ESPN's `ExpScoreDiff_Time_Ratio_touchback` value for the play state at the start of the play. |
| `start.ExpScoreDiff_Time_Ratio` | Float64 | ESPN's `ExpScoreDiff_Time_Ratio` value for the play state at the start of the play. |
| `end.ExpScoreDiff` | Float64 | ESPN's `ExpScoreDiff` value for the play state at the end of the play. |
| `end.ExpScoreDiff_Time_Ratio` | Float64 | ESPN's `ExpScoreDiff_Time_Ratio` value for the play state at the end of the play. |
| `wp_touchback` | Float64 | Win probability the offense would have had starting from a touchback. |
| `wp_before_naive` | Float64 | Pre-snap possession-team win probability from the spread-free (naive) WP model. |
| `wp_touchback_naive` | Float64 | Naive-model win probability for the kickoff-touchback substitute state, used as the pre-snap WP on kickoffs. |
| `wp_after_naive` | Float64 | End-of-play possession-team win probability from the naive model, after the game-logic adjustment chain, which takes the next real play's wp_before_naive restated for this play's team (within a period, or a half of regulation), so a game's wpa_naive telescopes. |
| `def_wp_before_naive` | Float64 | Pre-snap defense win probability under the naive model (1 - wp_before_naive). |
| `home_wp_before_naive` | Float64 | Pre-snap naive win probability mapped to the home team. |
| `away_wp_before_naive` | Float64 | Pre-snap naive win probability mapped to the away team. |
| `lead_wp_before_naive` | Float64 | Next play's pre-snap naive win probability, used in the end-of-half and change-of-possession adjustments. |
| `lead_wp_before2_naive` | Float64 | Pre-snap naive win probability two plays ahead, used where the immediately following row is a non-play. |
| `def_wp_after_naive` | Float64 | End-of-play defense win probability under the naive model. |
| `home_wp_after_naive` | Float64 | End-of-play naive win probability mapped to the home team. |
| `away_wp_after_naive` | Float64 | End-of-play naive win probability mapped to the away team. |
| `wpa_naive` | Float64 | Win probability added on the play under the spread-free (naive) model. |
| `cp` | Float64 | Modeled probability that the pass is completed (0-1). |
| `cp_game_state` | Float64 | Completion probability from the 8-feature game-state booster, scored on every pass play regardless of which model produced cp. On one scale across seasons, so use it (not cp) for anything summed or averaged; null on non-pass plays. |
| `cp_model` | String | Which completion-probability booster scored cp on the play: "air_yards" (the 11-feature model, used where ESPN's play text gives a catch/target spot -- essentially 2025 onward) or "game_state" (the 8-feature model used everywhere else). The two are not on one scale, so group any cpoe aggregate by this column; null on non-pass plays. |
| `cpoe` | Float64 | Completion percentage over expected on the pass, in percentage points: 100 x (completion, 1 or 0, minus `cp`). |
| `era` | Int64 | Rule era used by the models: 0 through 2006, 1 for 2007-2013, 2 for 2014-2020, 3 from 2021. |
| `xpass` | Float64 | Modeled probability that the play is a pass (0-1). |
| `pass_oe` | Float64 | Pass rate over expected on the play, in percentage points: 100 x (pass, 1 or 0, minus `xpass`). |
| `drive_start` | Float64 | Yard line at which the drive began. |
| `drive_stopped` | Boolean | True when the play ended the drive. |
| `drive_play_index` | Int64 | Sequence number of the play within its drive. |
| `drive_offense_plays` | Int64 | Offensive plays run on the drive. |
| `prog_drive_EPA` | Float64 | Cumulative EPA accrued by the drive up to and including this play. |
| `prog_drive_WPA` | Float64 | Cumulative win-probability added by the drive up to and including this play. |
| `drive_offense_yards` | Int64 | Offensive yards gained on the drive. |
| `drive_total_yards` | Int64 | Total yards gained on the drive. |
| `qbr_epa` | Float64 | EPA variant used as an input to the QBR calculation. |
| `weight` | Float64 | Listed weight (lbs). |
| `non_fumble_sack` | Boolean | True when the play was a sack that did not produce a fumble. |
| `sack_epa` | Float64 | EPA credited to the play when it is a sack. |
| `pass_epa` | Float64 | EPA credited to the play when it is a pass. |
| `rush_epa` | Float64 | EPA credited to the play when it is a rush. |
| `pen_epa` | Float64 | EPA attributable to a penalty on the play. |
| `sack_weight` | Float64 | Weighting applied to the sack component of the play. |
| `pass_weight` | Float64 | Weighting applied to the pass component of the play. |
| `rush_weight` | Float64 | Weighting applied to the rush component of the play. |
| `pen_weight` | Float64 | Weighting applied to the penalty component of the play. |
| `action_play` | Boolean | True when the play advanced the game state -- excludes timeouts, end-of-period markers and other non-action rows. |
| `athlete_name` | String | The passer on a pass play or the rusher on a run, spelled as in the play text, so it can differ from passer_player_name and rusher_player_name. |
| `rusher_player_id` | Int64 | ESPN athlete id of the ball carrier: ESPN's participant from 2014, else the text's name matched on the game roster and box score. Null when unmatched, and when the text's first name is neither his, a form of it nor his initial, unless the box score's counts put the plays in his line (Selvin Young is not Vince Young). Every matched player id follows this rule, with two limits, both nearly all 2004-13. Where the text names one player and ESPN's box score credits a teammate, the id follows the box score (about 64 matches, 261 ids). Where nothing proves a nickname, the id stays null (about 178 correct ids, of the about 2,305 this rule leaves null). |
| `passer_player_id` | Int64 | ESPN athlete id of the passer, matched as rusher_player_id is, with the same two limits, and filled with passer_player_name. A play filed as TEAM has a negative team id or null. |
| `receiver_player_id` | Int64 | ESPN athlete id of the targeted receiver. Matched as rusher_player_id is, with the same two limits. |
| `fumble_player_id` | Int64 | ESPN athlete id of the player who fumbled. Matched as rusher_player_id is, with the same two limits. |
| `sack_player_id` | Int64 | ESPN athlete id of the sacker, the first of two on a split sack. Matched as rusher_player_id is, with the same two limits. |
| `sack_player_id2` | Int64 | ESPN athlete id of the second sacker on a split sack (regex fallback for an ESPN sidecar blind spot). Matched as rusher_player_id is, with the same two limits. |
| `interception_player_id` | Int64 | ESPN athlete id of the defender who made the interception. Matched as rusher_player_id is, with the same two limits. |
| `pass_breakup_player_id` | Int64 | ESPN athlete id of the defender credited with the pass breakup. Matched as rusher_player_id is, with the same two limits. |
| `fumble_forced_player_id` | Int64 | ESPN athlete id of the defender who forced the fumble. Matched as rusher_player_id is, with the same two limits. |
| `fumble_recovered_player_id` | Int64 | ESPN athlete id of the player who recovered the fumble. Matched as rusher_player_id is, with the same two limits. |
| `fg_kicker_player_id` | Int64 | ESPN athlete id of the field-goal kicker. Matched as rusher_player_id is, with the same two limits. |
| `punter_player_id` | Int64 | ESPN athlete id of the punter. Matched as rusher_player_id is, with the same two limits. |
| `kickoff_player_id` | Int64 | ESPN athlete id of the player kicking off. An onside kicker ("#91 P.Woodring onside kickoff"), whom the participants feed omits, is matched by name first (as rusher_player_id is, with the same two limits), then as the kicking team's athlete with that jersey and surname. |
| `kickoff_return_player_id` | Int64 | ESPN athlete id of the kickoff returner. A fair catcher, whom the participants feed omits, is matched by name first, then as the receiving team's athlete with the text's jersey and surname. The name match follows rusher_player_id, with the same two limits. |
| `punt_return_player_id` | Int64 | ESPN athlete id of the punt returner. A fair catcher, whom the participants feed omits, is matched by name first, then as the receiving team's athlete with the text's jersey and surname. The name match follows rusher_player_id, with the same two limits. |
| `fg_block_player_id` | Int64 | ESPN athlete id of the player who blocked the field goal. Matched as rusher_player_id is, with the same two limits. |
| `punt_block_player_id` | String | ESPN athlete id of the player who blocked the punt. Matched as rusher_player_id is, with the same two limits. |
| `fg_return_player_id` | String | ESPN athlete id of the player who returned the blocked or missed field goal. Matched as rusher_player_id is, with the same two limits. |
| `punt_block_return_player_id` | String | ESPN athlete id of the player who returned the blocked punt. Matched as rusher_player_id is, with the same two limits. |
| `go_wp` | Float64 | Win probability from going for it on fourth down: conversion-probability-weighted mean of the success and failure states (cfb4th port). |
| `first_down_prob` | Float64 | Modeled probability of converting the fourth down when going for it. |
| `wp_succeed` | Float64 | Mean win probability across yardage outcomes given the fourth-down attempt converts. |
| `wp_fail` | Float64 | Mean win probability given the fourth-down attempt fails. |
| `make_fg_wp` | Float64 | Win probability given the field-goal attempt is made. |
| `miss_fg_wp` | Float64 | Win probability given the field-goal attempt misses. |
| `fg_wp` | Float64 | Make-probability-weighted win probability of attempting the field goal. |
| `punt_wp` | Float64 | Win probability of punting, from the bundled punt-outcome distribution. |
| `go_boost` | Float64 | cfb4th's headline number: 100 * (go_wp - max(fg_wp, punt_wp)), in percentage points. |
| `go_wp_diff` | Float64 | go_wp minus the recommended option's WP (0 when going for it is the recommendation, otherwise <= 0). |
| `fg_wp_diff` | Float64 | fg_wp minus the recommended option's WP (0 when the field goal is the recommendation, otherwise <= 0). |
| `punt_wp_diff` | Float64 | punt_wp minus the recommended option's WP (0 when punting is the recommendation, otherwise <= 0). |
| `fourth_down_recommendation` | String | Max-WP fourth-down choice among "go", "punt", and "field_goal". |
| `two_pt_wp` | Float64 | Win probability of going for two: conversion-probability-weighted mean of the 2-point and 0-point outcomes (cfb4th port). |
| `xp_wp` | Float64 | Win probability of kicking the extra point, weighting the make by the empirical CFB extra-point make rate. |
| `prob_2pt` | Float64 | Two-point conversion probability from the bundled CFB two-point model. |
| `two_pt_recommendation` | String | Point-after recommendation: "go_for_2" when two_pt_wp exceeds xp_wp, otherwise "kick_xp". |
| `two_pt_wp_diff` | Float64 | two_pt_wp minus xp_wp; positive favors going for two. |
| `play_type_canonical` | String | Canonical play type, mapped from the raw play-type label (type.text) through a fixed lookup so play types compare consistently across eras. Null when the raw label is missing or not in the lookup. |
| `play_type_family` | String | Coarse phase family that the canonical play type belongs to (e.g., "administrative" for timeouts). Null when the canonical type is unmapped. |

**Example**

```python
import polars as pl
from sportsdataverse.cfb import add_play_type_canonical

pbp = pl.DataFrame({"type.text": ["Rush", "Pass Reception", "Timeout"]})
out = add_play_type_canonical(pbp)
out.group_by("play_type_family").agg(pl.len())
```

### calculate_cfb_player_stats {#calculate_cfb_player_stats}

`calculate_cfb_player_stats(pbp: 'pl.DataFrame', *, summary_level: 'str' = 'season', season_type: 'str' = 'both', return_as_pandas: 'bool' = False) -> "Union[pl.DataFrame, 'pd.DataFrame']"`

Add up passing, rushing and receiving stats for each college football player from play-by-play.

A sack is not a carry here, unlike in a college box score: the official rushing line is `carries + sacks`
for `rushing_yards + sack_yards`. A play the feed credits to the team and to no player, such as most kneels, is
in `sportsdataverse.cfb.calculate_cfb_team_stats` only.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | Plays from `sportsdataverse.cfb.load_cfb_pbp`, or from `sportsdataverse.cfb.load_cfb_pbp_r` cleaned by `sportsdataverse.cfb.clean_cfb_pbp`. Any subset of plays works. |
| `summary_level` | `str` | `'season'` | `"season"` for one row per player, team and season, or `"game"` for one per game. |
| `season_type` | `str` | `'both'` | `"regular"`, `"postseason"` or `"both"`. 2020's spring games count in the first two too, and all-star games in none. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. Defaults to `False`. |

**Returns**

One row per player, most productive by EPA first. A player with no id in the feed is keyed on the name and has a null `player_id`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season the plays are from. |
| `team_id` | Int64 | ESPN's id of the team on offense. Null for a frame without team ids, such as load_cfb_pbp_r. |
| `team` | String | Name of the player's team, as the play-by-play has it. |
| `player_id` | Int64 | ESPN's athlete id. Null when the feed never gives this player one; the row is then keyed on the name. |
| `player_name` | String | The player's name as the feed spells it most often that season. |
| `games` | Int64 | Games with at least one play credited to the player. |
| `completions` | Int64 | Passes completed. |
| `attempts` | Int64 | Pass attempts: completions, incompletions and interceptions, not sacks. |
| `passing_yards` | Float64 | Yards gained on completed passes. |
| `passing_tds` | Int64 | Touchdown passes thrown. |
| `interceptions` | Int64 | Passes intercepted. The feed names no passer on some, so a season can fall short of the box score. |
| `sacks` | Int64 | Times the passer was sacked on a dropback. |
| `sack_yards` | Float64 | Yards lost to sacks, as a negative number. |
| `passing_first_downs` | Int64 | Completions that gained the distance needed or scored. |
| `passing_epa` | Float64 | Expected points added over all attempts and sacks. |
| `carries` | Int64 | Rushing attempts. Sacks are not carries here; a college box score counts them as rushes. |
| `rushing_yards` | Float64 | Yards gained on carries, sacks left out. |
| `rushing_tds` | Int64 | Rushing touchdowns. |
| `rushing_first_downs` | Int64 | Carries that gained the distance needed or scored. |
| `rushing_epa` | Float64 | Expected points added over all carries. |
| `receptions` | Int64 | Completed passes credited to the player as the receiver. |
| `targets` | Int64 | Passes the feed credits to the player as the target, from its receiver columns or the play text. |
| `receiving_yards` | Float64 | Yards gained on receptions. |
| `receiving_tds` | Int64 | Receiving touchdowns. |
| `receiving_first_downs` | Int64 | Receptions that gained the distance needed or scored. |
| `receiving_epa` | Float64 | Expected points added over all targets. |
| `completion_pct` | Float64 | Completions per attempt, as a 0-1 fraction. |
| `yards_per_attempt` | Float64 | Passing yards per attempt. |
| `passer_rating` | Float64 | NCAA passing efficiency: (8.4 x yards + 330 x touchdowns + 100 x completions - 200 x interceptions) / attempts. |
| `epa_per_dropback` | Float64 | Passing EPA per attempt or sack. |
| `yards_per_carry` | Float64 | Rushing yards per carry, sacks left out. |
| `epa_per_carry` | Float64 | Rushing EPA per carry. |
| `yards_per_reception` | Float64 | Receiving yards per reception. |
| `epa_per_target` | Float64 | Receiving EPA per target. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a needed column is missing, or `summary_level` or `season_type` is not one of the above. |

**Example**

```python
import polars as pl
from sportsdataverse.cfb import calculate_cfb_player_stats, load_cfb_pbp
stats = calculate_cfb_player_stats(load_cfb_pbp([2023]))
print(stats.sort("passing_yards", descending=True).head())

# Game logs from the regular season

logs = calculate_cfb_player_stats(load_cfb_pbp([2023]), summary_level="game", season_type="regular")

# Passers with 200 attempts (one line)

stats.filter(pl.col("attempts") >= 200).sort("passer_rating", descending=True).head()
```

### calculate_cfb_team_stats {#calculate_cfb_team_stats}

`calculate_cfb_team_stats(pbp: 'pl.DataFrame', *, summary_level: 'str' = 'season', season_type: 'str' = 'both', return_as_pandas: 'bool' = False) -> "Union[pl.DataFrame, 'pd.DataFrame']"`

Add up each college football team's offense, and what its defense allowed, from play-by-play.

Only runs and dropbacks count; kicks, punts and returns are left out. `total_yards` is passing plus rushing
with sack losses taken off, as in a box score.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | Plays from `sportsdataverse.cfb.load_cfb_pbp`, or from `sportsdataverse.cfb.load_cfb_pbp_r` cleaned by `sportsdataverse.cfb.clean_cfb_pbp`. Any subset of plays works. |
| `summary_level` | `str` | `'season'` | `"season"` for one row per team and season, or `"game"` for one per game. |
| `season_type` | `str` | `'both'` | `"regular"`, `"postseason"` or `"both"`. 2020's spring games count in the first two too, and all-star games in none. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. Defaults to `False`. |

**Returns**

One row per team, best offense by EPA first. The offense's columns have plain names and the defense's end in `_allowed`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season the plays are from. |
| `team_id` | Int64 | ESPN's team id. Null for a frame without team ids, such as load_cfb_pbp_r. |
| `team` | String | Team name, as the play-by-play has it. |
| `games` | Int64 | Games with at least one run or dropback by either side. |
| `plays` | Int64 | Runs and dropbacks on offense. |
| `epa` | Float64 | Expected points added over all runs and dropbacks. |
| `success_rate` | Float64 | Share of plays with a positive EPA, as a 0-1 fraction. |
| `completions` | Int64 | Passes completed. |
| `attempts` | Int64 | Pass attempts: completions, incompletions and interceptions, not sacks. |
| `passing_yards` | Float64 | Yards gained on completed passes. |
| `passing_tds` | Int64 | Passing touchdowns. |
| `interceptions` | Int64 | Interceptions thrown. |
| `sacks` | Int64 | Times the team's passers were sacked. |
| `sack_yards` | Float64 | Yards lost to sacks, as a negative number. |
| `passing_first_downs` | Int64 | Completions that gained the distance needed or scored. |
| `passing_epa` | Float64 | Expected points added over all attempts and sacks. |
| `carries` | Int64 | Rushing attempts. Sacks are not carries here; a college box score counts them as rushes. |
| `rushing_yards` | Float64 | Yards gained on carries, sacks left out. |
| `rushing_tds` | Int64 | Rushing touchdowns. |
| `rushing_first_downs` | Int64 | Carries that gained the distance needed or scored. |
| `rushing_epa` | Float64 | Expected points added over all carries. |
| `total_yards` | Float64 | Passing plus rushing yards, less the yards lost to sacks. |
| `yards_per_attempt` | Float64 | Passing yards per attempt. |
| `yards_per_carry` | Float64 | Rushing yards per carry, sacks left out. |
| `epa_per_play` | Float64 | EPA per run or dropback. |
| `epa_per_dropback` | Float64 | Passing EPA per attempt or sack. |
| `epa_per_carry` | Float64 | Rushing EPA per carry. |
| `plays_allowed` | Int64 | The same total for opponents against this defense: runs and dropbacks on offense. |
| `epa_allowed` | Float64 | The same total for opponents against this defense: expected points added over all runs and dropbacks. |
| `success_rate_allowed` | Float64 | The same total for opponents against this defense: share of plays with a positive EPA, as a 0-1 fraction. |
| `completions_allowed` | Int64 | The same total for opponents against this defense: passes completed. |
| `attempts_allowed` | Int64 | The same total for opponents against this defense: pass attempts: completions, incompletions and interceptions, not sacks. |
| `passing_yards_allowed` | Float64 | The same total for opponents against this defense: yards gained on completed passes. |
| `passing_tds_allowed` | Int64 | The same total for opponents against this defense: passing touchdowns. |
| `interceptions_allowed` | Int64 | Interceptions made by this defense (thrown by opponents). |
| `sacks_allowed` | Int64 | Sacks made by this defense (the opponents' sacks taken). |
| `sack_yards_allowed` | Float64 | The same total for opponents against this defense: yards lost to sacks, as a negative number. |
| `passing_first_downs_allowed` | Int64 | The same total for opponents against this defense: completions that gained the distance needed or scored. |
| `passing_epa_allowed` | Float64 | The same total for opponents against this defense: expected points added over all attempts and sacks. |
| `carries_allowed` | Int64 | The same total for opponents against this defense: rushing attempts. Sacks are not carries here; a college box score counts them as rushes. |
| `rushing_yards_allowed` | Float64 | The same total for opponents against this defense: yards gained on carries, sacks left out. |
| `rushing_tds_allowed` | Int64 | The same total for opponents against this defense: rushing touchdowns. |
| `rushing_first_downs_allowed` | Int64 | The same total for opponents against this defense: carries that gained the distance needed or scored. |
| `rushing_epa_allowed` | Float64 | The same total for opponents against this defense: expected points added over all carries. |
| `total_yards_allowed` | Float64 | The same total for opponents against this defense: passing plus rushing yards, less the yards lost to sacks. |
| `yards_per_attempt_allowed` | Float64 | The same total for opponents against this defense: passing yards per attempt. |
| `yards_per_carry_allowed` | Float64 | The same total for opponents against this defense: rushing yards per carry, sacks left out. |
| `epa_per_play_allowed` | Float64 | The same total for opponents against this defense: EPA per run or dropback. |
| `epa_per_dropback_allowed` | Float64 | The same total for opponents against this defense: passing EPA per attempt or sack. |
| `epa_per_carry_allowed` | Float64 | The same total for opponents against this defense: rushing EPA per carry. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a needed column is missing, or `summary_level` or `season_type` is not one of the above. |

**Example**

```python
import polars as pl
from sportsdataverse.cfb import calculate_cfb_team_stats, load_cfb_pbp
teams = calculate_cfb_team_stats(load_cfb_pbp([2023]))
print(teams.select("team", "epa_per_play", "epa_per_play_allowed").head())

# Third downs only

pbp = load_cfb_pbp([2023])
calculate_cfb_team_stats(pbp.filter(pl.col("start.down") == 3))

# Best defenses (one line)

teams.filter(pl.col("games") >= 10).sort("epa_per_play_allowed").head()
```
