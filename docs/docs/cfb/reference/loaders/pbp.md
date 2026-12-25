---
title: "CFB dataset loaders — Play-by-play: pbp"
sidebar_label: "Play-by-play: pbp"
sidebar_position: 7
description: "CFB dataset loaders — Play-by-play: pbp — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# CFB dataset loaders — Play-by-play: pbp

## load_cfb_pbp

Release: [espn_cfb_pbp](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_cfb_pbp) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_cfb_pbp/play_by_play_{season}.parquet`

:::caution[Coverage]
ESPN restarts the week number at 1 for the postseason, so week <= N alone pulls bowl and playoff games into a through-week-N cut. Lower-division playoff rounds also run as postseason weeks that overlap the regular-season numbers (2025: D-II and D-III rounds in postseason weeks 13-14, from November 22), while FBS conference championships are regular-season week 15. FCS playoff caveat: ESPN labels the FCS playoff rounds before the semifinals as regular season in most seasons since at least 2014 (all 20 such games in 2024 and 2025; 2025: weeks 14-16), so season_type == 'regular' keeps them; is_postseason marks them where the schedule's notes name the round, which they do not in 2016-2018 (blank notes) or for a few games in 2008, 2013 and 2014. For a through-week-N cut, filter season_type in ('regular', 'spring_regular') (spring_regular is 2020's spring season) and is_postseason == False first. season_type and season_type_id are load_cfb_schedule's columns, joined on game_id at load; a game the schedule lacks takes the label of the play-by-play's own seasonType. is_postseason is True for a postseason season type or a game whose schedule notes name the FCS, Division II or Division III championship bracket.
:::

### Returns {#load_cfb_pbp-returns}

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
| `half` | Int64 | Half of the game: 1 or 2. Overtime counts as 2. |
| `period` | Int64 | Period (quarter) number. |
| `down` | Int64 | Down of the play, 1 to 4; 0 or -1 on plays without a down, such as kickoffs. |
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
| `yds_punt_gained` | Int64 | ESPN's yardage for the punt play (its `statYardage`). When the punt is returned this is the return yardage, so it is not the net punting distance. |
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
| `int_td` | Boolean | True when the play had both an interception and a touchdown. |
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
| `id` | Int64 | ESPN play id, unique to each play. |
| `play_id` | Int64 | ESPN play id, the same value as id as an Int64, under the name the game-story and win-probability frames use; sdv-py adds it at load when the release does not ship it. |
| `sequenceNumber` | Int64 | ESPN sequence number of the play within the game, which can differ from `game_play_number`. |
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
| `pointAfterAttempt.id` | Float64 | ESPN identifier for the point-after attempt type on the scoring play. |
| `pointAfterAttempt.text` | String | ESPN description of the point-after attempt and its result. |
| `pointAfterAttempt.abbreviation` | String | ESPN abbreviation of the point-after attempt type; drives the extra-point / two-point result derivation. |
| `pointAfterAttempt.value` | Float64 | Points ESPN credits for the point-after attempt (1.0 made extra point, 2.0 made two-point try). |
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
| `status_type_completed` | Boolean | True when the game's status is completed. |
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
| `overUnderAvailable` | Boolean | True when overUnder is a market total, False when it is the 55.5 default model input (no line, or a spread with no total); never null. An odds_override without the flag reads a market total of exactly 55.5 as False. Null in releases built before 2026-12-15, absent from releases built before the column existed. |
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
| `is_home` | Boolean | True when the team in possession is the home team. |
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
| `qb_hurry_player_name` | String | Player the play text says hurried the throw, as written: "B.Mohr" (2025+) or a full name ("Kalvin Cressel", pre-2014); null on a play without the phrase or whose phrase names no one. Same coverage caveat as qb_hurry: the phrase is on 8.6% of 2026 FBS dropbacks, mostly incompletions. |
| `qb_hurry_player_jersey` | String | Jersey number the play text gives the hurrier ("#94 B.Mohr" -> "94"), as text, else the game roster's or box score's for qb_hurry_player_id; null when neither has one. |
| `qb_hurry_player_id` | Int64 | ESPN athlete id of the hurrier, the defense's player with that jersey and surname in the game roster or box score (98.5% of 2026 FBS hurriers), else a name match on the defense; null when neither finds one. Same coverage caveat as qb_hurry. The name match follows rusher_player_id, with the same two limits. |
| `qb_hurry_player_name2` | String | Second hurrier on a play that names two ("hurried by #8 J.Fedd and #59 J.Lopez"); no play names three. |
| `qb_hurry_player_jersey2` | String | Jersey number of the second hurrier ("... and #59 J.Lopez" -> "59"). |
| `qb_hurry_player_id2` | Int64 | ESPN athlete id of the second hurrier, matched as qb_hurry_player_id. |
| `shotgun` | Int64 | 1 when the play text opens with a shotgun formation ("Shotgun", "No Huddle-Shotgun", or the 2019-era codes "SH," / "SG," / "SHOT," / "SGUN," / "NHSG,"), else 0. Only the vendor text states the formation: every 2026 FBS game (71.3% of plays), 17 of 45 sampled 2025 games and a few earlier ones. ESPN-plain text never does, so a 0 there means unknown, not under center. |
| `no_huddle` | Int64 | 1 when the play text opens with a no-huddle formation ("No Huddle", "No Huddle-Shotgun", or the 2019-era "NH," / "NHSG,"), else 0 (44.9% of 2026 FBS plays). Same caveat as shotgun: a 0 in a text that never states the formation means unknown. |
| `out_of_bounds` | Int64 | 1 when the play text says the ball carrier went out of bounds (", out of bounds at ARK50"), a returner included, as nflfastR's ran / pushed / sacked ob; a kick that went out is punt_oob / kickoff_oob, not this, else 0. |
| `penalty_from_yardline` | Int64 | Spot the penalty was enforced from ("10 yards from UCF37 to UCF27" -> UCF37), as yards from the end zone the team with the ball at the snap (start.pos_team) is going toward, 0-100. The "to" spot is penalty_spot_yardsToEndzone, in the same convention. Vendor text only (7.0% of 2026 FBS plays): ESPN-plain text gives the "to" spot alone. Null when the side code matches neither team. |
| `int_spot_yardline` | Int64 | Spot of the interception ("intercepted by #1 E.Ellis Jr. at MEM15"; "at the LaMon30" in 2005-13), as yards from the throwing offense's target end zone (start.pos_team), 0-100; start.yardsToEndzone minus it is how far downfield the pass was picked. Null when the text gives no spot, as 2014-24 ESPN-plain text ("pass intercepted Dashawn Spears return ...") does not. |
| `replay_or_challenge` | Int64 | 1 when the play text carries a replay review ("under automatic review", "CALL UPHELD", "CALL OVERTURNED. (Original Play: ...)"), else 0 (0.8% of 2026 FBS plays). |
| `replay_or_challenge_result` | String | "reversed" (CALL OVERTURNED), "upheld" (CALL UPHELD or STANDS) or "confirmed" (CALL CONFIRMED) on a reviewed play, and "denied" when the text states no ruling, as nflfastR does; null on a play not reviewed. |
| `holder_player_name` | String | Holder on a field goal or extra point, as the text writes the name without its jersey ("(H: #39 A.Ruggles, LS: #59 M.Allen)" -> "A.Ruggles"; "McCann,Riley" in the Last,First form). Text only, as ESPN's CFB participants have no holder: 5.0% of 2026 FBS plays, and null in ESPN-plain text, which omits the kick crew. |
| `long_snapper_player_name` | String | Long snapper on a field goal or extra point ("LS: #59 M.Allen" -> "M.Allen"), read as holder_player_name is. |
| `text_tackler_1_player_name` | String | First tackler the play text names, from its last parenthesized group before any penalty note, without the jersey ("(#22 L.Overton; #17 L.Brooks)" -> "L.Overton", "(Campbell,Neil)", "(Jonathan Jones)"). Text only, the fallback for plays whose ESPN participants name no tackler; a sack's group (the sacker) and an incompletion's (the pass defender) are not read. On 2026 FBS plays it is filled on 56.8%, and where the participants also name tacklers the count agrees on 99.7%. |
| `text_tackler_2_player_name` | String | Second tackler in the same group ("#17 L.Brooks"); null when the group names one. |
| `text_penalty_player_name` | String | First penalized player the play text names, without the jersey ("PENALTY UCF Holding (#73 H.Tabansi)" -> "H.Tabansi", "LSU Penalty, Personal Foul (Whit Weeks)", "(Norfleet,Trace)"); null on a team foul or a "(5 Yards)" note. Text only, the fallback for plays whose ESPN participants name no penalized player (6.3% of 2026 FBS plays). |
| `qb_spike` | Int64 | Binary indicator (1/0) that the play text says the ball was spiked: the vendor's "pass incomplete, Spike" (from 2023). No other text form marks a spike, so it reads 0 before 2023; null in a season whose release was built before this column (load_cfb_pbp adds it as null until the season is rebuilt). |
| `xp_blocked` | Int64 | Binary indicator (1/0) that a kicked try was blocked, in any of ESPN's wordings: "kick attempt failed ( blocked by #2 J.Mayo)", "PAT kick attempt blocked, blocked by RILEY, Quincy", "(Kason Mullis PAT blocked)", "Extra point by Ben Jones (PU) is blocked", "Blocked PAT returned by ...". A blocked punt or field goal returned for the touchdown is not one, nor a try a penalty wiped out (NO PLAY; the down is replayed). xp_block_player_name is null on that row too. |
| `xp_block_player_name` | String | The player who blocked the kicked try, as a "blocked by" form names the player, without the jersey ("blocked by #9 Z.Saez" gives "Z.Saez"). Null when xp_blocked is 0, on a form that names no blocker ("PAT blocked"), and on a surname alone ("blocked by Wichmann"). |
| `drive_start_transition` | String | How the possession began, in nflverse's vocabulary (KICKOFF, PUNT, INTERCEPTION, FUMBLE, DOWNS, MISSED_FG, BLOCKED_FG, BLOCKED_PUNT, MUFFED_PUNT, ONSIDE_KICK), read from the previous ESPN drive's result (older spellings mapped): a score, the end of a half or a defensive / return touchdown is followed by a KICKOFF; ONSIDE_KICK, MUFFED_PUNT and a return FUMBLE are read from the plays and need the same team to keep the ball. Constant within a drive; null where ESPN states no previous result, outside the vocabulary, and on a college overtime possession. |
| `short_field` | Int64 | Binary indicator (1/0) that the drive began in the opponent's territory after a turnover: an interception, fumble, turnover on downs, blocked kick or muffed punt. Constant within a drive. |
| `after_timeout` | Int64 | Binary indicator (1/0) that this is the first snap after a team timeout, with no down or kick between (an official timeout, the two-minute warning and college's two-minute timeout are not one). |
| `secs_since_prev_snap` | Float64 | Wall-clock seconds since the drive's previous snap, from ESPN's wallclock. Null on a drive's first snap, on a play that is not a snap, where the gap is 0 s, negative or over 15 minutes, right after a 0 s gap, in a game whose wallclock is mostly frozen (CFB 2014-24 often records an update time), and before 2014 (no wallclock). |
| `two_minute_drill` | Int64 | Binary indicator (1/0) that the drive began with 2:00 or less left in the 2nd or 4th quarter, and in the 4th the offense was not ahead. Constant within a drive. |
| `hurry_up` | Int64 | Binary indicator (1/0) that at least half of the drive's snaps were no-huddle. Constant within a drive; null on a game whose feed tags no no-huddle snap (CFB's is partial before 2025; the NFL feeds tag it stadium by stadium, e.g. seven 2010 home teams never). |
| `garbage_time` | Int64 | Binary indicator (1/0) that the margin says the result is settled, Bill Connelly's rule: the margin is above 43 / 37 / 27 / 21 points in the 1st / 2nd / 3rd / 4th quarter (and overtime). |
| `success_yards` | Int64 | Binary indicator (1/0) that a run or pass gained at least 50% of the distance on 1st down, 70% on 2nd, or all of it on 3rd / 4th (or the offense scored; 0 on an interception or lost fumble): the yards-based success rate, beside the EPA-based success flags. A sack counts as a pass. Null on a play that is not a run or pass, a no-play, a kneel-down or a spike, and when the feed lost the run's or sack's yards. |
| `explosive_yards` | Int64 | Binary indicator (1/0) that a run gained 10 or more yards, or a pass 15 or more (the offense's own yards; 0 on an interception or lost fumble). Null on a play that is not a run or pass, a no-play, a kneel-down or a spike, and when the feed lost the run's or sack's yards. |
| `fake_punt` | Int64 | Binary indicator (1/0) that the punt unit ran or passed instead of punting: the NFL's text names the formation ("(Punt formation)"); in CFB the passer or rusher is the punter on 4th down, so a fake field goal by a punter who holds counts here. A botched snap the unit had to run with counts. Null on a play that is not a run or pass, a no-play, a kneel-down or a spike. |
| `fake_fg` | Int64 | Binary indicator (1/0) that the field-goal unit ran or passed instead of kicking: the NFL's text names the formation ("(Field Goal formation)"); in CFB the passer or rusher is the place-kicker on 4th down. A botched snap counts. Null on a play that is not a run or pass, a no-play, a kneel-down or a spike. |
| `fixed_drive` | Int64 | nflfastR's drive number in the game (add_drive_results), shared by both teams: it increments on a real possession change, with nflfastR's PAT / onside / safety cases; in overtime each ESPN drive is its own. |
| `fixed_drive_result` | String | How the fixed drive ended, nflfastR's ladder: Touchdown, Opp touchdown, Field goal, Missed field goal, Safety, Punt, Turnover, Turnover on downs or End of half; null when no play of the drive has an outcome, as on a two-point shootout possession (third overtime on, 2021+) unless it is the game's last (End of half). |
| `series` | Int64 | Series number in the game, by cfbfastR's new_series rule counted from the game's first play: a new series on a half's first play, an ESPN drive change or the play after a first down, read past Timeout / End Period rows, which never start one (ESPN files many mid-drive timeouts under the previous drive's id). ESPN's older feeds (2004 capture) file some kickoffs as their own drive: such a kickoff is a one-play series with a null result. |
| `series_success` | Int64 | Binary indicator (1/0) that the series ended in a first down or a touchdown (nflfastR's add_series_data). |
| `series_result` | String | How the series ended, nflfastR's ladder over its plays: First down, Touchdown, Opp touchdown, Field goal, Missed field goal, Safety, Punt, Turnover, Turnover on downs, QB kneel or End of half; null when no play of the series has an outcome. |
| `passer_player_jersey` | String | Jersey number of the passer, as text: the play text's ("#12 K.Russell" -> "12"), else the game roster's or box score's for passer_player_id; null when neither has one. |
| `passer_player_position` | String | ESPN position abbreviation of the passer ("QB", "WR", "CB", ...): the play participant's position, else the game roster's for passer_player_id. |
| `rusher_player_jersey` | String | Jersey number of the rusher, as text: the play text's ("#12 K.Russell" -> "12"), else the game roster's or box score's for rusher_player_id; null when neither has one. |
| `rusher_player_position` | String | ESPN position abbreviation of the rusher ("QB", "WR", "CB", ...): the play participant's position, else the game roster's for rusher_player_id. |
| `receiver_player_jersey` | String | Jersey number of the receiver, as text: the play text's ("#12 K.Russell" -> "12"), else the game roster's or box score's for receiver_player_id; null when neither has one. |
| `receiver_player_position` | String | ESPN position abbreviation of the receiver ("QB", "WR", "CB", ...): the play participant's position, else the game roster's for receiver_player_id. |
| `fumble_player_jersey` | String | Jersey number of the fumbler, as text: the play text's ("#12 K.Russell" -> "12"), else the game roster's or box score's for fumble_player_id; null when neither has one. |
| `fumble_player_position` | String | ESPN position abbreviation of the fumbler ("QB", "WR", "CB", ...): the play participant's position, else the game roster's for fumble_player_id. |
| `sack_player_jersey` | String | Jersey number of the sacker, as text: the play text's ("#12 K.Russell" -> "12"), else the game roster's or box score's for sack_player_id; null when neither has one. |
| `sack_player_position` | String | ESPN position abbreviation of the sacker ("QB", "WR", "CB", ...): the play participant's position, else the game roster's for sack_player_id. |
| `sack_player_jersey2` | String | Jersey number of the second sacker on a split sack, as text: the play text's ("#12 K.Russell" -> "12"), else the game roster's or box score's for sack_player_id2; null when neither has one. |
| `sack_player_position2` | String | ESPN position abbreviation of the second sacker on a split sack ("QB", "WR", "CB", ...): the play participant's position, else the game roster's for sack_player_id2. |
| `interception_player_jersey` | String | Jersey number of the interceptor, as text: the play text's ("#12 K.Russell" -> "12"), else the game roster's or box score's for interception_player_id; null when neither has one. |
| `interception_player_position` | String | ESPN position abbreviation of the interceptor ("QB", "WR", "CB", ...): the play participant's position, else the game roster's for interception_player_id. |
| `pass_breakup_player_jersey` | String | Jersey number of the defender who broke up the pass, as text: the play text's ("#12 K.Russell" -> "12"), else the game roster's or box score's for pass_breakup_player_id; null when neither has one. |
| `pass_breakup_player_position` | String | ESPN position abbreviation of the defender who broke up the pass ("QB", "WR", "CB", ...): the play participant's position, else the game roster's for pass_breakup_player_id. |
| `fumble_forced_player_jersey` | String | Jersey number of the player who forced the fumble, as text: the play text's ("#12 K.Russell" -> "12"), else the game roster's or box score's for fumble_forced_player_id; null when neither has one. |
| `fumble_forced_player_position` | String | ESPN position abbreviation of the player who forced the fumble ("QB", "WR", "CB", ...): the play participant's position, else the game roster's for fumble_forced_player_id. |
| `fumble_recovered_player_jersey` | String | Jersey number of the fumble recoverer, as text: the play text's ("#12 K.Russell" -> "12"), else the game roster's or box score's for fumble_recovered_player_id; null when neither has one. |
| `fumble_recovered_player_position` | String | ESPN position abbreviation of the fumble recoverer ("QB", "WR", "CB", ...): the play participant's position, else the game roster's for fumble_recovered_player_id. |
| `qb_hurry_player_position` | String | ESPN position abbreviation of the hurrier ("QB", "WR", "CB", ...): the play participant's position, else the game roster's for qb_hurry_player_id. |
| `qb_hurry_player_position2` | String | ESPN position abbreviation of the second hurrier ("QB", "WR", "CB", ...): the play participant's position, else the game roster's for qb_hurry_player_id2. |
| `fg_kicker_player_jersey` | String | Jersey number of the field-goal kicker, as text: the play text's ("#12 K.Russell" -> "12"), else the game roster's or box score's for fg_kicker_player_id; null when neither has one. |
| `fg_kicker_player_position` | String | ESPN position abbreviation of the field-goal kicker ("QB", "WR", "CB", ...): the play participant's position, else the game roster's for fg_kicker_player_id. |
| `punter_player_jersey` | String | Jersey number of the punter, as text: the play text's ("#12 K.Russell" -> "12"), else the game roster's or box score's for punter_player_id; null when neither has one. |
| `punter_player_position` | String | ESPN position abbreviation of the punter ("QB", "WR", "CB", ...): the play participant's position, else the game roster's for punter_player_id. |
| `kickoff_player_jersey` | String | Jersey number of the kickoff kicker, as text: the play text's ("#12 K.Russell" -> "12"), else the game roster's or box score's for kickoff_player_id; null when neither has one. |
| `kickoff_player_position` | String | ESPN position abbreviation of the kickoff kicker ("QB", "WR", "CB", ...): the play participant's position, else the game roster's for kickoff_player_id. |
| `kickoff_return_player_jersey` | String | Jersey number of the kickoff returner, as text: the play text's ("#12 K.Russell" -> "12"), else the game roster's or box score's for kickoff_return_player_id; null when neither has one. |
| `kickoff_return_player_position` | String | ESPN position abbreviation of the kickoff returner ("QB", "WR", "CB", ...): the play participant's position, else the game roster's for kickoff_return_player_id. |
| `punt_return_player_jersey` | String | Jersey number of the punt returner, as text: the play text's ("#12 K.Russell" -> "12"), else the game roster's or box score's for punt_return_player_id; null when neither has one. |
| `punt_return_player_position` | String | ESPN position abbreviation of the punt returner ("QB", "WR", "CB", ...): the play participant's position, else the game roster's for punt_return_player_id. |
| `solo_tackle_1_player_jersey` | String | Jersey number of the solo tackler, as text: the play text's ("#12 K.Russell" -> "12"), else the game roster's or box score's for solo_tackle_1_player_id; null when neither has one. |
| `solo_tackle_1_player_position` | String | ESPN position abbreviation of the solo tackler ("QB", "WR", "CB", ...): the play participant's position, else the game roster's for solo_tackle_1_player_id. |
| `tackle_with_assist_1_player_jersey` | String | Jersey number of the tackler credited with an assisted tackle, as text: the play text's ("#12 K.Russell" -> "12"), else the game roster's or box score's for tackle_with_assist_1_player_id; null when neither has one. |
| `tackle_with_assist_1_player_position` | String | ESPN position abbreviation of the tackler credited with an assisted tackle ("QB", "WR", "CB", ...): the play participant's position, else the game roster's for tackle_with_assist_1_player_id. |
| `assist_tackle_1_player_jersey` | String | Jersey number of the first assisting tackler, as text: the play text's ("#12 K.Russell" -> "12"), else the game roster's or box score's for assist_tackle_1_player_id; null when neither has one. |
| `assist_tackle_1_player_position` | String | ESPN position abbreviation of the first assisting tackler ("QB", "WR", "CB", ...): the play participant's position, else the game roster's for assist_tackle_1_player_id. |
| `assist_tackle_2_player_jersey` | String | Jersey number of the second assisting tackler, as text: the play text's ("#12 K.Russell" -> "12"), else the game roster's or box score's for assist_tackle_2_player_id; null when neither has one. |
| `assist_tackle_2_player_position` | String | ESPN position abbreviation of the second assisting tackler ("QB", "WR", "CB", ...): the play participant's position, else the game roster's for assist_tackle_2_player_id. |
| `tackle_for_loss_1_player_jersey` | String | Jersey number of the first player credited with the tackle for loss, as text: the play text's ("#12 K.Russell" -> "12"), else the game roster's or box score's for tackle_for_loss_1_player_id; null when neither has one. |
| `tackle_for_loss_1_player_position` | String | ESPN position abbreviation of the first player credited with the tackle for loss ("QB", "WR", "CB", ...): the play participant's position, else the game roster's for tackle_for_loss_1_player_id. |
| `tackle_for_loss_2_player_jersey` | String | Jersey number of the second player credited with the tackle for loss, as text: the play text's ("#12 K.Russell" -> "12"), else the game roster's or box score's for tackle_for_loss_2_player_id; null when neither has one. |
| `tackle_for_loss_2_player_position` | String | ESPN position abbreviation of the second player credited with the tackle for loss ("QB", "WR", "CB", ...): the play participant's position, else the game roster's for tackle_for_loss_2_player_id. |
| `penalty_player_jersey` | String | Jersey number of the penalized player, as text: the play text's ("#12 K.Russell" -> "12"), else the game roster's or box score's for penalty_player_id; null when neither has one. |
| `penalty_player_position` | String | ESPN position abbreviation of the penalized player ("QB", "WR", "CB", ...): the play participant's position, else the game roster's for penalty_player_id. |
| `td_player_jersey` | String | Jersey number of the touchdown scorer, as text: the play text's ("#12 K.Russell" -> "12"), else the game roster's or box score's for td_player_id; null when neither has one. |
| `td_player_position` | String | ESPN position abbreviation of the touchdown scorer ("QB", "WR", "CB", ...): the play participant's position, else the game roster's for td_player_id. |
| `two_point_passer_player_jersey` | String | Jersey number of the two-point conversion passer, as text: the play text's ("#12 K.Russell" -> "12"), else the game roster's or box score's for two_point_passer_player_id; null when neither has one. |
| `two_point_passer_player_position` | String | ESPN position abbreviation of the two-point conversion passer ("QB", "WR", "CB", ...): the play participant's position, else the game roster's for two_point_passer_player_id. |
| `two_point_rusher_player_jersey` | String | Jersey number of the two-point conversion rusher, as text: the play text's ("#12 K.Russell" -> "12"), else the game roster's or box score's for two_point_rusher_player_id; null when neither has one. |
| `two_point_rusher_player_position` | String | ESPN position abbreviation of the two-point conversion rusher ("QB", "WR", "CB", ...): the play participant's position, else the game roster's for two_point_rusher_player_id. |
| `two_point_receiver_player_jersey` | String | Jersey number of the two-point conversion receiver, as text: the play text's ("#12 K.Russell" -> "12"), else the game roster's or box score's for two_point_receiver_player_id; null when neither has one. |
| `two_point_receiver_player_position` | String | ESPN position abbreviation of the two-point conversion receiver ("QB", "WR", "CB", ...): the play participant's position, else the game roster's for two_point_receiver_player_id. |
| `xp_kicker_player_jersey` | String | Jersey number of the extra-point kicker, as text: the play text's ("#12 K.Russell" -> "12"), else the game roster's or box score's for xp_kicker_player_id; null when neither has one. |
| `xp_kicker_player_position` | String | ESPN position abbreviation of the extra-point kicker ("QB", "WR", "CB", ...): the play participant's position, else the game roster's for xp_kicker_player_id. |
| `holder_player_id` | Int64 | ESPN athlete id of the holder named in the kick-crew text ("(H: #39 A.Ruggles, LS: #59 M.Allen)"): the kicking team's athlete (the team with the ball on an extra point) with that jersey and surname in the game roster or box score. Null where no single athlete matches, and in ESPN-plain text, which omits the kick crew. |
| `holder_player_jersey` | String | Jersey number of the holder, as text: the play text's ("#12 K.Russell" -> "12"), else the game roster's or box score's for holder_player_id; null when neither has one. |
| `holder_player_position` | String | ESPN position abbreviation of the holder ("QB", "P", "LS", ...): ESPN has no holder participant, so it is the athlete's position as a participant elsewhere in the game, else the game roster's. |
| `long_snapper_player_id` | Int64 | ESPN athlete id of the long snapper named in the kick-crew text ("(H: #39 A.Ruggles, LS: #59 M.Allen)"): the kicking team's athlete (the team with the ball on an extra point) with that jersey and surname in the game roster or box score. Null where no single athlete matches, and in ESPN-plain text, which omits the kick crew. |
| `long_snapper_player_jersey` | String | Jersey number of the long snapper, as text: the play text's ("#12 K.Russell" -> "12"), else the game roster's or box score's for long_snapper_player_id; null when neither has one. |
| `long_snapper_player_position` | String | ESPN position abbreviation of the long snapper ("QB", "P", "LS", ...): ESPN has no long snapper participant, so it is the athlete's position as a participant elsewhere in the game, else the game roster's. |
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
| `field_goal_result` | String | Outcome of the field goal attempt on the play, `made` or `missed`. |
| `extra_point_result` | String | Result of the extra point kick after the touchdown on the play: `good`, `blocked` or `failed`. Null when there was no kick or ESPN labels no kick on the play. |
| `two_point_conv_result` | String | String result of the two-point conversion attempt: success, failure, or safety (touchback in the defensive end zone). |
| `defensive_two_point_attempt` | Boolean | True when the defense returned a conversion try for two points. Only successful returns are flagged, so it always equals `defensive_two_point_conv`. |
| `defensive_two_point_conv` | Boolean | True when the defense scored two points on a conversion try. |
| `yds_punted_source` | String | Provenance of yds_punted: "text" when the value was present before the special-teams derivation step (parsed from the play text, or set by a flag convention such as a blocked punt's 0), "derived" when that step filled it from field position, null when there is no value. |
| `yds_kickoff_source` | String | Provenance of yds_kickoff: "text" when the value was present before the special-teams derivation step (parsed from the play text, or set by a flag convention such as a blocked punt's 0), "derived" when that step filled it from field position, null when there is no value. |
| `yds_punt_return_source` | String | Provenance of yds_punt_return: "text" when the value was present before the special-teams derivation step (parsed from the play text, or set by a flag convention such as a blocked punt's 0), "derived" when that step filled it from field position, null when there is no value. |
| `air_yardsToEndzone` | Int64 | Yards to the endzone at the catch spot, parsed from the 2025+ vendor catch-spot text; null before 2025 or when unresolvable. |
| `air_yards` | Int64 | Yards the pass traveled in the air relative to the line of scrimmage, negative when the target was behind it. |
| `yards_after_catch` | Int64 | Yards the receiver gained after the catch, negative when yardage was lost. |
| `kickoff_return_player_name` | String | Name of the player returning the kickoff, when the play was returned. |
| `punt_return_player_name` | String | Name of the player returning the punt, when the punt was returned. |
| `lateral_play` | Boolean | True when the play's text names a lateral ("lateral to ...", "laterals back to ...", 2004's "took lateral"); 2017-20 texts never name one. |
| `lateral_player_name` | String | The first player to take a lateral on the play, as the text names the player (nflfastR's lateral_receiver); null when there is no lateral or no name was read. |
| `xp_attempt` | Boolean | Whether an extra-point kick was attempted on the play. |
| `xp_made` | Boolean | Whether the extra-point kick was successful. |
| `xp_kicker_player_name` | String | Name of the kicker attempting the extra point. |
| `xp_kicker_player_id` | Int64 | ESPN athlete id of the extra-point kicker (ESPN `patScorer` on the touchdown row's extra point). Null before 2014 and on a no-play. |
| `solo_tackle_1_player_id` | Int64 | ESPN athlete id of the tackler on a play where ESPN names a `tackler` and no `assistedBy`, or the lone sacker. Null before 2014 (no ESPN participants) and on a no-play. |
| `solo_tackle_1_player_name` | String | Name of the tackler on a play where ESPN names a `tackler` and no `assistedBy`, or the lone sacker. Where ESPN names no tackler and no penalty wiped the play out, the name is the play text's (`text_tackler_1/2_player_name`: one name the solo tackler, two the assisting pair) and the id is the tackling team's athlete with the text's jersey and surname, where one matches. Before 2014 (no ESPN participants) only the text's; null on a no-play. |
| `tackle_with_assist_1_player_id` | Int64 | ESPN athlete id of the `tackler` when ESPN also names `assistedBy` (from 2025; ESPN mostly lists the tackler under `assistedBy` too, and there they are left out); null on CFB's usual shared tackle, two `assistedBy` and no `tackler`. Null before 2014 (no ESPN participants) and on a no-play. |
| `tackle_with_assist_1_player_name` | String | Name of the `tackler` when ESPN also names `assistedBy` (from 2025; ESPN mostly lists the tackler under `assistedBy` too, and there they are left out); null on CFB's usual shared tackle, two `assistedBy` and no `tackler`. Null before 2014 (no ESPN participants) and on a no-play. |
| `assist_tackle_1_player_id` | Int64 | ESPN athlete id of the first assisting tackler (ESPN `assistedBy`), or the first sacker on a split sack. Null before 2014 (no ESPN participants) and on a no-play. |
| `assist_tackle_1_player_name` | String | Name of the first assisting tackler (ESPN `assistedBy`), or the first sacker on a split sack. Where ESPN names no tackler and no penalty wiped the play out, the name is the play text's (`text_tackler_1/2_player_name`: one name the solo tackler, two the assisting pair) and the id is the tackling team's athlete with the text's jersey and surname, where one matches. Before 2014 (no ESPN participants) only the text's; null on a no-play. |
| `assist_tackle_2_player_id` | Int64 | ESPN athlete id of the second assisting tackler (ESPN `assistedBy`), or the second sacker on a split sack. Null before 2014 (no ESPN participants) and on a no-play. |
| `assist_tackle_2_player_name` | String | Name of the second assisting tackler (ESPN `assistedBy`), or the second sacker on a split sack. Where ESPN names no tackler and no penalty wiped the play out, the name is the play text's (`text_tackler_1/2_player_name`: one name the solo tackler, two the assisting pair) and the id is the tackling team's athlete with the text's jersey and surname, where one matches. Before 2014 (no ESPN participants) only the text's; null on a no-play. |
| `tackle_for_loss_1_player_id` | Int64 | ESPN athlete id of the player credited with the tackle for loss: the sacker (the first of two on a split sack), or on a rush or reception that lost yards the tackler, else the first assistant. Null before 2014 (no ESPN participants) and on a no-play. |
| `tackle_for_loss_1_player_name` | String | Name of the player credited with the tackle for loss: the sacker (the first of two on a split sack), or on a rush or reception that lost yards the tackler, else the first assistant. Where ESPN names no tackler and no penalty wiped the play out, the name is the play text's (`text_tackler_1/2_player_name`: one name the solo tackler, two the assisting pair) and the id is the tackling team's athlete with the text's jersey and surname, where one matches. Before 2014 (no ESPN participants) only the text's; null on a no-play. |
| `tackle_for_loss_2_player_id` | Int64 | ESPN athlete id of the second player sharing a tackle for loss: the second sacker on a split sack; on a rush or reception that lost yards, the first assistant when ESPN names a `tackler`, else the second assistant. Null before 2014 (no ESPN participants) and on a no-play. |
| `tackle_for_loss_2_player_name` | String | Name of the second player sharing a tackle for loss: the second sacker on a split sack; on a rush or reception that lost yards, the first assistant when ESPN names a `tackler`, else the second assistant. Where ESPN names no tackler and no penalty wiped the play out, the name is the play text's (`text_tackler_1/2_player_name`: one name the solo tackler, two the assisting pair) and the id is the tackling team's athlete with the text's jersey and surname, where one matches. Before 2014 (no ESPN participants) only the text's; null on a no-play. |
| `penalty_player_id` | Int64 | ESPN athlete id of the penalized player (ESPN `penalized`; never more than one a play). Kept on a no-play; null before 2014 and when the flag has no participant. |
| `penalty_player_name` | String | Name of the penalized player: ESPN's `penalized` participant, else the penalty text's (`text_penalty_player_name`: `PENALTY UCF Holding (#73 H.Tabansi)` gives `H.Tabansi`), whose id then stays null. |
| `td_player_id` | Int64 | ESPN athlete id of the player who scored the touchdown (ESPN `scorer`). Null before 2014. |
| `td_player_name` | String | Name of the player who scored the touchdown (ESPN `scorer`). Null before 2014. |
| `two_point_passer_player_id` | Int64 | ESPN athlete id of the passer on the two-point try (ESPN `patPasser`, on the touchdown row). Null before 2014. |
| `two_point_passer_player_name` | String | Name of the passer on the two-point try (ESPN `patPasser`, on the touchdown row). Null before 2014. |
| `two_point_rusher_player_id` | Int64 | ESPN athlete id of the ball carrier on a two-point run (ESPN `patScorer`, on the touchdown row). Null before 2014. |
| `two_point_rusher_player_name` | String | Name of the ball carrier on a two-point run (ESPN `patScorer`, on the touchdown row). Null before 2014. |
| `two_point_receiver_player_id` | Int64 | ESPN athlete id of the receiver ESPN names on a two-point pass (`patScorer`, on the touchdown row). Null before 2014. |
| `two_point_receiver_player_name` | String | Name of the receiver ESPN names on a two-point pass (`patScorer`, on the touchdown row). Null before 2014. |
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
| `sack_team` | Int64 | ESPN team id of the defense, the side a sack is credited to. Filled on every play, not only sacks; filter on `sack`. |
| `interception_team` | Int64 | ESPN team id of the defense, the side an interception is credited to. Filled on every play; filter on `int`. |
| `pass_breakup_team` | Int64 | ESPN team id of the defense, the side a pass breakup is credited to. Filled on every play, not only breakups. |
| `forced_fumble_team` | Int64 | ESPN team id of the side that would be credited with forcing a fumble. Filled on every play; filter on `fumble_vec`. |
| `fumble_recovery_team` | Int64 | Team id that recovered the fumble or muff, from parsed text with a giveaway / own-recovery fallback. |
| `punt_return_team` | Int64 | ESPN team id of the side receiving the kick. Filled on all kicking plays; filter on `punt`. |
| `kick_return_team` | Int64 | ESPN team id of the side receiving the kick. Filled on all kicking plays; filter on `kickoff_play`. |
| `fg_team` | Int64 | ESPN team id of the kicking side. Filled on all kicking plays, not only field goal attempts. |
| `punt_team` | Int64 | ESPN team id of the kicking side. Filled on all kicking plays; filter on `punt`. |
| `penalized_team` | Int64 | Team id the penalty was assessed against, from the home/away text resolver with a foul-direction fallback. |
| `penalty_yards_signed` | Int64 | yds_penalty as an integer, 0 when none -- signed by the fouling side in the offense's frame (positive when penalized_team is the defense, negative when it is the offense). |
| `penalty_side` | String | Which side committed the penalty -- 'off' (offense) or 'def' (defense). |
| `penalty_yards_net` | Int64 | Net yardage assessed for the penalty, signed relative to the possession team (observed -25 to 25). |
| `penalty_team_id` | Int64 | Team id of the side that committed the penalty. |
| `two_point_attempt` | Boolean | True on the offense's two-point try, counted once: its own try row, else the touchdown row it is folded into, else a "Defensive 2pt Conversion" row that names it. A kick returned for two, or a try a penalty wiped out, is not one. |
| `two_point_pass` | Boolean | True on a two-point try ESPN types as a pass (its row type or pointAfterAttempt.text), else whose own words describe a pass or an interception. |
| `two_point_rush` | Boolean | True on a two-point try ESPN types as a rush, else whose own words describe a run; a try that names neither is False in both two_point_pass and two_point_rush. |
| `new_down` | Int64 | Down after the play, including any penalty enforcement. |
| `new_distance` | Int64 | Distance to go after the play, including any penalty enforcement. |
| `under_2` | Boolean | Whether the play began with two minutes or less remaining in the half. |
| `goal_to_go` | Boolean | True when the play was a goal-to-go situation, with the goal line as the line to gain. |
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
| `first_down_penalty` | Boolean | True when a penalty on the play resulted in a first down. |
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
| `qb_epa` | Float64 | nflfastR's qb_epa: EPA, except on a completion the receiver then fumbled away, where the play is re-spotted as if they were tackled at the catch's gain (6 seconds run) and qb_epa is that state's expected points (negated on a turnover on downs) minus EP_start. Null wherever EPA is. |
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
| `weight` | Float64 | Weight the play gets in the QBR average: 0.6 when the team's win probability before the play is below 0.1 or above 0.9, 0.9 when it is 0.1 to 0.2 or 0.8 to 0.9, and 1 otherwise. |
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
| `punt_block_player_id` | Int64 | ESPN athlete id of the player who blocked the punt. Matched as rusher_player_id is, with the same two limits. |
| `fg_return_player_id` | Int64 | ESPN athlete id of the player who returned the blocked or missed field goal. Matched as rusher_player_id is, with the same two limits. |
| `punt_block_return_player_id` | Null | ESPN athlete id of the player who returned the blocked punt. Matched as rusher_player_id is, with the same two limits. |
| `lateral_player_id` | Int64 | ESPN athlete id of lateral_player_name, matched on the offense's roster (else the globally unique name); null when unmatched. Matched as rusher_player_id is, with the same two limits. |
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
| `mediaId` | String | Identifier of the ESPN media item (video clip) attached to the play in ESPN's play feed, passed through as published; null when no clip is attached. |
| `season_type` | String | The game's season-type label from load_cfb_schedule, joined on game_id at load: "regular", "postseason", "offseason" (all-star games), and 2020's "spring_regular" / "spring_postseason". ESPN restarts week at 1 for the postseason, so filter season_type in ("regular", "spring_regular") before a week <= N cut. FCS caveat: ESPN labels the FCS playoff rounds before the semifinals "regular" in most seasons since at least 2014 (all 20 such games in 2024 and 2025), so pair it with is_postseason == False. |
| `season_type_id` | Int64 | load_cfb_schedule's season-type integer for the game (1 preseason, 2 regular, 3 postseason, 4 offseason, 5 and 6 for 2020's spring regular season and postseason), joined on game_id at load. Equals seasonType; a game the schedule lacks takes seasonType's value. |
| `is_postseason` | Boolean | True for a postseason game: a postseason season type (season_type_id 3, or 6 for 2020's spring postseason), or a game whose load_cfb_schedule notes name the FCS (I-AA), Division II or Division III championship bracket. That catches the FCS playoff rounds before the semifinals that ESPN labels season_type "regular" (20 of the 23 FCS bracket games in both 2024 and 2025). Conference title games are False. Null only for a game neither the schedule nor seasonType types. Before 2019 ESPN's notes leave some FCS rounds unnamed (every round in 2016-2018), so those read False. |

```python
load_cfb_pbp(seasons=2024)
```
