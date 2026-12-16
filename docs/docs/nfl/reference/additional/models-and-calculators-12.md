---
title: "NFL — additional Python functions — Models and calculators: get_punt–nfl_adjusted"
sidebar_label: "Models and calculators: get_punt–nfl_adjusted"
sidebar_position: 29
description: "NFL — additional Python functions — Models and calculators: get_punt–nfl_adjusted — function reference in sdv-py, the SportsDataverse Python package."
---
# NFL — additional Python functions — Models and calculators: get_punt–nfl_adjusted

### get_punt_wp {#get_punt_wp}

`get_punt_wp(pbp_df: "Union[pl.DataFrame, 'pd.DataFrame']") -> 'pd.DataFrame'`

Expected win probability of punting on 4th down (nfl4th `get_punt_wp`).

The punt landing distribution (`punt_data`: `yardline_after` / `pct` /
`muff` per `yardline_100`) is joined per play; possession is flipped to
the receiving team, with return-touchdown (`yardline_after == 100`) and muff
(`muff == 1`) recoveries flipping the ball back to the punting team; each
landing spot's ensuing-drive WP is scored and the option value is the
prob-weighted WP from the punting team's perspective.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp_df` | `Union[DataFrame, 'DataFrame']` |  | Play-by-play frame (polars or pandas) of fourth-down situations. |

**Returns**

A pandas copy of `pbp_df` plus `punt_wp`. `punt_wp` is NaN where the punt distribution has no support for the play's `yardline_100` (inside the punting team's own 31, where the table is empty — matching the R reference's left-join NA behavior) or when the WP model is unavailable.

| col_name | type | description |
|---|---|---|
| `play_id` | Float64 | Numeric play id that when used with game_id and drive provides the unique identifier for a single play. |
| `game_id` | String | Ten digit identifier for NFL game. |
| `old_game_id` | String | Legacy NFL game ID. |
| `home_team` | String | The home team. Note that this contains the designated home team for games which no team is playing at home such as Super Bowls or NFL International games. |
| `away_team` | String | String abbreviation for the away team. |
| `season_type` | String | REG or POST indicating if the timeframe belongs to regular or post season. |
| `week` | Int64 | Season week. |
| `posteam` | String | String abbreviation for the team with possession. |
| `posteam_type` | String | String indicating whether the posteam team is home or away. |
| `defteam` | String | String abbreviation for the team on defense. |
| `side_of_field` | String | String abbreviation for which team's side of the field the team with possession is currently on. |
| `yardline_100` | Float64 | Numeric distance in the number of yards from the opponent's endzone for the posteam. |
| `game_date` | String | Date of the game. |
| `quarter_seconds_remaining` | Float64 | Numeric seconds remaining in the quarter. |
| `half_seconds_remaining` | Float64 | Numeric seconds remaining in the half. |
| `game_seconds_remaining` | Float64 | Numeric seconds remaining in the game. |
| `game_half` | String | String indicating which half the play is in, either Half1, Half2, or Overtime. |
| `quarter_end` | Float64 | Binary indicator for whether or not the row of the data is marking the end of a quarter. |
| `drive` | Float64 | Numeric drive number in the game. |
| `sp` | Float64 | Binary indicator for whether or not a score occurred on the play. |
| `qtr` | Float64 | Quarter of the game (5 is overtime). |
| `down` | Float64 | The down for the given play. |
| `goal_to_go` | Float64 | Binary indicator for whether or not the posteam is in a goal down situation. |
| `time` | String | Time at start of play provided in string format as minutes:seconds remaining in the quarter. |
| `yrdln` | String | String indicating the current field position for a given play. |
| `ydstogo` | Float64 | Numeric yards in distance from either the first down marker or the endzone in goal down situations. |
| `ydsnet` | Float64 | Numeric value for total yards gained on the given drive. |
| `desc` | String | Detailed string description for the given play. |
| `play_type` | String | String indicating the type of play: pass (includes sacks), run (includes scrambles), punt, field_goal, kickoff, extra_point, qb_kneel, qb_spike, no_play (timeouts and penalties), and missing for rows indicating end of play. |
| `yards_gained` | Float64 | Numeric yards gained (or lost) by the possessing team, excluding yards gained via fumble recoveries and laterals. |
| `shotgun` | Float64 | Binary indicator for whether or not the play was in shotgun formation. |
| `no_huddle` | Float64 | Binary indicator for whether or not the play was in no_huddle formation. |
| `qb_dropback` | Float64 | Binary indicator for whether or not the QB dropped back on the play (pass attempt, sack, or scrambled). |
| `qb_kneel` | Float64 | Binary indicator for whether or not the QB took a knee. |
| `qb_spike` | Float64 | Binary indicator for whether or not the QB spiked the ball. |
| `qb_scramble` | Float64 | Binary indicator for whether or not the QB scrambled. |
| `pass_length` | String | String indicator for pass length: short or deep. |
| `pass_location` | String | String indicator for pass location: left, middle, or right. |
| `air_yards` | Float64 | Numeric value for distance in yards perpendicular to the line of scrimmage at where the targeted receiver either caught or didn't catch the ball. |
| `yards_after_catch` | Float64 | Numeric value for distance in yards perpendicular to the yard line where the receiver made the reception to where the play ended. |
| `run_location` | String | String indicator for location of run: left, middle, or right. |
| `run_gap` | String | String indicator for line gap of run: end, guard, or tackle |
| `field_goal_result` | String | String indicator for result of field goal attempt: made, missed, or blocked. |
| `kick_distance` | Float64 | Numeric distance in yards for kickoffs, field goals, and punts. |
| `extra_point_result` | String | String indicator for the result of the extra point attempt: good, failed, blocked, safety (touchback in defensive endzone is 1 point apparently), or aborted. |
| `two_point_conv_result` | String | String indicator for result of two point conversion attempt: success, failure, safety (touchback in defensive endzone is 1 point apparently), or return. |
| `home_timeouts_remaining` | Float64 | Numeric timeouts remaining in the half for the home team. |
| `away_timeouts_remaining` | Float64 | Numeric timeouts remaining in the half for the away team. |
| `timeout` | Float64 | Binary indicator for whether or not a timeout was called by either team. |
| `timeout_team` | String | String abbreviation for which team called the timeout. |
| `td_team` | String | String abbreviation for which team scored the touchdown. |
| `td_player_name` | String | String name of the player who scored a touchdown. |
| `td_player_id` | String | Unique identifier of the player who scored a touchdown. |
| `posteam_timeouts_remaining` | Float64 | Number of timeouts remaining for the possession team. |
| `defteam_timeouts_remaining` | Float64 | Number of timeouts remaining for the team on defense. |
| `total_home_score` | Float64 | Score for the home team at the start of the play. |
| `total_away_score` | Float64 | Score for the away team at the start of the play. |
| `posteam_score` | Float64 | Score the posteam at the start of the play. |
| `defteam_score` | Float64 | Score the defteam at the start of the play. |
| `score_differential` | Float64 | Score differential between the posteam and defteam at the start of the play. |
| `posteam_score_post` | Float64 | Score for the posteam at the end of the play. |
| `defteam_score_post` | Float64 | Score for the defteam at the end of the play. |
| `score_differential_post` | Float64 | Score differential between the posteam and defteam at the end of the play. |
| `no_score_prob` | Float64 | Predicted probability of no score occurring for the rest of the half based on the expected points model. |
| `opp_fg_prob` | Float64 | Predicted probability of the defteam scoring a FG next. 'Next' in this context means the next score in the same game half. |
| `opp_safety_prob` | Float64 | Predicted probability of the defteam scoring a safety next. 'Next' in this context means the next score in the same game half. |
| `opp_td_prob` | Float64 | Predicted probability of the defteam scoring a TD next. 'Next' in this context means the next score in the same game half. |
| `fg_prob` | Float64 | Predicted probability of the posteam scoring a FG next. 'Next' in this context means the next score in the same game half. |
| `safety_prob` | Float64 | Predicted probability of the posteam scoring a safety next. 'Next' in this context means the next score in the same game half. |
| `td_prob` | Float64 | Predicted probability of the posteam scoring a TD next. 'Next' in this context means the next score in the same game half. |
| `extra_point_prob` | Float64 | Predicted probability of the posteam scoring an extra point. |
| `two_point_conversion_prob` | Float64 | Predicted probability of the posteam scoring the two point conversion. |
| `ep` | Float64 | Using the scoring event probabilities, the estimated expected points with respect to the possession team for the given play. |
| `epa` | Float64 | Expected points added (EPA) by the posteam for the given play. |
| `total_home_epa` | Float64 | Cumulative total EPA for the home team in the game so far. |
| `total_away_epa` | Float64 | Cumulative total EPA for the away team in the game so far. |
| `total_home_rush_epa` | Float64 | Cumulative total rushing EPA for the home team in the game so far. |
| `total_away_rush_epa` | Float64 | Cumulative total rushing EPA for the away team in the game so far. |
| `total_home_pass_epa` | Float64 | Cumulative total passing EPA for the home team in the game so far. |
| `total_away_pass_epa` | Float64 | Cumulative total passing EPA for the away team in the game so far. |
| `air_epa` | Float64 | EPA from the air yards alone. For completions this represents the actual value provided through the air. For incompletions this represents the hypothetical value that could've been added through the air if the pass was completed. |
| `yac_epa` | Float64 | EPA from the yards after catch alone. For completions this represents the actual value provided after the catch. For incompletions this represents the difference between the hypothetical air_epa and the play's raw observed EPA (how much the incomplete pass cost the posteam). |
| `comp_air_epa` | Float64 | EPA from the air yards alone only for completions. |
| `comp_yac_epa` | Float64 | EPA from the yards after catch alone only for completions. |
| `total_home_comp_air_epa` | Float64 | Cumulative total completions air EPA for the home team in the game so far. |
| `total_away_comp_air_epa` | Float64 | Cumulative total completions air EPA for the away team in the game so far. |
| `total_home_comp_yac_epa` | Float64 | Cumulative total completions yac EPA for the home team in the game so far. |
| `total_away_comp_yac_epa` | Float64 | Cumulative total completions yac EPA for the away team in the game so far. |
| `total_home_raw_air_epa` | Float64 | Cumulative total raw air EPA for the home team in the game so far. |
| `total_away_raw_air_epa` | Float64 | Cumulative total raw air EPA for the away team in the game so far. |
| `total_home_raw_yac_epa` | Float64 | Cumulative total raw yac EPA for the home team in the game so far. |
| `total_away_raw_yac_epa` | Float64 | Cumulative total raw yac EPA for the away team in the game so far. |
| `wp` | Float64 | Estimated win probability for the posteam given the current situation at the start of the given play. |
| `def_wp` | Float64 | Estimated win probability for the defteam. |
| `home_wp` | Float64 | Estimated win probability for the home team. |
| `away_wp` | Float64 | Estimated win probability for the away team. |
| `wpa` | Float64 | Win probability added (WPA) for the posteam. |
| `vegas_wpa` | Float64 | Win probability added (WPA) for the posteam: spread_adjusted model. |
| `vegas_home_wpa` | Float64 | Win probability added (WPA) for the home team: spread_adjusted model. |
| `home_wp_post` | Float64 | Estimated win probability for the home team at the end of the play. |
| `away_wp_post` | Float64 | Estimated win probability for the away team at the end of the play. |
| `vegas_wp` | Float64 | Estimated win probability for the posteam given the current situation at the start of the given play, incorporating pre-game Vegas line. |
| `vegas_home_wp` | Float64 | Estimated win probability for the home team incorporating pre-game Vegas line. |
| `total_home_rush_wpa` | Float64 | Cumulative total rushing WPA for the home team in the game so far. |
| `total_away_rush_wpa` | Float64 | Cumulative total rushing WPA for the away team in the game so far. |
| `total_home_pass_wpa` | Float64 | Cumulative total passing WPA for the home team in the game so far. |
| `total_away_pass_wpa` | Float64 | Cumulative total passing WPA for the away team in the game so far. |
| `air_wpa` | Float64 | WPA through the air (same logic as air_epa). |
| `yac_wpa` | Float64 | WPA from yards after the catch (same logic as yac_epa). |
| `comp_air_wpa` | Float64 | The air_wpa for completions only. |
| `comp_yac_wpa` | Float64 | The yac_wpa for completions only. |
| `total_home_comp_air_wpa` | Float64 | Cumulative total completions air WPA for the home team in the game so far. |
| `total_away_comp_air_wpa` | Float64 | Cumulative total completions air WPA for the away team in the game so far. |
| `total_home_comp_yac_wpa` | Float64 | Cumulative total completions yac WPA for the home team in the game so far. |
| `total_away_comp_yac_wpa` | Float64 | Cumulative total completions yac WPA for the away team in the game so far. |
| `total_home_raw_air_wpa` | Float64 | Cumulative total raw air WPA for the home team in the game so far. |
| `total_away_raw_air_wpa` | Float64 | Cumulative total raw air WPA for the away team in the game so far. |
| `total_home_raw_yac_wpa` | Float64 | Cumulative total raw yac WPA for the home team in the game so far. |
| `total_away_raw_yac_wpa` | Float64 | Cumulative total raw yac WPA for the away team in the game so far. |
| `punt_blocked` | Float64 | Binary indicator for if the punt was blocked. |
| `first_down_rush` | Float64 | Binary indicator for if a running play converted the first down. |
| `first_down_pass` | Float64 | Binary indicator for if a passing play converted the first down. |
| `first_down_penalty` | Float64 | Binary indicator for if a penalty converted the first down. |
| `third_down_converted` | Float64 | Binary indicator for if the first down was converted on third down. |
| `third_down_failed` | Float64 | Binary indicator for if the posteam failed to convert first down on third down. |
| `fourth_down_converted` | Float64 | Binary indicator for if the first down was converted on fourth down. |
| `fourth_down_failed` | Float64 | Binary indicator for if the posteam failed to convert first down on fourth down. |
| `incomplete_pass` | Float64 | Binary indicator for if the pass was incomplete. |
| `touchback` | Float64 | Binary indicator for if a touchback occurred on the play. |
| `interception` | Float64 | Binary indicator for if the pass was intercepted. |
| `punt_inside_twenty` | Float64 | Binary indicator for if the punt ended inside the twenty yard line. |
| `punt_in_endzone` | Float64 | Binary indicator for if the punt was in the endzone. |
| `punt_out_of_bounds` | Float64 | Binary indicator for if the punt went out of bounds. |
| `punt_downed` | Float64 | Binary indicator for if the punt was downed. |
| `punt_fair_catch` | Float64 | Binary indicator for if the punt was caught with a fair catch. |
| `kickoff_inside_twenty` | Float64 | Binary indicator for if the kickoff ended inside the twenty yard line. |
| `kickoff_in_endzone` | Float64 | Binary indicator for if the kickoff was in the endzone. |
| `kickoff_out_of_bounds` | Float64 | Binary indicator for if the kickoff went out of bounds. |
| `kickoff_downed` | Float64 | Binary indicator for if the kickoff was downed. |
| `kickoff_fair_catch` | Float64 | Binary indicator for if the kickoff was caught with a fair catch. |
| `fumble_forced` | Float64 | Binary indicator for if the fumble was forced. |
| `fumble_not_forced` | Float64 | Binary indicator for if the fumble was not forced. |
| `fumble_out_of_bounds` | Float64 | Binary indicator for if the fumble went out of bounds. |
| `solo_tackle` | Float64 | Binary indicator if the play had a solo tackle (could be multiple due to fumbles). |
| `safety` | Float64 | Binary indicator for whether or not a safety occurred. |
| `penalty` | Float64 | Binary indicator for whether or not a penalty occurred. |
| `tackled_for_loss` | Float64 | Binary indicator for whether or not a tackle for loss on a run play occurred. |
| `fumble_lost` | Float64 | Binary indicator for if the fumble was lost. |
| `own_kickoff_recovery` | Float64 | Binary indicator for if the kicking team recovered the kickoff. |
| `own_kickoff_recovery_td` | Float64 | Binary indicator for if the kicking team recovered the kickoff and scored a TD. |
| `qb_hit` | Float64 | Binary indicator if the QB was hit on the play. |
| `rush_attempt` | Float64 | Binary indicator for if the play was a run. |
| `pass_attempt` | Float64 | Binary indicator for if the play was a pass attempt (includes sacks). |
| `sack` | Float64 | Binary indicator for if the play ended in a sack. |
| `touchdown` | Float64 | Binary indicator for if the play resulted in a TD. |
| `pass_touchdown` | Float64 | Binary indicator for if the play resulted in a passing TD. |
| `rush_touchdown` | Float64 | Binary indicator for if the play resulted in a rushing TD. |
| `return_touchdown` | Float64 | Binary indicator for if the play resulted in a return TD. Returns may occur on any of: interception, fumble, kickoff, punt, or blocked kicks. |
| `extra_point_attempt` | Float64 | Binary indicator for extra point attempt. |
| `two_point_attempt` | Float64 | Binary indicator for two point conversion attempt. |
| `field_goal_attempt` | Float64 | Binary indicator for field goal attempt. |
| `kickoff_attempt` | Float64 | Binary indicator for kickoff. |
| `punt_attempt` | Float64 | Binary indicator for punts. |
| `fumble` | Float64 | Binary indicator for if a fumble occurred. |
| `complete_pass` | Float64 | Binary indicator for if the pass was completed. |
| `assist_tackle` | Float64 | Binary indicator for if an assist tackle occurred. |
| `lateral_reception` | Float64 | Binary indicator for if a lateral occurred on the reception. |
| `lateral_rush` | Float64 | Binary indicator for if a lateral occurred on a run. |
| `lateral_return` | Float64 | Binary indicator for if a lateral occurred on a return. Returns may occur on any of: interception, fumble, kickoff, punt, or blocked kicks. |
| `lateral_recovery` | Float64 | Binary indicator for if a lateral occurred on a fumble recovery. |
| `passer_player_id` | String | Unique identifier for the player that attempted the pass. |
| `passer_player_name` | String | String name for the player that attempted the pass. |
| `passing_yards` | Float64 | Numeric yards by the passer_player_name, including yards gained in pass plays with laterals. This should equal official passing statistics. |
| `receiver_player_id` | String | Unique identifier for the receiver that was targeted on the pass. |
| `receiver_player_name` | String | String name for the targeted receiver. |
| `receiving_yards` | Float64 | Numeric yards by the receiver_player_name, excluding yards gained in pass plays with laterals. This should equal official receiving statistics but could miss yards gained in pass plays with laterals. Please see the description of `lateral_receiver_player_name` for further information. |
| `rusher_player_id` | String | Unique identifier for the player that attempted the run. |
| `rusher_player_name` | String | String name for the player that attempted the run. |
| `rushing_yards` | Float64 | Numeric yards by the rusher_player_name, excluding yards gained in rush plays with laterals. This should equal official rushing statistics but could miss yards gained in rush plays with laterals. Please see the description of `lateral_rusher_player_name` for further information. |
| `lateral_receiver_player_id` | String | Unique identifier for the player that received the last(!) lateral on a pass play. |
| `lateral_receiver_player_name` | String | String name for the player that received the last(!) lateral on a pass play. If there were multiple laterals in the same play, this will only be the last player who received a lateral. Please see <https://github.com/mrcaseb/nfl-data/tree/master/data/lateral_yards> for a list of plays where multiple players recorded lateral receiving yards. |
| `lateral_receiving_yards` | Float64 | Numeric yards by the `lateral_receiver_player_name` in pass plays with laterals. Please see the description of `lateral_receiver_player_name` for further information. |
| `lateral_rusher_player_id` | String | Unique identifier for the player that received the last(!) lateral on a run play. |
| `lateral_rusher_player_name` | String | String name for the player that received the last(!) lateral on a run play. If there were multiple laterals in the same play, this will only be the last player who received a lateral. Please see <https://github.com/mrcaseb/nfl-data/tree/master/data/lateral_yards> for a list of plays where multiple players recorded lateral rushing yards. |
| `lateral_rushing_yards` | Float64 | Numeric yards by the `lateral_rusher_player_name` in run plays with laterals. Please see the description of `lateral_rusher_player_name` for further information. |
| `lateral_sack_player_id` | String | Unique identifier for the player that received the lateral on a sack. |
| `lateral_sack_player_name` | String | String name for the player that received the lateral on a sack. |
| `interception_player_id` | String | Unique identifier for the player that intercepted the pass. |
| `interception_player_name` | String | String name for the player that intercepted the pass. |
| `lateral_interception_player_id` | String | Unique identifier for the player that received the lateral on an interception. |
| `lateral_interception_player_name` | String | String name for the player that received the lateral on an interception. |
| `punt_returner_player_id` | String | Unique identifier for the punt returner. |
| `punt_returner_player_name` | String | String name for the punt returner. |
| `lateral_punt_returner_player_id` | String | Unique identifier for the player that received the lateral on a punt return. |
| `lateral_punt_returner_player_name` | String | String name for the player that received the lateral on a punt return. |
| `kickoff_returner_player_name` | String | String name for the kickoff returner. |
| `kickoff_returner_player_id` | String | Unique identifier for the kickoff returner. |
| `lateral_kickoff_returner_player_id` | String | Unique identifier for the player that received the lateral on a kickoff return. |
| `lateral_kickoff_returner_player_name` | String | String name for the player that received the lateral on a kickoff return. |
| `punter_player_id` | String | Unique identifier for the punter. |
| `punter_player_name` | String | String name for the punter. |
| `kicker_player_name` | String | String name for the kicker on FG or kickoff. |
| `kicker_player_id` | String | Unique identifier for the kicker on FG or kickoff. |
| `own_kickoff_recovery_player_id` | String | Unique identifier for the player that recovered their own kickoff. |
| `own_kickoff_recovery_player_name` | String | String name for the player that recovered their own kickoff. |
| `blocked_player_id` | String | Unique identifier for the player that blocked the punt or FG. |
| `blocked_player_name` | String | String name for the player that blocked the punt or FG. |
| `tackle_for_loss_1_player_id` | String | Unique identifier for one of the potential players with the tackle for loss. |
| `tackle_for_loss_1_player_name` | String | String name for one of the potential players with the tackle for loss. |
| `tackle_for_loss_2_player_id` | String | Unique identifier for one of the potential players with the tackle for loss. |
| `tackle_for_loss_2_player_name` | String | String name for one of the potential players with the tackle for loss. |
| `qb_hit_1_player_id` | String | Unique identifier for one of the potential players that hit the QB. No sack as the QB was not the ball carrier. For sacks please see `sack_player` or `half_sack_*_player`. |
| `qb_hit_1_player_name` | String | String name for one of the potential players that hit the QB. No sack as the QB was not the ball carrier. For sacks please see `sack_player` or `half_sack_*_player`. |
| `qb_hit_2_player_id` | String | Unique identifier for one of the potential players that hit the QB. No sack as the QB was not the ball carrier. For sacks please see `sack_player` or `half_sack_*_player`. |
| `qb_hit_2_player_name` | String | String name for one of the potential players that hit the QB. No sack as the QB was not the ball carrier. For sacks please see `sack_player` or `half_sack_*_player`. |
| `forced_fumble_player_1_team` | String | Team of one of the players with a forced fumble. |
| `forced_fumble_player_1_player_id` | String | Unique identifier of one of the players with a forced fumble. |
| `forced_fumble_player_1_player_name` | String | String name of one of the players with a forced fumble. |
| `forced_fumble_player_2_team` | String | Team of one of the players with a forced fumble. |
| `forced_fumble_player_2_player_id` | String | Unique identifier of one of the players with a forced fumble. |
| `forced_fumble_player_2_player_name` | String | String name of one of the players with a forced fumble. |
| `solo_tackle_1_team` | String | Team of one of the players with a solo tackle. |
| `solo_tackle_2_team` | String | Team of one of the players with a solo tackle. |
| `solo_tackle_1_player_id` | String | Unique identifier of one of the players with a solo tackle. |
| `solo_tackle_2_player_id` | String | Unique identifier of one of the players with a solo tackle. |
| `solo_tackle_1_player_name` | String | String name of one of the players with a solo tackle. |
| `solo_tackle_2_player_name` | String | String name of one of the players with a solo tackle. |
| `assist_tackle_1_player_id` | String | Unique identifier of one of the players with a tackle assist. |
| `assist_tackle_1_player_name` | String | String name of one of the players with a tackle assist. |
| `assist_tackle_1_team` | String | Team of one of the players with a tackle assist. |
| `assist_tackle_2_player_id` | String | Unique identifier of one of the players with a tackle assist. |
| `assist_tackle_2_player_name` | String | String name of one of the players with a tackle assist. |
| `assist_tackle_2_team` | String | Team of one of the players with a tackle assist. |
| `assist_tackle_3_player_id` | String | Unique identifier of one of the players with a tackle assist. |
| `assist_tackle_3_player_name` | String | String name of one of the players with a tackle assist. |
| `assist_tackle_3_team` | String | Team of one of the players with a tackle assist. |
| `assist_tackle_4_player_id` | String | Unique identifier of one of the players with a tackle assist. |
| `assist_tackle_4_player_name` | String | String name of one of the players with a tackle assist. |
| `assist_tackle_4_team` | String | Team of one of the players with a tackle assist. |
| `tackle_with_assist` | Float64 | Binary indicator for if there has been a tackle with assist. |
| `tackle_with_assist_1_player_id` | String | Unique identifier of one of the players with a tackle with assist. |
| `tackle_with_assist_1_player_name` | String | String name of one of the players with a tackle with assist. |
| `tackle_with_assist_1_team` | String | Team of one of the players with a tackle with assist. |
| `tackle_with_assist_2_player_id` | String | Unique identifier of one of the players with a tackle with assist. |
| `tackle_with_assist_2_player_name` | String | String name of one of the players with a tackle with assist. |
| `tackle_with_assist_2_team` | String | Team of one of the players with a tackle with assist. |
| `pass_defense_1_player_id` | String | Unique identifier of one of the players with a pass defense. |
| `pass_defense_1_player_name` | String | String name of one of the players with a pass defense. |
| `pass_defense_2_player_id` | String | Unique identifier of one of the players with a pass defense. |
| `pass_defense_2_player_name` | String | String name of one of the players with a pass defense. |
| `fumbled_1_team` | String | Team of one of the first player with a fumble. |
| `fumbled_1_player_id` | String | Unique identifier of the first player who fumbled on the play. |
| `fumbled_1_player_name` | String | String name of one of the first player who fumbled on the play. |
| `fumbled_2_player_id` | String | Unique identifier of the second player who fumbled on the play. |
| `fumbled_2_player_name` | String | String name of one of the second player who fumbled on the play. |
| `fumbled_2_team` | String | Team of one of the second player with a fumble. |
| `fumble_recovery_1_team` | String | Team of one of the players with a fumble recovery. |
| `fumble_recovery_1_yards` | Float64 | Yards gained by one of the players with a fumble recovery. |
| `fumble_recovery_1_player_id` | String | Unique identifier of one of the players with a fumble recovery. |
| `fumble_recovery_1_player_name` | String | String name of one of the players with a fumble recovery. |
| `fumble_recovery_2_team` | String | Team of one of the players with a fumble recovery. |
| `fumble_recovery_2_yards` | Float64 | Yards gained by one of the players with a fumble recovery. |
| `fumble_recovery_2_player_id` | String | Unique identifier of one of the players with a fumble recovery. |
| `fumble_recovery_2_player_name` | String | String name of one of the players with a fumble recovery. |
| `sack_player_id` | String | Unique identifier of the player who recorded a solo sack. |
| `sack_player_name` | String | String name of the player who recorded a solo sack. |
| `half_sack_1_player_id` | String | Unique identifier of the first player who recorded half a sack. |
| `half_sack_1_player_name` | String | String name of the first player who recorded half a sack. |
| `half_sack_2_player_id` | String | Unique identifier of the second player who recorded half a sack. |
| `half_sack_2_player_name` | String | String name of the second player who recorded half a sack. |
| `return_team` | String | String abbreviation of the return team. Returns may occur on any of: interception, fumble, kickoff, punt, or blocked kicks. |
| `return_yards` | Float64 | Yards gained by the return team. Returns may occur on any of: interception, fumble, kickoff, punt, or blocked kicks. |
| `penalty_team` | String | String abbreviation of the team with the penalty. |
| `penalty_player_id` | String | Unique identifier for the player with the penalty. |
| `penalty_player_name` | String | String name for the player with the penalty. |
| `penalty_yards` | Float64 | Yards gained (or lost) by the posteam from the penalty. |
| `replay_or_challenge` | Float64 | Binary indicator for whether or not a replay or challenge. |
| `replay_or_challenge_result` | String | String indicating the result of the replay or challenge. |
| `penalty_type` | String | String indicating the penalty type of the first penalty in the given play. Will be `NA` if `desc` is missing the type. |
| `defensive_two_point_attempt` | Float64 | Binary indicator whether or not the defense was able to have an attempt on a two point conversion, this results following a turnover. |
| `defensive_two_point_conv` | Float64 | Binary indicator whether or not the defense successfully scored on the two point conversion. |
| `defensive_extra_point_attempt` | Float64 | Binary indicator whether or not the defense was able to have an attempt on an extra point attempt, this results following a blocked attempt that the defense recovers the ball. |
| `defensive_extra_point_conv` | Float64 | Binary indicator whether or not the defense successfully scored on an extra point attempt. |
| `safety_player_name` | String | String name for the player who scored a safety. |
| `safety_player_id` | String | Unique identifier for the player who scored a safety. |
| `season` | Int64 | 4 digit number indicating to which season(s) the specified timeframe belongs to. |
| `cp` | Float64 | Numeric value indicating the probability for a complete pass based on comparable game situations. |
| `cpoe` | Float64 | For a single pass play this is 1 - cp when the pass was completed or 0 - cp when the pass was incomplete. Analyzed for a whole game or season an indicator for the passer how much over or under expectation his completion percentage was. |
| `series` | Float64 | Starts at 1, each new first down increments, numbers shared across both teams NA: kickoffs, extra point/two point conversion attempts, non-plays, no posteam |
| `series_success` | Float64 | 1: scored touchdown, gained enough yards for first down. |
| `series_result` | String | Possible values: First down, Touchdown, Opp touchdown, Field goal, Missed field goal, Safety, Turnover, Punt, Turnover on downs, QB kneel, End of half |
| `order_sequence` | Float64 | Column provided by NFL to fix out-of-order plays. Available 2011 and beyond with source "nfl". |
| `start_time` | String | Kickoff time in eastern time zone. |
| `time_of_day` | String | Time of day of play in UTC "HH:MM:SS" format. Available 2011 and beyond with source "nfl". |
| `stadium` | String | Name of the stadium |
| `weather` | String | String describing the weather including temperature, humidity and wind (direction and speed). Doesn't change during the game! |
| `nfl_api_id` | String | UUID of the game in the new NFL API. |
| `play_clock` | String | Time on the playclock when the ball was snapped. |
| `play_deleted` | Float64 | Binary indicator for deleted plays. |
| `play_type_nfl` | String | Play type as listed in the NFL source. Slightly different to the regular play_type variable. |
| `special_teams_play` | Float64 | Binary indicator for whether play is special teams play from NFL source. Available 2011 and beyond with source "nfl". |
| `st_play_type` | String | Type of special teams play from NFL source. Available 2011 and beyond with source "nfl". |
| `end_clock_time` | String | Game time at the end of a given play. |
| `end_yard_line` | String | String indicating the yardline at the end of the given play consisting of team half and yard line number. |
| `fixed_drive` | Float64 | Manually created drive number in a game. |
| `fixed_drive_result` | String | Manually created drive result. |
| `drive_real_start_time` | String | Local day time when the drive started (currently not used by the NFL and therefore mostly 'NA'). |
| `drive_play_count` | Float64 | Numeric value of how many regular plays happened in a given drive. |
| `drive_time_of_possession` | String | Time of possession in a given drive. |
| `drive_first_downs` | Float64 | Number of first downs in a given drive. |
| `drive_inside20` | Float64 | Binary indicator if the offense was able to get inside the opponents 20 yard line. |
| `drive_ended_with_score` | Float64 | Binary indicator the drive ended with a score. |
| `drive_quarter_start` | Float64 | Numeric value indicating in which quarter the given drive has started. |
| `drive_quarter_end` | Float64 | Numeric value indicating in which quarter the given drive has ended. |
| `drive_yards_penalized` | Float64 | Numeric value of how many yards the offense gained or lost through penalties in the given drive. |
| `drive_start_transition` | String | String indicating how the offense got the ball. |
| `drive_end_transition` | String | String indicating how the offense lost the ball. |
| `drive_game_clock_start` | String | Game time at the beginning of a given drive. |
| `drive_game_clock_end` | String | Game time at the end of a given drive. |
| `drive_start_yard_line` | String | String indicating where a given drive started consisting of team half and yard line number. |
| `drive_end_yard_line` | String | String indicating where a given drive ended consisting of team half and yard line number. |
| `drive_play_id_started` | Float64 | Play_id of the first play in the given drive. |
| `drive_play_id_ended` | Float64 | Play_id of the last play in the given drive. |
| `away_score` | Int64 | The number of points the away team scored. Is NA for games which haven't yet been played. |
| `home_score` | Int64 | The number of points the home team scored. Is NA for games which haven't yet been played. |
| `location` | String | Either Home if the home team is playing in their home stadium, or Neutral if the game is being played at a neutral location. This still shows as Home for games between the Giants and Jets even though they share the same home stadium. |
| `result` | Int64 | The number of points the home team scored minus the number of points the visiting team scored. Equals h_score - v_score. Is NA for games which haven't yet been played. Convenient for evaluating against the spread bets. |
| `total` | Int64 | The sum of each team's score in the game. Equals h_score + v_score. Is NA for games which haven't yet been played. Convenient for evaluating over/under total bets. |
| `spread_line` | Float64 | The closing spread line for the game. A positive number means the home team was favored by that many points, a negative number means the away team was favored by that many points. (Source: Pro-Football-Reference) |
| `total_line` | Float64 | The closing total line for the game. (Source: Pro-Football-Reference) |
| `div_game` | Int64 | Binary indicator of whether or not game was played by 2 teams in the same division. |
| `roof` | String | One of 'dome', 'outdoors', 'closed', 'open' indicating indicating the roof status of the stadium the game was played in. (Source: Pro-Football-Reference) |
| `surface` | String | What type of ground the game was played on. (Source: Pro-Football-Reference) |
| `temp` | Float64 | The temperature at the stadium only for 'roof' = 'outdoors' or 'open'.(Source: Pro-Football-Reference) |
| `wind` | Float64 | The speed of the wind in miles/hour only for 'roof' = 'outdoors' or 'open'. (Source: Pro-Football-Reference) |
| `home_coach` | String | First and last name of the home team coach. (Source: Pro-Football-Reference) |
| `away_coach` | String | First and last name of the away team coach. (Source: Pro-Football-Reference) |
| `stadium_id` | String | ID of the stadium the game was played in. (Source: Pro-Football-Reference) |
| `game_stadium` | String | Name of the stadium the game was played in. (Source: Pro-Football-Reference) |
| `aborted_play` | Float64 | Binary indicator if the play description indicates "Aborted". |
| `success` | Float64 | Binary indicator whether epa > 0 in the given play. |
| `passer` | String | Name of the dropback player (scrambles included) including plays with penalties. |
| `passer_jersey_number` | Float64 | Jersey number of the passer. |
| `rusher` | String | Name of the rusher (no scrambles) including plays with penalties. |
| `rusher_jersey_number` | Float64 | Jersey number of the rusher. |
| `receiver` | String | Name of the receiver including plays with penalties. |
| `receiver_jersey_number` | Float64 | Jersey number of the receiver. |
| `pass` | Float64 | Binary indicator if the play was a pass play (sacks and scrambles included). |
| `rush` | Float64 | Binary indicator if the play was a rushing play. |
| `first_down` | Float64 | Binary indicator if the play ended in a first down. |
| `special` | Float64 | Binary indicator if "play_type" is one of "extra_point", "field_goal", "kickoff", or "punt". |
| `play` | Float64 | Binary indicator: 1 if the play was a 'normal' play (including penalties), 0 otherwise. |
| `passer_id` | String | ID of the player in the 'passer' column. |
| `rusher_id` | String | ID of the player in the 'rusher' column. |
| `receiver_id` | String | ID of the player in the 'receiver' column. |
| `name` | String | Name, as reported by MFL but reordered into FirstName LastName instead of Last, First |
| `jersey_number` | Float64 | Jersey number. Often useful for joins by name/team/jersey. |
| `id` | String | ID of the player in the 'name' column. |
| `fantasy_player_name` | String | Name of the rusher on rush plays or receiver on pass plays (from official stats). |
| `fantasy_player_id` | String | ID of the rusher on rush plays or receiver on pass plays (from official stats). |
| `fantasy` | String | Name of the rusher on rush plays or receiver on pass plays. |
| `fantasy_id` | String | ID of the rusher on rush plays or receiver on pass plays. |
| `out_of_bounds` | Float64 | 1 if play description contains ran ob, pushed ob, or sacked ob; 0 otherwise. |
| `home_opening_kickoff` | Float64 | 1 if the home team received the opening kickoff, 0 otherwise. |
| `qb_epa` | Float64 | Gives QB credit for EPA for up to the point where a receiver lost a fumble after a completed catch and makes EPA work more like passing yards on plays with fumbles. |
| `xyac_epa` | Float64 | Expected value of EPA gained after the catch, starting from where the catch was made. Zero yards after the catch would be listed as zero EPA. |
| `xyac_mean_yardage` | Float64 | Average expected yards after the catch based on where the ball was caught. |
| `xyac_median_yardage` | Float64 | Median expected yards after the catch based on where the ball was caught. |
| `xyac_success` | Float64 | Probability play earns positive EPA (relative to where play started) based on where ball was caught. |
| `xyac_fd` | Float64 | Probability play earns a first down based on where the ball was caught. |
| `xpass` | Float64 | Probability of dropback scaled from 0 to 1. |
| `pass_oe` | Float64 | Dropback percent over expected on a given play scaled from 0 to 100. |
| `punt_wp` | Float64 | Win probability of the punting team if it punts, weighted over where the punt can end up (muffs and return touchdowns included); null inside its own 31, where the punt table has no rows, or when the model is unavailable. |

**Raises**

| Exception | Description |
|---|---|
| `FileNotFoundError` | `SDV_PY_MODELS_STRICT=1` and an nfl4th model cannot be obtained. |
| `XGBoostError` | A cached nfl4th booster is corrupt. |
| `ValueError` | A model card beside a booster disagrees with the applier's fitted constants. |

**Example**

```python
from sportsdataverse.nfl import load_nfl_pbp
from sportsdataverse.nfl.nfl_fourth_down import get_punt_wp

pbp = load_nfl_pbp([2023])
# regulation fourth downs; enrich_nfl_pbp scores overtime ones with their possession number
fourth = pbp.filter((pl.col("down") == 4) & pl.col("yardline_100").is_not_null() & (pl.col("qtr") <= 4))
out = get_punt_wp(fourth)
print(out[["punt_wp"]].head())
```

### home_team_roof {#home_team_roof}

`home_team_roof(team: 'str', season: 'int') -> 'str | None'`

The roof of *team*'s home stadium in *season*, from `NFL_HOME_ROOF_BY_SEASON`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `team` | `str` |  | nflverse team code (`"WAS"`, `"LA"`; not ESPN's `"WSH"` / `"LAR"`). |
| `season` | `int` |  | NFL season year (the September year). |

**Returns**

`"dome"`, `"closed"` (a retractable roof) or `"outdoors"`; `None` for a team the table does not list (one that has always played outdoors).

**Example**

```python
from sportsdataverse.nfl.model_vars import home_team_roof

print([home_team_roof("MIN", s) for s in (2013, 2014, 2016)])  # ['dome', 'outdoors', 'dome']
```

### load_nfl_fp_curve {#load_nfl_fp_curve}

`load_nfl_fp_curve() -> 'pl.DataFrame'`

Load the bundled NFL EP-by-yardline curve (no network).

**Returns**

`yardline_own: Int64 (1..99), ep: Float64`.

| col_name | type | description |
|---|---|---|
| `yardline_own` | Int64 | Starting yard line from the offense's own goal (1-99); one row per yard line of the bundled NFL EP-by-starting-yardline curve. |
| `ep` | Float64 | Using the scoring event probabilities, the estimated expected points with respect to the possession team for the given play. |

**Example**

```python
from sportsdataverse.nfl import load_nfl_fp_curve
curve = load_nfl_fp_curve()
curve.filter(curve["yardline_own"] == 30)
```

### nfl_adjusted_breakdowns {#nfl_adjusted_breakdowns}

`nfl_adjusted_breakdowns(plays: 'pl.DataFrame | pd.DataFrame', *, metrics: 'Sequence[str] | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Season NFL team breakdowns, raw and shrunk toward the league mean for display; every `_adj` is null.

`sportsdataverse.cfb.cfb_adjusted_breakdowns` on an NFL frame: each breakdown is a slice of the pass and
run plays that are not garbage time by the score-margin rule and a response (EPA, the success flag or the
explosive flag), put through the opponent fit of `sportsdataverse.nfl.nfl_adjusted_epa_ledger`, then shrunk
toward the league mean by `n / (n + k)` with the NFL's own fitted `k`. Breakdowns published raw carry a null
`_adj`. In-sample and descriptive: the fit uses the whole frame.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `plays` | `DataFrame \| DataFrame` |  | One NFL season of nflverse-schema play-by-play (`nfl_model_pbp`, `load_nfl_pbp`), polars or pandas, with only the season types to rate (nfl-data rates the regular season). Needs the columns `sportsdataverse.nfl.nfl_adjusted_epa_ledger` reads (`game_id`, `posteam`, `defteam`, `home_team`, `epa`, `qtr`, `score_differential`, `play_type`, `down` and `neutral_site` or `location`) plus `ydstogo` and `yardline_100`. |
| `metrics` | `Sequence[str] \| None` | `None` | Breakdown names to return, in that order (default: every published one). Each name covers both sides that are published for it. |
| `return_as_pandas` | `bool` | `False` | Return a pandas `DataFrame` instead of polars. |

**Returns**

One row per team rated in any requested breakdown: `team_id` and `pos_team` (both the nflverse abbreviation), then for each published breakdown and side (`off` = the team's offense, `def` = its defense) `<metric>_<side>_raw`, `_adj` (null when published raw), `_shrunk` (the display value), `_n` (plays) and `_rank` (on `_shrunk`; offense highest first, defense lowest first). Empty until some team has two games: the opponent fit rates only a team with two or more.

| col_name | type | description |
|---|---|---|
| `team_id` | String | Team the row rates: the nflverse abbreviation (posteam / defteam), the character join key. |
| `pos_team` | String | Team abbreviation, the same value as team_id. |
| `epa_all_off_raw` | Float64 | Raw EPA per play the offense gained on all downs (pass and rush plays outside garbage time). |
| `epa_all_off_adj` | Float64 | Always null: EPA per play on all downs for the offense is published raw. No NFL breakdown passed the pre-registered reliability rule for the opponent adjustment. |
| `epa_all_off_shrunk` | Float64 | Display value: the raw EPA per play the offense gained on all downs, shrunk toward the league mean by n / (n + 357.0). |
| `epa_all_off_n` | Int64 | Plays behind the offense values: its plays on all downs outside garbage time, pass and rush only (the n in the shrinkage). |
| `epa_all_off_rank` | Float64 | Rank of epa_all_off_shrunk (highest = 1, ties averaged). |
| `epa_all_def_raw` | Float64 | Raw EPA per play the defense allowed on all downs (pass and rush plays outside garbage time). |
| `epa_all_def_adj` | Float64 | Always null: EPA per play on all downs for the defense is published raw. No NFL breakdown passed the pre-registered reliability rule for the opponent adjustment. |
| `epa_all_def_shrunk` | Float64 | Display value: the raw EPA per play the defense allowed on all downs, shrunk toward the league mean by n / (n + 867.2). |
| `epa_all_def_n` | Int64 | Plays behind the defense values: its plays on all downs outside garbage time, pass and rush only (the n in the shrinkage). |
| `epa_all_def_rank` | Float64 | Rank of epa_all_def_shrunk (lowest = 1, ties averaged). |
| `success_all_off_raw` | Float64 | Raw success rate (share of plays with positive EPA) the offense gained on all downs (pass and rush plays outside garbage time). |
| `success_all_off_adj` | Float64 | Always null: success rate (share of plays with positive EPA) on all downs for the offense is published raw. No NFL breakdown passed the pre-registered reliability rule for the opponent adjustment. |
| `success_all_off_shrunk` | Float64 | Display value: the raw success rate (share of plays with positive EPA) the offense gained on all downs, shrunk toward the league mean by n / (n + 361.4). |
| `success_all_off_n` | Int64 | Plays behind the offense values: its plays on all downs outside garbage time, pass and rush only (the n in the shrinkage). |
| `success_all_off_rank` | Float64 | Rank of success_all_off_shrunk (highest = 1, ties averaged). |
| `success_all_def_raw` | Float64 | Raw success rate (share of plays with positive EPA) the defense allowed on all downs (pass and rush plays outside garbage time). |
| `success_all_def_adj` | Float64 | Always null: success rate (share of plays with positive EPA) on all downs for the defense is published raw. No NFL breakdown passed the pre-registered reliability rule for the opponent adjustment. |
| `success_all_def_shrunk` | Float64 | Display value: the raw success rate (share of plays with positive EPA) the defense allowed on all downs, shrunk toward the league mean by n / (n + 976.7). |
| `success_all_def_n` | Int64 | Plays behind the defense values: its plays on all downs outside garbage time, pass and rush only (the n in the shrinkage). |
| `success_all_def_rank` | Float64 | Rank of success_all_def_shrunk (lowest = 1, ties averaged). |
| `epa_early_down_off_raw` | Float64 | Raw EPA per play the offense gained on first and second downs (pass and rush plays outside garbage time). |
| `epa_early_down_off_adj` | Float64 | Always null: EPA per play on first and second downs for the offense is published raw. No NFL breakdown passed the pre-registered reliability rule for the opponent adjustment. |
| `epa_early_down_off_shrunk` | Float64 | Display value: the raw EPA per play the offense gained on first and second downs, shrunk toward the league mean by n / (n + 399.4). |
| `epa_early_down_off_n` | Int64 | Plays behind the offense values: its plays on first and second downs outside garbage time, pass and rush only (the n in the shrinkage). |
| `epa_early_down_off_rank` | Float64 | Rank of epa_early_down_off_shrunk (highest = 1, ties averaged). |
| `epa_early_down_def_raw` | Float64 | Raw EPA per play the defense allowed on first and second downs (pass and rush plays outside garbage time). |
| `epa_early_down_def_adj` | Float64 | Always null: EPA per play on first and second downs for the defense is published raw. No NFL breakdown passed the pre-registered reliability rule for the opponent adjustment. |
| `epa_early_down_def_shrunk` | Float64 | Display value: the raw EPA per play the defense allowed on first and second downs, shrunk toward the league mean by n / (n + 951.8). |
| `epa_early_down_def_n` | Int64 | Plays behind the defense values: its plays on first and second downs outside garbage time, pass and rush only (the n in the shrinkage). |
| `epa_early_down_def_rank` | Float64 | Rank of epa_early_down_def_shrunk (lowest = 1, ties averaged). |
| `epa_standard_down_off_raw` | Float64 | Raw EPA per play the offense gained on standard downs (pass and rush plays outside garbage time). |
| `epa_standard_down_off_adj` | Float64 | Always null: EPA per play on standard downs for the offense is published raw. No NFL breakdown passed the pre-registered reliability rule for the opponent adjustment. |
| `epa_standard_down_off_shrunk` | Float64 | Display value: the raw EPA per play the offense gained on standard downs, shrunk toward the league mean by n / (n + 488.3). |
| `epa_standard_down_off_n` | Int64 | Plays behind the offense values: its plays on standard downs outside garbage time, pass and rush only (the n in the shrinkage). |
| `epa_standard_down_off_rank` | Float64 | Rank of epa_standard_down_off_shrunk (highest = 1, ties averaged). |
| `epa_first_half_off_raw` | Float64 | Raw EPA per play the offense gained on first-half plays (pass and rush plays outside garbage time). |
| `epa_first_half_off_adj` | Float64 | Always null: EPA per play on first-half plays for the offense is published raw. No NFL breakdown passed the pre-registered reliability rule for the opponent adjustment. |
| `epa_first_half_off_shrunk` | Float64 | Display value: the raw EPA per play the offense gained on first-half plays, shrunk toward the league mean by n / (n + 382.5). |
| `epa_first_half_off_n` | Int64 | Plays behind the offense values: its first-half plays outside garbage time, pass and rush only (the n in the shrinkage). |
| `epa_first_half_off_rank` | Float64 | Rank of epa_first_half_off_shrunk (highest = 1, ties averaged). |
| `epa_pass_off_raw` | Float64 | Raw EPA per play the offense gained on pass plays outside garbage time. |
| `epa_pass_off_adj` | Float64 | Always null: EPA per play on pass plays for the offense is published raw. No NFL breakdown passed the pre-registered reliability rule for the opponent adjustment. |
| `epa_pass_off_shrunk` | Float64 | Display value: the raw EPA per play the offense gained on pass plays, shrunk toward the league mean by n / (n + 262.7). |
| `epa_pass_off_n` | Int64 | Plays behind the offense values: its pass plays outside garbage time (the n in the shrinkage). |
| `epa_pass_off_rank` | Float64 | Rank of epa_pass_off_shrunk (highest = 1, ties averaged). |
| `success_pass_off_raw` | Float64 | Raw success rate (share of plays with positive EPA) the offense gained on pass plays outside garbage time. |
| `success_pass_off_adj` | Float64 | Always null: success rate (share of plays with positive EPA) on pass plays for the offense is published raw. No NFL breakdown passed the pre-registered reliability rule for the opponent adjustment. |
| `success_pass_off_shrunk` | Float64 | Display value: the raw success rate (share of plays with positive EPA) the offense gained on pass plays, shrunk toward the league mean by n / (n + 214.5). |
| `success_pass_off_n` | Int64 | Plays behind the offense values: its pass plays outside garbage time (the n in the shrinkage). |
| `success_pass_off_rank` | Float64 | Rank of success_pass_off_shrunk (highest = 1, ties averaged). |
| `epa_rush_off_raw` | Float64 | Raw EPA per play the offense gained on rush plays outside garbage time. |
| `epa_rush_off_adj` | Float64 | Always null: EPA per play on rush plays for the offense is published raw. No NFL breakdown passed the pre-registered reliability rule for the opponent adjustment. |
| `epa_rush_off_shrunk` | Float64 | Display value: the raw EPA per play the offense gained on rush plays, shrunk toward the league mean by n / (n + 404.0). |
| `epa_rush_off_n` | Int64 | Plays behind the offense values: its rush plays outside garbage time (the n in the shrinkage). |
| `epa_rush_off_rank` | Float64 | Rank of epa_rush_off_shrunk (highest = 1, ties averaged). |
| `success_rush_off_raw` | Float64 | Raw success rate (share of plays with positive EPA) the offense gained on rush plays outside garbage time. |
| `success_rush_off_adj` | Float64 | Always null: success rate (share of plays with positive EPA) on rush plays for the offense is published raw. No NFL breakdown passed the pre-registered reliability rule for the opponent adjustment. |
| `success_rush_off_shrunk` | Float64 | Display value: the raw success rate (share of plays with positive EPA) the offense gained on rush plays, shrunk toward the league mean by n / (n + 381.2). |
| `success_rush_off_n` | Int64 | Plays behind the offense values: its rush plays outside garbage time (the n in the shrinkage). |
| `success_rush_off_rank` | Float64 | Rank of success_rush_off_shrunk (highest = 1, ties averaged). |
| `success_rush_def_raw` | Float64 | Raw success rate (share of plays with positive EPA) the defense allowed on rush plays outside garbage time. |
| `success_rush_def_adj` | Float64 | Always null: success rate (share of plays with positive EPA) on rush plays for the defense is published raw. No NFL breakdown passed the pre-registered reliability rule for the opponent adjustment. |
| `success_rush_def_shrunk` | Float64 | Display value: the raw success rate (share of plays with positive EPA) the defense allowed on rush plays, shrunk toward the league mean by n / (n + 446.5). |
| `success_rush_def_n` | Int64 | Plays behind the defense values: its rush plays outside garbage time (the n in the shrinkage). |
| `success_rush_def_rank` | Float64 | Rank of success_rush_def_shrunk (lowest = 1, ties averaged). |
| `epa_passing_down_off_raw` | Float64 | Raw EPA per play the offense gained on passing downs (pass and rush plays outside garbage time). |
| `epa_passing_down_off_adj` | Float64 | Always null: EPA per play on passing downs for the offense is published raw. No NFL breakdown passed the pre-registered reliability rule for the opponent adjustment. |
| `epa_passing_down_off_shrunk` | Float64 | Display value: the raw EPA per play the offense gained on passing downs, shrunk toward the league mean by n / (n + 258.6). |
| `epa_passing_down_off_n` | Int64 | Plays behind the offense values: its plays on passing downs outside garbage time, pass and rush only (the n in the shrinkage). |
| `epa_passing_down_off_rank` | Float64 | Rank of epa_passing_down_off_shrunk (highest = 1, ties averaged). |
| `explosive_rate_off_raw` | Float64 | Raw explosive-play rate (pass EPA at least 2.4, rush EPA at least 1.8) the offense gained on all downs (pass and rush plays outside garbage time). |
| `explosive_rate_off_adj` | Float64 | Always null: explosive-play rate (pass EPA at least 2.4, rush EPA at least 1.8) on all downs for the offense is published raw. No NFL breakdown passed the pre-registered reliability rule for the opponent adjustment. |
| `explosive_rate_off_shrunk` | Float64 | Display value: the raw explosive-play rate (pass EPA at least 2.4, rush EPA at least 1.8) the offense gained on all downs, shrunk toward the league mean by n / (n + 1108.3). |
| `explosive_rate_off_n` | Int64 | Plays behind the offense values: its plays on all downs outside garbage time, pass and rush only (the n in the shrinkage). |
| `explosive_rate_off_rank` | Float64 | Rank of explosive_rate_off_shrunk (highest = 1, ties averaged). |
| `success_late_down_off_raw` | Float64 | Raw success rate (share of plays with positive EPA) the offense gained on third and fourth downs (pass and rush plays outside garbage time). |
| `success_late_down_off_adj` | Float64 | Always null: success rate (share of plays with positive EPA) on third and fourth downs for the offense is published raw. No NFL breakdown passed the pre-registered reliability rule for the opponent adjustment. |
| `success_late_down_off_shrunk` | Float64 | Display value: the raw success rate (share of plays with positive EPA) the offense gained on third and fourth downs, shrunk toward the league mean by n / (n + 187.7). |
| `success_late_down_off_n` | Int64 | Plays behind the offense values: its plays on third and fourth downs outside garbage time, pass and rush only (the n in the shrinkage). |
| `success_late_down_off_rank` | Float64 | Rank of success_late_down_off_shrunk (highest = 1, ties averaged). |
| `epa_q4_off_raw` | Float64 | Raw EPA per play the offense gained on fourth-quarter plays (pass and rush plays outside garbage time). |
| `epa_q4_off_adj` | Float64 | Always null: EPA per play on fourth-quarter plays for the offense is published raw. No NFL breakdown passed the pre-registered reliability rule for the opponent adjustment. |
| `epa_q4_off_shrunk` | Float64 | Display value: the raw EPA per play the offense gained on fourth-quarter plays, shrunk toward the league mean by n / (n + 281.9). |
| `epa_q4_off_n` | Int64 | Plays behind the offense values: its fourth-quarter plays outside garbage time, pass and rush only (the n in the shrinkage). |
| `epa_q4_off_rank` | Float64 | Rank of epa_q4_off_shrunk (highest = 1, ties averaged). |

**Raises**

| Exception | Description |
|---|---|
| `KeyError` | If `plays` is not nflverse-schema or is missing a required column. |
| `ValueError` | If a name in `metrics` is not a published NFL breakdown. |

**Example**

```python
import polars as pl
import sportsdataverse.nfl as nfl
pbp = nfl.load_nfl_pbp(seasons=[2024]).filter(pl.col("season_type") == "REG")
bd = nfl.nfl_adjusted_breakdowns(pbp)
bd.sort("success_all_off_rank").select("pos_team", "success_all_off_shrunk").head()
```

### nfl_adjusted_epa_ledger {#nfl_adjusted_epa_ledger}

`nfl_adjusted_epa_ledger(plays: 'pl.DataFrame | pd.DataFrame', *, ridge_lambda: 'float | None' = None, influence: 'bool' = True, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

A team's season opponent-adjusted net EPA per play, game by game, for the NFL.

Each team's season `net_adj_epa` is a mean over its games of adjusted offensive EPA minus a mean of
adjusted defensive EPA, and each game's adjusted value is its raw EPA plus a schedule term (the opponent's
fitted strengths). The frame lays that sum out per team-game: raw net EPA, the schedule term, the game's
weight and its contribution, which sum to the season value. With `influence` it refits the season once per
game without that game and reports how far the game moved each of its two teams. The fit, plays and columns
are `sportsdataverse.cfb.cfb_adjusted_epa_ledger`'s; the module docstring gives the backtest behind
the choice and the two input shapes.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `plays` | `DataFrame \| DataFrame` |  | One NFL season of play-by-play, polars or pandas, in either shape the module docstring lists, with only the season types to rate (nfl-data's team summaries rate the regular season alone). nflverse frames need `game_id`, `posteam`, `defteam`, `home_team`, `epa`, `qtr`, `score_differential`, `play_type`, `down` and `neutral_site` or `location` (the schedule's `"Neutral"`); `load_nfl_pbp` carries all of them. ESPN-processor frames need `game_id`, the offense and defense ids, `homeTeamId`, `EPA`, `pass`, `rush`, `period`, `pos_score_diff_start` and `neutral_site`. `season`, `week` and `season_type` (ESPN `seasonType`) are carried through when present. |
| `ridge_lambda` | `float \| None` | `None` | Ridge penalty per play of a 577-play team season (`None`: 0.075, as `sportsdataverse.cfb.cfb_adjusted_epa`); must be > 0. |
| `influence` | `bool` | `True` | Add `loo_net_adj_epa` and `game_influence` (one refit per game; a few seconds a season). |
| `return_as_pandas` | `bool` | `False` | Return a pandas `DataFrame` instead of polars. |

**Returns**

One row per (game, team) for every team with two or more valid games, sorted by `team_id`, `week`, `game_id`: the columns of `sportsdataverse.cfb.cfb_adjusted_epa_ledger`. `team_id`, `pos_team` and `opponent_id` are the nflverse abbreviation, or the ESPN team id as a string.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Game identifier as the input carries it (the nflverse game_id, or the ESPN event id as a string). |
| `season` | Int64 | Season of the game, carried from the input. |
| `week` | Int64 | Week of the game, carried from the input. |
| `season_type` | String | Season type carried from the input (nflverse 'REG' / 'POST', or ESPN's seasonType number). |
| `team_id` | String | Team the row rates (the nflverse posteam abbreviation, or the ESPN team id as a string). |
| `pos_team` | String | Team key the fit used for this team; the same value as team_id. |
| `opponent_id` | String | The team it played in this game, in the same id space as team_id. |
| `site` | String | Where the team played this game, 'home', 'away' or 'neutral' (the schedule's neutral-site flag). |
| `off_plays` | Int64 | The team's offensive pass and rush plays in the fit for this game (garbage time by the score margin left out). |
| `def_plays` | Int64 | The opponent's offensive plays in the fit for this game, i.e. the team's defensive plays. |
| `raw_off_epa` | Float64 | The team's mean EPA per offensive play in this game, over the plays in the fit. |
| `raw_def_epa` | Float64 | Mean EPA per play the team's defense allowed in this game, over the plays in the fit. |
| `raw_net_epa` | Float64 | raw_off_epa minus raw_def_epa, the game's unadjusted net EPA per play. |
| `off_strength_faced` | Float64 | The opponent's fitted offensive strength in EPA per play (league average plus its offense term), what the team's defensive EPA is netted against. |
| `def_strength_faced` | Float64 | The opponent's fitted defensive strength in EPA per play (league average plus its defense term), what the team's offensive EPA is netted against. |
| `schedule_adj` | Float64 | off_strength_faced minus def_strength_faced, what the opponent adds to this game's raw net EPA to give its adjusted net EPA. |
| `adj_off_epa` | Float64 | raw_off_epa minus def_strength_faced, the game's opponent-adjusted offensive EPA per play. |
| `adj_def_epa` | Float64 | raw_def_epa minus off_strength_faced, the game's opponent-adjusted defensive EPA per play allowed. |
| `adj_net_epa` | Float64 | adj_off_epa minus adj_def_epa; equals raw_net_epa plus schedule_adj. |
| `off_weight` | Float64 | This game's weight in the season mean of adj_off_epa, 1 over the team's games with offensive plays in the fit. |
| `def_weight` | Float64 | This game's weight in the season mean of adj_def_epa, 1 over the team's games with defensive plays in the fit. |
| `raw_contribution` | Float64 | off_weight times raw_off_epa minus def_weight times raw_def_epa, the game's raw share of the season value. |
| `schedule_contribution` | Float64 | def_weight times off_strength_faced minus off_weight times def_strength_faced, the opponent's share of the season value through this game. |
| `contribution` | Float64 | The game's share of the season net_adj_epa; raw_contribution plus schedule_contribution, and the team's rows sum to net_adj_epa. |
| `net_adj_epa` | Float64 | The team's season opponent-adjusted net EPA per play, repeated on each of its rows. |
| `loo_net_adj_epa` | Float64 | The team's season value refit with this game removed from the fit and from its own means; null when it would keep fewer than two valid games. |
| `game_influence` | Float64 | net_adj_epa minus loo_net_adj_epa, how far this game moved the team's season value. |

**Raises**

| Exception | Description |
|---|---|
| `KeyError` | If `plays` is missing a required column for its shape. |
| `ValueError` | If `ridge_lambda` is not positive or every play is garbage time. |

**Example**

```python
import polars as pl
import sportsdataverse.nfl as nfl
pbp = nfl.load_nfl_pbp(seasons=[2024]).filter(pl.col("season_type") == "REG")
ledger = nfl.nfl_adjusted_epa_ledger(pbp)
ledger.filter(pl.col("team_id") == "KC").select("week", "opponent_id", "raw_net_epa", "schedule_adj")

# The games that moved a team's season value the most

ledger.sort(pl.col("game_influence").abs(), descending=True).head()
```
