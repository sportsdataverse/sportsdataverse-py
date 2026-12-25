---
title: "NBA dataset loaders — Other: pbp–shot_xfg"
sidebar_label: "Other: pbp–shot_xfg"
sidebar_position: 9
description: "NBA dataset loaders — Other: pbp–shot_xfg — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NBA dataset loaders — Other: pbp–shot_xfg

## load_nba_pbp

Release: [espn_nba_pbp](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_pbp) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nba_pbp/play_by_play_{season}.parquet` · [dataset page](https://github.com/sportsdataverse/hoopR-nba-data/blob/main/docs/datasets/pbp.md)

:::caution[Coverage]
ESPN sends made free throws with score_value 0 in every season from 2013 to 2019 and on a tenth of them in 2020; those files keep the 0 until they are next rebuilt, so count a made free throw as 1 there. ESPN also left some baskets and free throws out of its feed, so the plays can stop short of the final score: in 16 (2013) and 19 (2016) of 40 sampled games. Files through 2019 also carry older column names not listed here (lag_game_half, lead_game_half).
:::

### Returns {#load_nba_pbp-returns}

| col_name | type | description |
|---|---|---|
| `game_play_number` | Int32 | ESPN's play number within the game, starting at 1. Some plays are numbered out of step with the score. Season files carry the corrected order in order_index and in their row order: sort by order_index when the column is there, else by game_play_number. |
| `id` | Int64 | Id. |
| `play_id` | Int64 | ESPN play id, the same value as id as an Int64, under the name the game-story and win-probability frames use; sdv-py adds it at load when the release does not ship it. |
| `sequence_number` | Int32 | ESPN's sequence number for the play. Don't sort by it: in most games some plays would move out of time order. Season files carry the corrected order in order_index; without that column, use game_play_number. |
| `type_id` | Int32 | Type identifier (numeric). |
| `type_text` | String | Display text for the type field. |
| `text` | String | Text description of the play / record. |
| `away_score` | Int32 | Away team's score after the play. Rebuilt from the scoring plays in feed order when that reaches the official final (score_source 'rebuilt', or 'patched' where points the feed is missing were filled in from ESPN's scores), otherwise ESPN's per-play value (score_source 'espn'). Seasons published before the repair carry ESPN's per-play value. |
| `home_score` | Int32 | Home team's score after the play. Rebuilt from the scoring plays in feed order when that reaches the official final (score_source 'rebuilt', or 'patched' where points the feed is missing were filled in from ESPN's scores), otherwise ESPN's per-play value (score_source 'espn'). Seasons published before the repair carry ESPN's per-play value. |
| `period_number` | Int32 | Numeric period (1-4 for quarters; 5+ for OT). |
| `period_display_value` | String | Period display label (e.g. '1st Quarter', 'OT'). |
| `clock_display_value` | String | Game clock display string (e.g. '8:32'). |
| `scoring_play` | Boolean | TRUE if the play resulted in points scored. |
| `score_value` | Int32 | Point value of the play (2 / 3 / 1). |
| `team_id` | Int32 | Unique team identifier. |
| `athlete_id_1` | Int32 | Primary athlete identifier (e.g. shooter). |
| `athlete_id_2` | Int32 | Secondary athlete identifier (e.g. assister / fouler). |
| `athlete_id_3` | Int32 | ESPN athlete id of the third player named on the play; usually null. |
| `wallclock` | String | Wallclock. |
| `shooting_play` | Boolean | TRUE if the play was a shooting attempt. |
| `coordinate_x_raw` | Float64 | X coordinate as returned by the API before any adjustment. |
| `coordinate_y_raw` | Float64 | Y coordinate as returned by the API before any adjustment. |
| `points_attempted` | Int32 | Point value attempted on the shot (2 or 3; 1 for a free throw). |
| `short_description` | String | Short text description of the play from ESPN. |
| `game_id` | Int32 | Unique game identifier. |
| `season` | Int32 | Season year. |
| `season_type` | Int32 | Season type (1=pre-season, 2=regular season, 3=postseason, 4=off-season for ESPN; or string label for WNBA Stats). |
| `home_team_id` | Int32 | Unique identifier for the home team. |
| `home_team_name` | String | Home team name. |
| `home_team_mascot` | String | Nickname of the home team, for example "Blue Devils". |
| `home_team_abbrev` | String | Home team three-letter abbreviation. |
| `home_team_name_alt` | String | Alternate home team name. |
| `away_team_id` | Int32 | Unique identifier for the away team. |
| `away_team_name` | String | Away team name. |
| `away_team_mascot` | String | Nickname of the away team, for example "Tar Heels". |
| `away_team_abbrev` | String | Away team three-letter abbreviation. |
| `away_team_name_alt` | String | Alternate away team name. |
| `game_spread` | Float64 | The home team's line as ESPN gives it (negative = home favored, e.g. -5.5), the negation of home_team_spread. Null when the game has no line. |
| `home_favorite` | Boolean | TRUE when the home team is favored by the line (game_spread < 0, so home_team_spread > 0; a pick'em keeps the stored flag). Null when the game has no line. |
| `game_spread_available` | Boolean | TRUE if a point spread was available. |
| `home_team_spread` | Float64 | The line as the expected home margin (positive = home favored, negative = away favored). Null when the game has no line. |
| `qtr` | Int32 | Quarter (1-4) or OT period (5+). |
| `time` | String | Time / clock value. |
| `clock_minutes` | Int32 | Clock minutes split out for convenience. |
| `clock_seconds` | Float64 | Clock seconds split out for convenience. |
| `home_timeout_called` | Boolean | Whether the play is a timeout called by the home team. |
| `away_timeout_called` | Boolean | Whether the play is a timeout called by the away team. |
| `half` | Int32 | Half of the game (1 or 2). |
| `game_half` | Int32 | Half of the game (1 or 2). |
| `lag_qtr` | Int32 | Quarter lag (the previous-play's quarter). |
| `lead_qtr` | Int32 | Quarter lead (the next-play's quarter). |
| `lag_half` | Int32 | Half of the previous play. |
| `lead_half` | Int32 | Half of the next play. |
| `start_quarter_seconds_remaining` | Float64 | Seconds remaining in the period at the start of the play. |
| `start_half_seconds_remaining` | Float64 | Seconds remaining in the half at the start of the play. |
| `start_game_seconds_remaining` | Float64 | Seconds remaining in the game at the start of the play. |
| `end_quarter_seconds_remaining` | Float64 | Seconds remaining in the period at the end of the play. |
| `end_half_seconds_remaining` | Float64 | Seconds remaining in the half at the end of the play. |
| `end_game_seconds_remaining` | Float64 | Seconds remaining in the game at the end of the play. |
| `period` | Int32 | Period of the game (1-4 quarters; 5+ for OT). |
| `coordinate_x` | Float64 | X coordinate on the court (half-court layout). |
| `coordinate_y` | Float64 | Y coordinate on the court (half-court layout). |
| `game_date` | Date | Game date (YYYY-MM-DD). |
| `game_date_time` | Datetime(time_unit='us', time_zone='America/New_York') | Game start date/time (ISO 8601). |
| `athlete_name_1` | String | Name of the primary athlete involved in the play (pairs with athlete_id_1). |
| `athlete_name_2` | String | Name of the secondary athlete involved in the play (e.g. the assister or fouled player). |
| `athlete_name_3` | String | Name of the tertiary athlete involved in the play. |
| `type_abbreviation` | String | Type abbreviation. |
| `score_source` | String | Where this game's home_score/away_score come from: 'rebuilt' (summed from the scoring plays and equal to the official final on the last play), 'patched' (the feed is missing scoring plays and ESPN's scores fall somewhere: the same sum plus the missing points, placed where ESPN's scores show them, so it never falls) or 'espn' (ESPN's per-play values, kept for every other game). Absent from seasons published before the repair. Select it by name: it is the play-by-play builder's last column, but a release can carry columns after it. |
| `order_index` | Int64 | 0-based position of the play in the placed order within its game (Int64); game_play_number keeps ESPN's array position. |
| `order_repair` | String | The R1 / R2 repair that moved this row, in a game left to R1 / R2 or in a tick of a v3-placed game where no row aligned to v3: "andone_ft_after_basket" (R1, a made basket moved ahead of the foul and free throw of its own trip) or "putback_rebound_before_basket" (R2, a rebound moved ahead of its putback); null for a row no named repair moved, including every row v3 placement ordered. |
| `order_source` | String | Per game: "v3_placement" when its rows were ordered inside each ESPN clock tick by the aligned stats.nba.com / stats.wnba.com v3 actions; otherwise the R1 / R2 result, "espn_array+R1/R2" when a repair moved any row, else "espn_array". The helper_<lg>_play_by_play builders give "espn_array+scores_kept" to a game they leave in array order because it keeps ESPN's posted scores although a move applies. |
| `v3_game_id` | String | The zero-padded stats.nba.com / stats.wnba.com game id (String, e.g. "0021400168") the game was aligned to, from the schedule crosswalk; null unless order_source is "v3_placement". |
| `v3_action_number` | Int64 | The v3 actionNumber of the action this row aligned to (same event class and period, at most 1.5 s of game clock and 3 numbers apart); null for an unaligned row and in a game that was not v3-placed. |
| `shooter_player_id` | Int32 | ESPN athlete id of the player who took the shot, field goal or free throw: `athlete_id_1` on a shooting play; null on a make the text credits to no shooter (`team makes ... (X assists)`). The play text decides it where the slot is empty or the row is typed as another event, and only with a player in the game's box score. |
| `shooter_player_name` | String | Box-score display name of `shooter_player_id`; for a player the box score leaves out, the name the play text gives. |
| `assist_player_id` | Int32 | ESPN athlete id of the passer credited with the assist on a made field goal: `athlete_id_2` (the text's `(X assists)` / `Assisted by X.`). The play text decides it where the slot is empty or the row is typed as another event, and only with a player in the game's box score. |
| `assist_player_name` | String | Box-score display name of `assist_player_id`; for a player the box score leaves out, the name the play text gives. |
| `block_player_id` | Int32 | ESPN athlete id of the player who blocked the shot: `athlete_id_2` on a missed NBA / WNBA field goal (`X blocks Y's ...`), `athlete_id_1` on a college `Block Shot` row (`X Block.`). The play text decides it where the slot is empty or the row is typed as another event, and only with a player in the game's box score. |
| `block_player_name` | String | Box-score display name of `block_player_id`; for a player the box score leaves out, the name the play text gives. |
| `steal_player_id` | Int32 | ESPN athlete id of the player credited with the steal: `athlete_id_2` on an NBA / WNBA turnover (`(X steals)`), `athlete_id_1` on a college `Steal` row (`X Steal.`) and on an older turnover that lists the stealer first. The play text decides it where the slot is empty or the row is typed as another event, and only with a player in the game's box score. |
| `steal_player_name` | String | Box-score display name of `steal_player_id`; for a player the box score leaves out, the name the play text gives. |
| `turnover_player_id` | Int32 | ESPN athlete id of the player charged with the turnover: `athlete_id_1` on a turnover play (`athlete_id_2` when an older play lists the stealer first). The play text decides it where the slot is empty or the row is typed as another event, and only with a player in the game's box score. |
| `turnover_player_name` | String | Box-score display name of `turnover_player_id`; for a player the box score leaves out, the name the play text gives. |
| `foul_player_id` | Int32 | ESPN athlete id of the player charged with the foul (personal, shooting, offensive, loose ball, blocking, take, technical, flagrant): `athlete_id_1` on a foul play (`X personal foul` / `Foul on X.`); ESPN does not name the player fouled. The play text decides it where the slot is empty or the row is typed as another event, and only with a player in the game's box score. |
| `foul_player_name` | String | Box-score display name of `foul_player_id`; for a player the box score leaves out, the name the play text gives. |
| `rebound_player_id` | Int32 | ESPN athlete id of the rebounder: `athlete_id_1` on an offensive or defensive rebound; null on a team rebound. The play text decides it where the slot is empty or the row is typed as another event, and only with a player in the game's box score. |
| `rebound_player_name` | String | Box-score display name of `rebound_player_id`; for a player the box score leaves out, the name the play text gives. |
| `sub_in_player_id` | Int32 | ESPN athlete id of the player entering the game: `athlete_id_1` on an NBA / WNBA substitution (`X enters the game for Y`); the player of a college `X subbing in for TEAM` row. The play text decides it where the slot is empty or the row is typed as another event, and only with a player in the game's box score. |
| `sub_in_player_name` | String | Box-score display name of `sub_in_player_id`; for a player the box score leaves out, the name the play text gives. |
| `sub_out_player_id` | Int32 | ESPN athlete id of the player leaving the game: `athlete_id_2` on an NBA / WNBA substitution; the player of a college `X subbing out for TEAM` row. The play text decides it where the slot is empty or the row is typed as another event, and only with a player in the game's box score. |
| `sub_out_player_name` | String | Box-score display name of `sub_out_player_id`; for a player the box score leaves out, the name the play text gives. |
| `jump_ball_winner_player_id` | Int32 | ESPN athlete id of the jumper who won the jump ball: on an NBA / WNBA jump ball (`A vs. B (C gains possession)`), the jumper (`athlete_id_1` or `athlete_id_2`) on the box-score team of the recoverer C, null when no player gains possession; the player of a college `Jump Ball won by TEAM` row. The play text decides it where the slot is empty or the row is typed as another event, and only with a player in the game's box score. |
| `jump_ball_winner_player_name` | String | Box-score display name of `jump_ball_winner_player_id`. |
| `jump_ball_loser_player_id` | Int32 | ESPN athlete id of the jumper who lost the jump ball: on an NBA / WNBA jump ball, the other jumper (not on the recoverer's team), null when no player gains possession; the player of a college `Jump Ball lost by TEAM` row. The play text decides it where the slot is empty or the row is typed as another event, and only with a player in the game's box score. |
| `jump_ball_loser_player_name` | String | Box-score display name of `jump_ball_loser_player_id`. |
| `jump_ball_recoverer_player_id` | Int32 | ESPN athlete id of the player who gained possession off the jump ball (the winner's teammate): `athlete_id_3` (`(C gains possession)`); NBA / WNBA only. The play text decides it where the slot is empty or the row is typed as another event, and only with a player in the game's box score. |
| `jump_ball_recoverer_player_name` | String | Box-score display name of `jump_ball_recoverer_player_id`; for a player the box score leaves out, the name the play text gives. |
| `shot_distance` | Float64 | Field-goal distance in feet: the play text's `N-foot`, else the distance from the hoop by ESPN's shot coordinates, truncated to whole feet (within a foot of the text where both exist); null on free throws, non-shots and unlocated shots. |
| `is_field_goal` | Boolean | True on a field-goal attempt: a play ESPN marks `shooting_play` that is not a free throw. False otherwise. Files rebuilt after December 23, 2026 let the play text decide first and use this rule when the text names no event. |
| `is_made_shot` | Boolean | True on a made field goal (a field-goal attempt ESPN marks `scoring_play`); False otherwise, free throws included. In files rebuilt after December 23, 2026, when the play text names the shot, its makes or made decides instead. |
| `is_missed_shot` | Boolean | True on a missed field goal (a field-goal attempt that is not a `scoring_play`); False otherwise, free throws included. In files rebuilt after December 23, 2026, when the play text names the shot, its makes or made decides instead. |
| `is_free_throw` | Boolean | True on a free-throw attempt (`type_text` names a free throw); False otherwise. Files rebuilt after December 23, 2026 let the play text decide first and use this rule when the text names no event. |
| `is_rebound` | Boolean | True on a rebound row (`type_text` contains rebound: offensive, defensive, team or dead-ball); False otherwise. Files rebuilt after December 23, 2026 let the play text decide first and use this rule when the text names no event. |
| `is_turnover` | Boolean | True on a turnover row (`type_text` names a turnover, or `Traveling`), but not an older WBB steal row typed `Lost Ball Turnover` (text `X Steal.`) and not the foul half of a pre-2014 `Foul Turnover` row; False otherwise. Files rebuilt after December 23, 2026 let the play text decide first and use this rule when the text names no event. |
| `is_foul` | Boolean | True on a committed foul: `type_text` names a foul, charge, technical, flagrant, take or blocking foul, and the row is no free throw, turnover or blocked-shot row (a pre-2014 `Foul Turnover` row is the foul when its text reads as one, `Foul on X`); False otherwise. Files rebuilt after December 23, 2026 let the play text decide first and use this rule when the text names no event. |
| `is_substitution` | Boolean | True on a substitution row; False otherwise. |
| `is_jump_ball` | Boolean | True on a jump-ball row (`type_text` `Jump Ball`), not a jump-ball violation; False otherwise. |
| `is_timeout` | Boolean | True on a timeout row (`type_text` names a timeout, official and TV timeouts included) that is no turnover; False otherwise. |
| `is_steal` | Boolean | True on a steal: a college row whose text reads `X Steal.`, whatever its type (older WBB types it `Lost Ball Turnover`), a `Steal` row whose text names no other play, or an NBA / WNBA turnover whose text names the stealer (`X steals`, `Stolen by X`, `Y lost ball turnover X`). False otherwise. |
| `is_block` | Boolean | True on a block: a college row whose text reads `X Block.`, whatever its type (WBB 2010-13 types it `PersonalBlock`), a `Block Shot` row whose text names no other play, or an NBA / WNBA field-goal attempt whose text names the blocker (`X blocks`, `Blocked by X`). False otherwise. |
| `shot_family` | String | Family of the field-goal attempt, read from `type_text` and `text` (the shooter's name and the assist clause cut), first match wins: heave, dunk, tip, hook, layup (a finger roll too), else jump_shot; a tip dunk is a dunk with is_tip. Null off field goals. |
| `is_driving` | Boolean | True when the field-goal attempt's `type_text` or text says driving (`Driving Layup Shot`); False otherwise, and off field goals. |
| `is_pullup` | Boolean | True when the field-goal attempt's `type_text` or text says pull-up (`Pullup Jump Shot`); False otherwise, and off field goals. |
| `is_step_back` | Boolean | True when the field-goal attempt's `type_text` or text says step-back (`Step Back Jump Shot`); False otherwise, and off field goals. |
| `is_floater` | Boolean | True when the field-goal attempt's `type_text` or text says floater (`Floating Jump Shot`); False otherwise, and off field goals. |
| `is_turnaround` | Boolean | True when the field-goal attempt's `type_text` or text says turnaround (`Turnaround Jump Shot`); False otherwise, and off field goals. |
| `is_fadeaway` | Boolean | True when the field-goal attempt's `type_text` or text says fadeaway (`Fade Away Jump Shot`); False otherwise, and off field goals. |
| `is_running` | Boolean | True when the field-goal attempt's `type_text` or text says running (`Running Layup Shot`); False otherwise, and off field goals. |
| `is_cutting` | Boolean | True when the field-goal attempt's `type_text` or text says cutting (`Cutting Dunk Shot`); False otherwise, and off field goals. |
| `is_alley_oop` | Boolean | True when the field-goal attempt's `type_text` or text says alley-oop (`Alley Oop Dunk Shot`); False otherwise, and off field goals. |
| `is_putback_type` | Boolean | True when the field-goal attempt's `type_text` or text says putback (`Putback Layup Shot`; the shot's type, not is_putback's timing); False otherwise, and off field goals. |
| `is_tip` | Boolean | True when the field-goal attempt's `type_text` or text says tip (tip, tip-in, tipped) (`Tip Dunk Shot`, college `TipShot`); False otherwise, and off field goals. |
| `is_bank` | Boolean | True when the field-goal attempt's `type_text` or text says bank (`Driving Floating Bank Jump Shot`); False otherwise, and off field goals. |
| `is_reverse` | Boolean | True when the field-goal attempt's `type_text` or text says reverse (`Reverse Layup Shot`); False otherwise, and off field goals. |
| `is_finger_roll` | Boolean | True when the field-goal attempt's `type_text` or text says finger roll (`Finger Roll Layup Shot`); False otherwise, and off field goals. |
| `is_assisted` | Boolean | True on a made field goal whose text credits an assist (`X assists`, `Assisted by X`); False otherwise. |
| `is_blocked` | Boolean | True on a missed field goal that was blocked: its text names the blocker (NBA / WNBA), or a college block row follows it in the game's play order (the next row, or the row after a rebound when the block is at the shot's clock, as ESPN sometimes orders shot, rebound, block). False otherwise. |
| `ft_number` | Int32 | Attempt number of a free throw, the N of its `N of M`, Int32; null off free throws and on a free throw that names none (a technical). |
| `ft_attempts` | Int32 | Free throws in the trip, the M of `N of M`, Int32; null where ft_number is. |
| `ft_kind` | String | Kind of free throw: technical or flagrant when its type or text says so, else regular; null off free throws. |
| `foul_class` | String | Canonical class of a committed foul from `type_text` and `text`, first match wins: double_technical, defensive_three_seconds, flagrant_2, flagrant_1, transition_take, take, shooting_block, blocking, technical (flopping, hanging and bench technicals included), shooting, charge, offensive, loose_ball, away_from_play, clear_path, double_personal, inbound or personal; null off fouls. A college foul (`PersonalFoul`, `Foul on X.`) names no class, so the possession context infers one: offensive when the fouler turns the ball over at its clock, shooting when the other team's regular free throws follow within 5 seconds and its field-goal attempt at that clock came first or the fouling team is short of the bonus, else personal. |
| `is_shooting_foul` | Boolean | True on a shooting foul (foul_class shooting or shooting_block, an inferred college class included); False on other fouls and off fouls. |
| `is_offensive_foul` | Boolean | True on an offensive foul or charge (an inferred college class included); False on other fouls and off fouls. |
| `is_flagrant` | Boolean | True on a flagrant 1 or 2 foul; False on other fouls and off fouls; null on a college foul whose text names no class. |
| `is_technical` | Boolean | True on a technical foul (technical, double technical or defensive three seconds); False on other fouls and off fouls; null on a college foul whose text names no class. |
| `is_take_foul` | Boolean | True on a take or transition-take foul; False on other fouls and off fouls; null on a college foul whose text names no class. |
| `is_looseball_foul` | Boolean | True on a loose-ball foul; False on other fouls and off fouls; null on a college foul whose text names no class. |
| `turnover_type_std` | String | Canonical turnover type, read from the text first, then from `type_text` (not the college catch-all `Lost Ball Turnover`): offensive_goaltending, out_of_bounds_bad_pass, out_of_bounds_lost_ball, out_of_bounds_step, bad_pass, lost_ball, offensive_foul, shot_clock, traveling, backcourt, three_seconds, five_seconds, eight_seconds, ten_seconds, palming, double_dribble, discontinued_dribble, kicked_ball, inbound, lane_violation, jump_ball_violation, illegal_assist, illegal_screen, basket_from_below, too_many_players, excess_timeout or out_of_bounds; unspecified when neither names one; null off turnovers. |
| `is_live_ball_turnover` | Boolean | True on a turnover the other team stole: its text names the stealer. False otherwise. |
| `is_team_turnover` | Boolean | True on a turnover charged to the team: no athlete_id_1, nor a player in rebound_player_name or turnover_player_name, in a game whose plays name athletes, o, or a player id ESPN uses for the team, or text that starts `Team`; False otherwise. |
| `violation_type` | String | Violation kind, from the text first, then from `type_text`: kicked_ball, delay_of_game, defensive_goaltending, illegal_defense, jump_ball, lane, double_lane or no_violation; null on any other row, a violation scored as a turnover included. |
| `timeout_type` | String | Timeout kind: official (an official or TV timeout), short, or full (full or regular); null off timeouts and on a timeout that names no kind. |
| `challenge_outcome` | String | Ruling on a challenge or review row: overturned, stands (upheld) or supported, read from the text first (ESPN's college challenge types are swapped), then the type; null off those rows and on a review that names no ruling. |
| `is_ref_review` | Boolean | True on a referee-initiated review (`ref-initiated` in the type or text); False otherwise. |
| `challenge_timeout_retained` | Boolean | On a challenge or review row, True when the text says the team retains its timeout and False when it names the timeout otherwise; null when the text names no timeout. False off those rows. |
| `is_offensive_rebound` | Boolean | True on a rebound whose type or text says offensive; False otherwise. ESPN's `Deadball Team Rebound` never says offensive, so it is False there. |
| `is_deadball_rebound` | Boolean | True on a rebound whose type or text says dead ball; False otherwise. |
| `is_team_play` | Boolean | True on a rebound or turnover credited to the team (no athlete_id_1, nor a player in rebound_player_name or turnover_player_name, in a game whose plays name athletes, or a player id ESPN uses for the team), or a rebound, turnover, field goal or free throw whose text says team (`team rebound`, a text starting `Team`); False otherwise. |
| `possession_start_type` | String | How the row's possession began: period_start for a period's first possession; otherwise the last hand-over since the previous possession began: after_made_fg, after_made_ft (not a technical or flagrant free throw, after which the ball stays), after_live_ball_turnover, after_dead_ball_turnover, after_jump_ball, or after_def_rebound for a missed shot or free throw that a player's rebound won (ESPN keys that rebound on the new possession); after_other_dead_ball when a team rebound won the miss (out of bounds, an inbound) or no hand-over came, unless a held ball opens the possession at the team rebound's clock (a tie-up on the rebound) or after no hand-over (after_jump_ball). Null on a row in no possession. |
| `is_ato` | Boolean | True on every row of a possession that begins after a team timeout (not an official one) called between the hand-over (or the possession's first-row rebound, or a held ball that opens it as after_jump_ball) and its first field-goal attempt, free throw or turnover; False otherwise; null on a row in no possession. |
| `seconds_into_possession` | Float64 | Period-clock seconds since the possession began, Float64: since the hand-over, the period's start for period_start (12:00 for an NBA quarter, 10:00 for a WNBA or women's college quarter, 20:00 for a half, 5:00 for an overtime), the rebound when the possession's first row is a rebound that won a miss, or the held ball that opens an after_jump_ball possession; never negative. Null on a row in no possession. |
| `is_putback` | Boolean | True on an unassisted field-goal attempt whose previous attempt, rebound, free throw, timeout, held ball or foul (other than one at the shot's own clock) is a player's live (not dead-ball) offensive rebound in the same possession at most 3 seconds earlier (a dead ball since means an inbound came first); False otherwise. |
| `is_and_one` | Boolean | True on a made field goal with a foul by the other team at its clock whose team then shoots the next free throw alone and regular (1 of 1) within 5 seconds, or listed that lone free throw just before the make at the same clock; False when that free throw is a technical or flagrant one, and on other rows; null where the next free throw names no n of m (older ESPN college finals: `missed Free Throw.`). |
| `ft_trip_id` | Int32 | On free-throw rows, the trip, numbered 1, 2, ... in the game by its first row, Int32: a run of one team's free throws, each within 5 seconds of the last, in which the j-th 1 of m, 2 of m, ... of one kind and length make trip j (so rows out of order, two trips run together or a technical keyed inside a trip read right). Null off free throws. |
| `ft_trip_kind` | String | The trip's kind, on its free-throw rows: technical or flagrant (the free throw, or the last foul within 5 seconds, says so), and_one, away_from_play, shooting (the other team's foul at that clock, or the last one within 5 seconds, is a shooting foul) or bonus (a classed non-shooting foul); null off free throws and when no foul tells the kind. |
| `is_end_period_heave` | Boolean | True on a field-goal attempt with 4 seconds or less left in the period that is typed a heave or comes from 40 feet or more (shot_distance); False on other attempts and off field goals; null on an attempt with no period clock. |
| `is_clutch` | Boolean | True in the last 5:00 of regulation's last period (the fourth quarter, or the second half of a halves game) or of an overtime, with the score within 5 points before the play; False otherwise. |
| `team_fouls_period` | Int32 | On a foul row, the fouling team's counted fouls in the foul period so far, this one included, Int32. A pro (NBA, WNBA) foul period is the period, and every foul counts but an offensive foul, a charge, a technical or a defensive three seconds; a college one is the half (the quarter in a quarters game, and an overtime continues the last regulation period's count), and every foul counts but a technical (ESPN names no technical's class). A technical row reads the count so far. Null off fouls and in a game whose first period has no clock. |
| `in_penalty` | Boolean | On a foul row, True when team_fouls_period has reached the penalty: a pro team's fifth foul of a quarter, fourth of an overtime, or second in the period's last two minutes; a college team's seventh of a half (the one-and-one; the tenth is the double bonus) or fifth of a quarter. A pro game in halves (the WNBA through 2005) applies the pro rule per half, with no fourth-foul rule in overtime. Null off fouls and on a foul with no clock. |
| `is_foul_to_give` | Boolean | True on a non-shooting defensive foul (personal, take, loose ball, blocking or inbound; never a transition take or clear-path foul, which give free throws and the ball at any count) that leaves the fouling team short of the penalty, with a shot clock (24 seconds) or less left in the period; False otherwise. Null on a row with no clock. |
| `is_intentional_foul` | Boolean | True on a non-shooting defensive foul by the trailing team, down 1 to 10 points before the play, in the last 60 seconds of regulation's last period or of an overtime (the foul to stop the clock, not the officials' intentional-foul call); False otherwise. Null on a row with no clock and in a game where no made shot moves the home score (a truncated frame). |
| `two_for_one` | String | Pro quarters games only, on every row of the possession: the 2-for-1 choice when the change clock (the previous possession's last row in the period; a period's first possession, its own first row) falls in (33, 46] seconds: went when the first field-goal attempt leaves at least 27 seconds, held when not and the possession ends with 24 or fewer left, other otherwise. Null outside the window, on a row in no possession, and in college and halves games. |
| `is_transition` | Boolean | On every row of the possession: True when it starts after a made field goal or free throw, a defensive rebound or a live-ball turnover, has no team timeout before its first shot (is_ato), and gets that first field-goal attempt within 8 seconds (pro) or 10 (college) of the previous possession's last play (a substitution, timeout, foul or technical free throw logged after it does not count), or of its last row when the possession opens on the defensive rebound; False otherwise; null on a row in no possession. |
| `is_garbage_time` | Boolean | On every row of the possession: True when some row of it, in regulation's last period, has a margin of 25 or more with 10:00 or less left, 20 with 5:00, or 15 with 2:00 (bigballR's bands), or comes in an overtime with a margin of 15 or more. ESPN names no on-floor players, so bigballR's starters clause is not applied. False otherwise; null on a row in no possession. |
| `possession_number` | Int64 | The play's possession, 1-based within the game, Int64: a field-goal attempt, a free throw that is not a technical, a turnover or a rebound names the offense, and a possession runs until such a play is the other team's or the period ends. Null on a play before its period's first play that names an offense. |
| `offense_team_id` | Int32 | ESPN team id of the possession's offense, Int32; null where possession_number is. |
| `chance_number` | Int64 | 1 + the possession's offensive rebounds before this play (team rebounds included; not the dead-ball one between two free throws, one after a technical free throw or one with no time left). Null where possession_number is null. |
| `is_second_chance_possession` | Boolean | The play's possession has an offensive rebound (true on every play of it, before the rebound too). Null where possession_number is null. |
| `is_second_chance_play` | Boolean | The play is after the possession's first offensive rebound, to the end of the possession (chance_number >= 2); the rebound itself is not. Defensive plays in the window are flagged but count nothing. Null where possession_number is null. |
| `sc_play_pts` | Int64 | Points the offense scored on this play as a counted second-chance make: 2, 3 or 1 (a free throw), else 0. A free throw's row whose text tells other baskets too counts each: at least 1, less what the other team's score rose on the row, at most what the offense's rose. |

```python
load_nba_pbp(seasons=2024)
```

## load_nba_percentiles

Release: [espn_nba_percentiles](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_percentiles) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nba_percentiles/percentiles_{season}.parquet`

:::caution[Coverage]
The 1st to 99th percentile of a season's NBA team-games (regular season and playoffs): 99 rows a season, one per percentile, one column per team-game rate, built by sportsdataverse.analytics.basketball_percentiles.basketball_percentiles. Each column is ranked on its own, so a row is not one team's game, and a high rung of tov_pct is a turnover-prone game. The rates are the game page's own. The play-in, the All-Star games and the Cup final are left out. Season is the ending year, so 2026 is 2025-26.
:::

### Returns {#load_nba_percentiles-returns}

| col_name | type | description |
|---|---|---|
| `pctile` | Float64 | Rung of the ladder, 0.01 to 0.99. Every other cell is the value at that quantile of the season's team-games. |
| `pts` | Float64 | Points scored by a team in a game. |
| `possessions` | Float64 | Estimated possessions in the game. |
| `pace` | Float64 | Possessions per 48 minutes. |
| `off_rtg` | Float64 | Points scored per 100 possessions. |
| `net_rtg` | Float64 | Points scored minus points allowed, per 100 possessions. |
| `efg_pct` | Float64 | Effective field-goal percentage as a fraction, (FGM + 0.5 * 3PM) / FGA. |
| `ts_pct` | Float64 | True-shooting percentage as a fraction, points / (2 * (FGA + 0.44 * FTA)). |
| `fg_pct` | Float64 | Field-goal percentage as a fraction. |
| `fg2_pct` | Float64 | Two-point field-goal percentage as a fraction. |
| `fg3_pct` | Float64 | Three-point field-goal percentage as a fraction. |
| `ft_pct` | Float64 | Free-throw percentage as a fraction. |
| `fg3a_rate` | Float64 | Share of field-goal attempts that were threes. |
| `ft_rate` | Float64 | Free-throw attempts per field-goal attempt. |
| `tov_pct` | Float64 | Share of plays ending in a turnover. A high rung is a turnover-prone game, not a good one. |
| `orb_pct` | Float64 | Share of available offensive rebounds the team took. |
| `drb_pct` | Float64 | Share of available defensive rebounds the team took. |
| `ast_pct` | Float64 | Assists per made field goal. |
| `stl_pct` | Float64 | Steals per opponent possession. |
| `blk_pct` | Float64 | Blocks per opponent two-point attempt. |
| `reb` | Float64 | Offensive plus defensive rebounds by a team in a game. Team rebounds are left out: ESPN counts them in some seasons only. |
| `ast` | Float64 | Assists by a team in a game. |
| `stl` | Float64 | Steals by a team in a game. |
| `blk` | Float64 | Blocks by a team in a game. |
| `tov` | Float64 | Turnovers by a team in a game. |
| `season` | Int64 | Season end-year (2026 = the 2025-26 season). |
| `team_games` | Int64 | Regular-season and playoff team-games the ladder ranks. |

```python
load_nba_percentiles(seasons=2026)
```

## load_nba_game_rosters

Release: [espn_nba_game_rosters](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_game_rosters) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nba_game_rosters/game_rosters_{season}.parquet` · [dataset page](https://github.com/sportsdataverse/hoopR-nba-data/blob/main/docs/datasets/game_rosters.md)
### Returns {#load_nba_game_rosters-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int32 | Season year. |
| `game_id` | Int32 | Unique game identifier. |
| `team_id` | Int32 | Unique team identifier. |
| `team_slug` | String | URL-safe team identifier (e.g. 'lasvegas-aces' / 'aces'). |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `team_display_name` | String | Full team display name. |
| `home_away` | String | Game venue label ('home' or 'away'). |
| `athlete_id` | Int32 | Unique athlete identifier (ESPN). |
| `athlete_uid` | String | ESPN athlete UID (universal identifier). |
| `athlete_guid` | String | ESPN athlete GUID. |
| `athlete_display_name` | String | Athlete display name (full). |
| `athlete_short_name` | String | Athlete short display name. |
| `athlete_first_name` | String | Player's given (first) name as listed on the game roster. It can be null, and in the 2002 season release it is null on every row. |
| `athlete_last_name` | String | Player's family (last) name as listed on the game roster. It can be null, and in the 2002 season release it is null on every row. |
| `athlete_jersey` | String | Athlete jersey number. |
| `athlete_position` | String | Athlete position. |
| `athlete_headshot` | String | URL of the player's headshot image. |
| `starter` | Boolean | TRUE if the player was in the starting lineup; FALSE otherwise. |
| `did_not_play` | Boolean | TRUE if the player did not appear in the game. |
| `active` | Boolean | TRUE if the row represents an active record (player / team / season). |
| `ejected` | Boolean | TRUE if the player was ejected from the game. |
| `reason` | String | Reason. |

```python
load_nba_game_rosters(seasons=2002)
```

## load_nba_officials

Release: [espn_nba_officials](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_officials) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nba_officials/officials_{season}.parquet` · [dataset page](https://github.com/sportsdataverse/hoopR-nba-data/blob/main/docs/datasets/officials.md)
### Returns {#load_nba_officials-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int32 | Season year. |
| `game_id` | Int32 | Unique game identifier. |
| `official_full_name` | String | Full name of an on-court game official as ESPN publishes it in the summary gameInfo.officials array; it is identical to official_display_name in every released NBA row. |
| `official_display_name` | String | ESPN's display-form name for the official, falling back to the full name when ESPN omits it; it never diverges from official_full_name in the released NBA data. |
| `official_position` | String | ESPN's label for the official's assignment slot; the NBA summary feed only ever ships Referee, so this reads the same on every released row. |
| `official_position_id` | Int32 | ESPN's numeric identifier for the official's assignment slot, constant at 40 (Referee) across every released NBA season. |
| `official_order` | Int32 | The official's listing index within the game's crew as ESPN orders them, normally 1 through 3 for a three-person crew; a fourth entry appears in a small share of recent-season games and the sequence is not guaranteed to be gap-free. |

```python
load_nba_officials(seasons=2002)
```

## load_nba_shots

Release: [espn_nba_shots](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_shots) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nba_shots/shots_{season}.parquet` · [dataset page](https://github.com/sportsdataverse/hoopR-nba-data/blob/main/docs/datasets/shots.md)
### Returns {#load_nba_shots-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | Int32 | Unique game identifier. |
| `season` | Int32 | Season year. |
| `period_number` | Int32 | Numeric period (1-4 for quarters; 5+ for OT). |
| `clock_display_value` | String | Game clock display string (e.g. '8:32'). |
| `team_id` | Int32 | Unique team identifier. |
| `athlete_id_1` | Int32 | Primary athlete identifier (e.g. shooter). |
| `athlete_id_2` | Int32 | Secondary athlete identifier (e.g. assister / fouler). |
| `type_id` | Int32 | Type identifier (numeric). |
| `type_text` | String | Display text for the type field. |
| `scoring_play` | Boolean | TRUE if the play resulted in points scored. |
| `score_value` | Int32 | Point value of the play (2 / 3 / 1). |
| `coordinate_x` | Float64 | X coordinate on the court (half-court layout). |
| `coordinate_y` | Float64 | Y coordinate on the court (half-court layout). |
| `coordinate_x_raw` | Float64 | X coordinate as returned by the API before any adjustment. |
| `coordinate_y_raw` | Float64 | Y coordinate as returned by the API before any adjustment. |
| `athlete_name_1` | String | Name of the shooter on the attempt. |
| `athlete_name_2` | String | Name of the secondary athlete on the attempt (e.g. the assister). |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
| `team_mascot` | String | Mascot (nickname) portion of the shooting team's name. |
| `team_abbrev` | String | Abbreviation for team. |

```python
load_nba_shots(seasons=2002)
```

## load_nba_standings

Release: [espn_nba_standings](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_standings) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nba_standings/standings_{season}.parquet` · [dataset page](https://github.com/sportsdataverse/hoopR-nba-data/blob/main/docs/datasets/standings.md)
### Returns {#load_nba_standings-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int32 | Season year. |
| `group_id` | String | ESPN group id. |
| `group_name` | String | Full name of the standings grouping (conference) the team sits in (e.g., "Eastern Conference"). |
| `group_abbreviation` | String | ESPN's abbreviated label for the standings grouping the team sits in (e.g., "East"). |
| `group_short_name` | String | ESPN's short name for the standings grouping the team sits in, read from the group node's shortName; the NBA standings payload supplies only the group name and abbreviation, so this is null throughout. |
| `team_id` | Int32 | Unique team identifier. |
| `team_uid` | String | ESPN universal team identifier (UID format 's:40~l:...~t:...'). |
| `team_slug` | String | URL-safe team identifier (e.g. 'lasvegas-aces' / 'aces'). |
| `team_location` | String | Team city or location string. |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `team_display_name` | String | Full team display name. |
| `team_short_display_name` | String | Short team display name (e.g. 'Aces'). |
| `team_color` | String | Team primary color (hex without leading '#'). |
| `team_alternate_color` | String | Team alternate color (hex without leading '#'). |
| `team_logo` | String | Team logo image URL. |
| `stat_name` | String | Stat key. |
| `stat_display_name` | String | Stat display name. |
| `stat_short_display_name` | String | Compact display label for the standings statistic on this row (e.g., "OPP PPG", "CLINCH"). |
| `stat_description` | String | ESPN's prose gloss for the standings statistic on this row; for the clincher stat it is not a fixed label but the team's actual status text, such as Clinched Playoff Berth or Eliminated From Playoff. |
| `stat_abbreviation` | String | ESPN's short code for the standings statistic, such as PCT, GB or OPP PPG; it is null for the four record-style splits (Home, Road, vs. Conf., vs. Div.), which ship no abbreviation. |
| `stat_type` | String | Stat type code (e.g. "win", "loss"). |
| `display_value` | String | Display-formatted value. |
| `value` | Float64 | Numeric or string value field. |

```python
load_nba_standings(seasons=2002)
```

## load_nba_draft

Release: [espn_nba_draft](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_draft) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nba_draft/draft_{season}.parquet` · [dataset page](https://github.com/sportsdataverse/hoopR-nba-data/blob/main/docs/datasets/draft.md)
### Returns {#load_nba_draft-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int32 | Season year. |
| `round` | Int32 | Draft round the pick was made in, starting at 1. |
| `round_display_name` | String | ESPN's display label for the draft round a pick belongs to, read from the round object's displayName; the NBA payload supplies no round metadata, so this is null for every released season 2003 through 2025. |
| `pick` | Int32 | Pick number within the round. |
| `overall_pick` | Int32 | Pick number counted across all rounds. |
| `pick_traded` | String | ESPN's traded flag for the pick, carried through as a string rather than a boolean; every released NBA row reads FALSE, so it does not currently identify traded picks. |
| `pick_notes` | String | Free-text note ESPN can attach to a pick, read from the pick's notes or note field; the NBA draft payload never populates it, so it is null across all released seasons. |
| `athlete_id` | Int32 | Unique athlete identifier (ESPN). |
| `athlete_uid` | String | ESPN athlete UID (universal identifier). |
| `athlete_guid` | String | ESPN athlete GUID. |
| `athlete_first_name` | String | First name of the drafted player (e.g., "Cooper"). |
| `athlete_last_name` | String | Last name of the drafted player (e.g., "Flagg"). |
| `athlete_full_name` | String | Full name of the drafted player, first and last name joined (e.g., "Cooper Flagg"). |
| `athlete_display_name` | String | Athlete display name (full). |
| `athlete_short_name` | String | Athlete short display name. |
| `athlete_height` | String | Listed height of the drafted player as a feet-and-inches display string (e.g., "6' 8\""). |
| `athlete_weight` | String | Listed weight of the drafted player as a display string in pounds (e.g., "221 lbs"). |
| `athlete_position_abbreviation` | String | Athlete position abbreviation (G / F / C). |
| `athlete_position_name` | String | Athlete position ('Guard', 'Forward', 'Center'). |
| `athlete_headshot_href` | String | Athlete headshot image URL. |
| `college_id` | Int32 | ESPN id of the player's college; null when ESPN lists none. |
| `college_name` | String | Name of the player's college; null when ESPN lists none. |
| `college_short_name` | String | Short name of the player's college; null when ESPN lists none. |
| `college_abbreviation` | String | Abbreviation of the drafted player's college taken from the pick's nested college block; the ESPN NBA draft feed omits that block entirely, so this and the other college columns are null throughout. |
| `team_id` | Int32 | Unique team identifier. |
| `team_uid` | String | ESPN universal team identifier (UID format 's:40~l:...~t:...'). |
| `team_slug` | String | URL-safe team identifier (e.g. 'lasvegas-aces' / 'aces'). |
| `team_location` | String | Team city or location string. |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `team_display_name` | String | Full team display name. |
| `team_short_display_name` | String | Short team display name (e.g. 'Aces'). |
| `team_color` | String | Team primary color (hex without leading '#'). |
| `team_alternate_color` | String | Team alternate color (hex without leading '#'). |
| `team_logo` | String | Team logo image URL. |

```python
load_nba_draft(seasons=2025)
```

## load_nba_rosters

Release: [espn_nba_rosters](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_rosters) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nba_rosters/rosters_{season}.parquet` · [dataset page](https://github.com/sportsdataverse/hoopR-nba-data/blob/main/docs/datasets/rosters.md)
### Returns {#load_nba_rosters-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int32 | Season year. |
| `team_id` | Int32 | Unique team identifier. |
| `team_slug` | String | URL-safe team identifier (e.g. 'lasvegas-aces' / 'aces'). |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `team_display_name` | String | Full team display name. |
| `team_short_display_name` | String | Short team display name (e.g. 'Aces'). |
| `team_color` | String | Team primary color (hex without leading '#'). |
| `team_alternate_color` | String | Team alternate color (hex without leading '#'). |
| `team_logo` | String | Team logo image URL. |
| `athlete_id` | Int32 | Unique athlete identifier (ESPN). |
| `uid` | String | ESPN UID string. |
| `guid` | String | Stable cross-league team GUID. |
| `full_name` | String | Player's full name. |
| `display_name` | String | Display name. |
| `short_name` | String | Short display name. |
| `first_name` | String | Player's first name. |
| `last_name` | String | Player's last name. |
| `jersey` | String | Jersey number worn by the player. |
| `position_abbreviation` | String | Position abbreviation ('G' / 'F' / 'C'). |
| `position_name` | String | Listed roster position ('Guard', 'Forward', 'Center'). |
| `position_id` | String | Unique position identifier. |
| `height` | String | Player height (string e.g. '6-2' or inches). |
| `weight` | String | Player weight in pounds. |
| `age` | String | Player age (in years). |
| `date_of_birth` | String | Date of birth (YYYY-MM-DD). |
| `birth_place_city` | String | Birth place city. |
| `birth_place_state` | String | Birth place state. |
| `birth_place_country` | String | Birth place country. |
| `experience_years` | String | Experience years. |
| `experience_display_value` | String | Experience display value. |
| `headshot_href` | String | Headshot image URL. |
| `headshot_alt` | String | Alternative-text label for the headshot. |
| `link_web` | String | Web link / URL. |
| `status_id` | String | Status identifier. |
| `status_name` | String | Status label. |
| `status_type` | String | Status type. |

```python
load_nba_rosters(seasons=2025)
```

## load_nba_depth_charts

Release: [espn_nba_depthcharts](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_depthcharts) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nba_depthcharts/depthcharts_{season}.parquet`

:::caution[Coverage]
ESPN team depth charts, snapshotted daily: one row per (as_of_date, team, position slot, depth rank), so filter to one as_of_date (the latest is the current chart) before counting players. The release starts with the 2026-27 season (season 2027), first snapshot 2026-09-08.
:::

### Returns {#load_nba_depth_charts-returns}

| col_name | type | description |
|---|---|---|
| `as_of_date` | Date | Date of the daily snapshot the row belongs to; one ESPN depth chart per team per as_of_date, so filter to one date (the latest is the current chart). |
| `league` | String | League slug of the source ESPN depth chart, always 'nba'. |
| `season` | Int64 | ESPN season, the ENDING year (2027 = 2026-27). |
| `season_type` | Int64 | ESPN season type at the snapshot (1 preseason, 2 regular season). |
| `team_id` | Int64 | ESPN NBA team id of the depth chart (Int64, e.g. 1 for the Atlanta Hawks), the id the ESPN NBA schedule and box releases carry. |
| `team_display_name` | String | Full team name as ESPN displays it (e.g. 'Atlanta Hawks'). |
| `team_abbreviation` | String | ESPN team abbreviation (e.g. 'ATL'). |
| `group_id` | Int64 | ESPN depth-chart group id; NBA teams publish a single group, 1. |
| `group_name` | String | Name of the ESPN depth-chart group, 'Depth Chart' for every NBA row. |
| `position_slot` | String | Lower-case position key of the slot on the chart (pg, sg, sf, pf, c). |
| `position_id` | Int64 | ESPN position id of the slot (1 PG, 2 SG, 5 SF, 6 PF, 9 C). |
| `position_abbreviation` | String | Upper-case position abbreviation of the slot (PG, SG, SF, PF, C). |
| `position_name` | String | Full position name of the slot (e.g. 'Point Guard'). |
| `depth_rank` | Int64 | Order of the athlete within the slot, 1 = starter; the chart lists each team's whole roster. |
| `athlete_id` | Int64 | ESPN athlete id of the listed player. |
| `athlete_display_name` | String | Player's full name as ESPN displays it. |
| `athlete_short_name` | String | Player's abbreviated name as ESPN displays it (e.g. 'O. Okongwu'). |
| `espn_timestamp` | String | ESPN's payload timestamp at capture, ISO 8601 UTC text; the time ESPN served the chart, not when the chart was last edited. |

```python
load_nba_depth_charts(seasons=2027)
```

## load_nba_best_stretches

Release: [nba_best_stretches](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_best_stretches) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_best_stretches/nba_best_stretches.parquet`

:::caution[Coverage]
One season-less file: one row per player and window of one to five straight regular seasons from 1996-97, from one regularized plus-minus fit over all of the window's possessions, in points per 100 possessions. A player needs at least 2,000 offensive possessions a season on average and 1,000 in every season of the window. Compare ratings only within one n_seasons: a longer window is pulled toward zero less. The typical rating_se is about 2.3 for one season and 1.4 for five, so the top places are close to ties.
:::

### Returns {#load_nba_best_stretches-returns}

| col_name | type | description |
|---|---|---|
| `n_seasons` | Int64 | Length of the window in seasons, 1 to 5. Compare ratings only within one length. |
| `first_season` | Int64 | First season of the window (END year: 2025 for 2024-25). |
| `last_season` | Int64 | Last season of the window (END year). |
| `decade` | Int64 | Decade of the window's last season, e.g. 2010 for 2010 to 2019. |
| `player_id` | Int64 | stats.nba.com player identifier; joins to the nba_stats loaders. |
| `player_name` | String | Player's full name. |
| `rating` | Float64 | Regularized plus-minus per 100 possessions over the whole window, o_rating plus d_rating. Zero is the league average over the window. |
| `o_rating` | Float64 | Offensive part of rating, in points per 100 possessions. |
| `d_rating` | Float64 | Defensive part of rating, in points per 100 possessions; positive is good defense. |
| `rating_se` | Float64 | Standard error of rating, in points per 100 possessions. |
| `off_poss` | Int64 | Offensive possessions the player was on the floor for in the window (regular season). |
| `def_poss` | Int64 | Defensive possessions the player was on the floor for in the window (regular season). |
| `min_season_poss` | Int64 | Offensive possessions in the window's lightest season; at least 1,000 in every row. |
| `rating_rank` | Int64 | Rank of rating among every window of the same length, 1 the best. |
| `window_rank` | Int64 | Rank of rating among the players of the same window (same length and first season), 1 the best. |
| `player_best` | Boolean | True for the player's best window of that length. |

```python
load_nba_best_stretches()
```

## load_nba_college_seasons

Release: [nba_college_to_pro](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_college_to_pro) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_college_to_pro/mens_college_seasons_to_nba.parquet`

:::caution[Coverage]
One season-less file: one row per men's college player and season on ESPN from 2002-03 on, with box plus-minus from 2005-06 and, where the player is linked to an NBA person, the later draft slot and NBA regular-season totals. The NBA columns are null for a player who was never linked, which is not proof of never having played in the NBA. load_nba_players_from_college has one row per NBA person.
:::

### Returns {#load_nba_college_seasons-returns}

| col_name | type | description |
|---|---|---|
| `espn_id` | String | ESPN college player id as text. |
| `college_name` | String | Player's name on ESPN's college pages. |
| `season` | Int64 | College season END year (2025 for 2024-25). |
| `team_id` | String | ESPN college team id as text. |
| `min` | Float64 | Minutes the box plus-minus covers; null before 2005-06. |
| `box_obpm` | Float64 | Offensive box plus-minus per 100 possessions, from load_mbb_player_value; null before 2005-06. |
| `box_dbpm` | Float64 | Defensive box plus-minus per 100 possessions, from load_mbb_player_value; null before 2005-06. |
| `box_bpm` | Float64 | Box plus-minus per 100 possessions, from load_mbb_player_value; null before 2005-06. |
| `gp` | Float64 | Games played in the season. |
| `mpg` | Float64 | Minutes per game. |
| `college_team` | String | College team's full name on ESPN. |
| `class_year` | Int64 | Draft year, or for an undrafted player the year before the first NBA season; null when not linked. |
| `nba_id` | String | stats.nba.com player identifier as text; null when the player isn't linked to an NBA person. |
| `drafted` | Boolean | True if the player was later picked in an NBA draft; null when not linked. |
| `draft_year` | Int64 | Year of the NBA draft the player was picked in; null if undrafted. |
| `draft_round` | Int64 | Draft round; null if undrafted. |
| `overall_pick` | Int64 | Overall draft pick; null if undrafted. |
| `college_match` | String | How the college and NBA player were linked: 'espn_id', 'draft_slot', 'name_school', 'name_variant' or 'name_only'; null when not linked. |
| `nba_seasons` | Int64 | NBA regular seasons played, through the last finished one. |
| `nba_games` | Int64 | NBA regular-season games played. |
| `nba_minutes` | Float64 | NBA regular-season minutes played. |
| `nba_war` | Float64 | Wins above replacement summed over the NBA regular seasons, from load_nba_player_impact. |
| `first4_minutes` | Float64 | NBA regular-season minutes in the four seasons after the class year. |
| `first4_war` | Float64 | Wins above replacement in the four seasons after the class year. |
| `first4_complete` | Boolean | True when all of the four seasons after the class year have been played. Don't train on career totals where it is False. |
| `best_adj_rapm` | Float64 | Best single-season adjusted plus-minus (adj_rapm of load_nba_player_impact) with at least 1,000 offensive possessions; null without such a season. |
| `years_before_class` | Int64 | class_year minus season: 0 for the last season before the draft; null when not linked. |

```python
load_nba_college_seasons()
```

## load_nba_current_impact

Release: [nba_current_impact](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_current_impact) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_current_impact/nba_current_impact_{season}.parquet`

:::caution[Coverage]
One row per player per weekly as_of date: the player's current impact entering that date, from the box prior and the games played before it. Filter to one as_of for a point-in-time table; never use a row whose as_of is after the decision date. Lists players whose last game is within 365 days of as_of; only regular-season games count. The last rating date can fall several days before the regular season ends, so those final games are not rated. Season is the ending year, so 2026 is 2025-26.
:::

### Returns {#load_nba_current_impact-returns}

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA stats person id. |
| `as_of` | Date | The rating date: only games dated strictly before it are used. |
| `season` | Int64 | Season of the as_of dates, the ending year (2026 = 2025-26). |
| `o_current_impact` | Float64 | Expected offensive impact per 100 on as_of: o_prior plus the Kalman-filtered offensive deviation from it. |
| `d_current_impact` | Float64 | Expected defensive impact per 100 on as_of (positive = good defense): d_prior plus the filtered defensive deviation. |
| `current_impact` | Float64 | o_current_impact + d_current_impact. |
| `o_prior` | Float64 | The offensive box prior in force on as_of (the latest prior_date on or before it), per 100. |
| `d_prior` | Float64 | The defensive box prior in force on as_of, per 100 (positive = good defense). |
| `off_poss` | Int64 | Offensive possessions this season before as_of (0 for a player carried from an earlier season who has not played in this one). |
| `def_poss` | Int64 | Defensive possessions this season before as_of. |
| `last_game_date` | Date | Date of the player's last game before as_of in the input. |
| `o_prior_weight` | Float64 | Prior weight of o_current_impact (0-1): the offensive deviation's posterior variance over its variance with no game updates. Equals the box prior's weight in the estimate while the prior is fixed and no shock falls between the player's games, and sits above it with shocks. Near 1 for a player with few games; falls as the player's games (this season's and carried earlier ones) accumulate, and a season, team-change or drift shock raises it. |
| `d_prior_weight` | Float64 | Prior weight of d_current_impact (0-1): the same variance ratio for the defensive deviation. |
| `prior_weight` | Float64 | Prior weight of current_impact (0-1): the net (offense + defense) deviation's posterior variance over its no-update variance. |

```python
load_nba_current_impact(seasons=2026)
```

## load_nba_shot_value

Release: [nba_shot_value](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_shot_value) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_shot_value/nba_shot_value_{season}.parquet`

:::caution[Coverage]
One row per shooter per season: makes and points above the shot-make model's expectation, regressed shooting talent and shot-selection quality. The shot-make booster was trained on the 2022-23 to 2024-25 regular seasons and its walk-forward check starts in 2018-19, so xfg before then is not validated (recentering still matches each season's make rate); it reads the play-by-play shot label, so it credits part of the shooter's skill to the shot. Season is the ending year, so 2026 is 2025-26.
:::

### Returns {#load_nba_shot_value-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | NBA season, ending year (2026 = 2025-26). |
| `player_id` | Int64 | NBA stats person id of the shooter. |
| `player_name` | String | Shooter's surname as the shots table writes it (e.g. Jokić), from their last attempt for team_id. |
| `team_id` | Int64 | Team with the player's most regular-season attempts (lowest team id on a tie). |
| `n_att` | Int64 | Regular-season located field-goal attempts (two and three; only players with 50 or more are listed). |
| `actual_makes` | Int64 | Field goals made on those attempts. |
| `exp_makes` | Float64 | Expected makes: the sum of each attempt's xfg (the shot-make model, recentered to the season's regular-season make rate). |
| `points_above_expected` | Float64 | Field-goal points scored minus xpoints over the attempts (free throws excluded). Positive = scored more than the shots' make chances imply. |
| `raw_above_pct` | Float64 | Makes above expected per attempt, (actual_makes - exp_makes) / n_att, as a fraction (0.05 = 5 points of FG%). |
| `talent_pct` | Float64 | raw_above_pct shrunk toward 0 by n_att / (n_att + 58.1): the regressed shooting-talent estimate, a fraction. Positive = better shooter than their shots' make chances. |
| `xev_per_shot` | Float64 | Mean expected points per attempt (xfg x shot value): the value of the looks they take, independent of makes. |
| `league_xev_per_shot` | Float64 | League mean expected points per regular-season attempt that season (every shooter, not only the listed ones); the same on every row. |
| `selection_quality` | Float64 | xev_per_shot minus league_xev_per_shot, points per shot. Positive = higher-value looks than the league average (rim and three heavy). The model reads the shot type, so this also credits shot type. |

```python
load_nba_shot_value(seasons=2026)
```

## load_nba_shot_xfg

Release: [nba_shot_value](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_shot_value) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_shot_value/nba_shot_xfg_{season}.parquet`

:::caution[Coverage]
One row per field-goal attempt, scored by the shot-make model (xfg, xpoints). The shot-make booster was trained on the 2022-23 to 2024-25 regular seasons and its walk-forward check starts in 2018-19, so xfg before then is not validated (recentering still matches each season's make rate); it reads the play-by-play shot label, so it credits part of the shooter's skill to the shot. Season is the ending year, so 2026 is 2025-26.
:::

### Returns {#load_nba_shot_xfg-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | String | NBA stats game id (10-character string, e.g. 0022500001). |
| `season` | Int64 | NBA season, ending year (2026 = 2025-26). |
| `season_type_id` | String | Third digit of the game id: '2' regular season, '4' playoffs, '5' play-in, '6' NBA Cup final. |
| `period` | Int64 | Period of the shot (5 and up are overtimes). |
| `clock` | String | Game clock remaining in the period at the shot, ISO 8601 duration (e.g. PT11M36.00S). |
| `team_id` | Int64 | NBA stats id of the shooting team. |
| `person_id` | Int64 | NBA stats person id of the shooter (load_nba_shot_value calls it player_id). |
| `shot_value` | Int64 | Points the shot is worth if made (2 or 3). |
| `shot_distance` | Int64 | Shot distance in feet as the play-by-play records it (whole feet). The model does not read it; it uses the distance from x_legacy / y_legacy. |
| `x_legacy` | Int64 | Shot location, tenths of a foot left or right of the hoop. |
| `y_legacy` | Int64 | Shot location, tenths of a foot from the hoop toward half court. |
| `action_type` | String | Play-by-play action (Made Shot or Missed Shot). |
| `sub_type` | String | Play-by-play shot type (e.g. Jump Shot, Driving Layup Shot), written by the scorer after the play. |
| `shot_result` | String | Made or Missed. |
| `xfg_booster` | Float64 | Raw make chance (0-1) from the bundled shot-make booster (location, value and shot type; trained on the 2022-23 to 2024-25 regular seasons), before recentering. |
| `xfg` | Float64 | Make chance (0-1): xfg_booster after one logit shift per season so the regular-season mean equals that season's observed regular-season make rate. Every season type gets the same shift. |
| `xpoints` | Float64 | Expected points of the attempt: xfg x shot_value. |

```python
load_nba_shot_xfg(seasons=2026)
```
