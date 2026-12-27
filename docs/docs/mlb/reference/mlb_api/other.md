---
title: "MLB — MLB Stats API — Other: pbp–person_game"
sidebar_label: "Other: pbp–person_game"
sidebar_position: 8
description: "MLB — MLB Stats API — Other: pbp–person_game — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# MLB — MLB Stats API — Other: pbp–person_game

## mlb_pbp

GET /api/v1.1/game/{gamePk}/feed/live — live firehose (v1.1).

**Endpoint URL:** `GET https://statsapi.mlb.com/api/v1.1/game/{game_pk}/feed/live`

**Valid URL:** [https://statsapi.mlb.com/api/v1.1/game/716390/feed/live](https://statsapi.mlb.com/api/v1.1/game/716390/feed/live)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `game_pk` | `game_pk` |  | `Y` |  | game_pk path parameter. |
| `language` | `language` |  |  | `Y` | language query parameter. |
| `timecode` | `timecode` |  |  | `Y` | timecode query parameter. |
| `hydrate` | `hydrate` |  |  | `Y` | hydrate query parameter. |
| `fields` | `fields` |  |  | `Y` | fields query parameter. |

### Returns {#mlb_pbp-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_pk` | Int64 | MLB id of the game. |
| `game_date` | String | Official date of the game (YYYY-MM-DD), the ballpark's own day. |
| `at_bat_index` | Int64 | Number of the plate appearance in the game, from 0. |
| `index` | Int64 | Number of the event within its plate appearance, from 0. |
| `pitch_number` | Int64 | Number of the pitch within its plate appearance, from 1; null on other events. |
| `player_id` | Int64 | MLBAM id of the player an action is about, such as the substitute who comes in. |
| `details_away_score` | Int64 | Runs of the visitors after the event, on actions such as a steal; null on pitches. |
| `details_home_score` | Int64 | Runs of the home team after the event, on actions such as a steal; null on pitches. |
| `details_disengagement_num` | Int64 | How many times the pitcher has stepped off or thrown to a base in the plate appearance; null before 2023. |
| `base` | Int64 | Base a pickoff throw or a runner's action is about (1, 2 or 3). |
| `count_balls` | Int64 | Balls as the feed gives them on the event, which is after a pitch; `count_balls_start` is before it. |
| `count_strikes` | Int64 | Strikes as the feed gives them on the event, which is after a pitch; `count_strikes_start` is before it. |
| `count_outs` | Int64 | Outs as the feed gives them on the event. On a pitch they are the outs when it was thrown. |
| `pitch_data_zone` | Int64 | Part of the strike zone the pitch crossed (1 to 9 inside, 11 to 14 outside); null where pitches aren't tracked. |
| `pitch_data_breaks_spin_rate` | Int64 | Spin of the pitch in revolutions per minute. |
| `pitch_data_breaks_spin_direction` | Int64 | Direction of the pitch's spin axis in degrees. |
| `replaced_player_id` | Int64 | MLBAM id of the player a substitute takes over from. |
| `umpire_id` | Int64 | MLBAM id of the umpire, on events about an umpire such as a change of umpire. |
| `details_violation_player_id` | Int64 | MLBAM id of the player charged with a pitch-timer violation. |
| `review_details_challenge_team_id` | Int64 | MLB id of the team that asked for a review of this event. |
| `review_details_player_id` | Int64 | MLBAM id of the player who asked for a review of this event. |
| `start_time` | String | When the event began, in UTC (ISO 8601). |
| `end_time` | String | When the event ended, in UTC (ISO 8601). |
| `type` | String | Kind of event: `pitch`, `action` (substitution, steal, mound visit), `pickoff`, `stepoff` or `no_pitch`. |
| `play_id` | String | MLB's unique id of the pitch or pickoff throw, the one Baseball Savant videos use. |
| `pfx_id` | String | Id of the pitch in the older PITCHf/x system. |
| `action_play_id` | String | Id of the pitch on which an action, such as a steal, took place. |
| `batting_order` | String | Lineup place of the player an action is about, as in the box score (`300` third, `301` his first substitute). |
| `injury_type` | String | Part of the body hurt, on an injury event. |
| `details_description` | String | What happened in the event, in words. |
| `details_event` | String | Name of the action (Stolen Base 2B, Pitching Substitution); null on pitches. |
| `details_event_type` | String | Code of the action (`stolen_base_2b`, `pitching_substitution`); null on pitches. |
| `details_code` | String | Code of the call on a pitch, or of the base on a pickoff throw. |
| `details_call_code` | String | Code of the call on a pitch: B ball, C called strike, S swinging strike, F foul, and X, D or E for a ball in play. |
| `details_call_description` | String | The call on a pitch in words (Called Strike, In play, out(s)). |
| `details_type_code` | String | Code of the pitch type (FF four-seam fastball, SL slider); null where pitches aren't tracked. |
| `details_type_description` | String | Name of the pitch type (Four-Seam Fastball, Slider). |
| `details_ball_color` | String | Color MLB's Gameday draws the pitch in, by its result, as an `rgba()` text. |
| `details_trail_color` | String | Color MLB's Gameday draws the pitch's path in, by its type, as an `rgba()` text. |
| `details_violation_type` | String | Kind of rule violation (`pitcher_pitch_timer`, `batter_pitch_timer`). |
| `details_violation_description` | String | The rule violation in words (Pitcher Pitch Timer Violation). |
| `details_violation_player_full_name` | String | Name of the player charged with a pitch-timer violation. |
| `hit_data_trajectory` | String | How the ball left the bat: `ground_ball`, `line_drive`, `fly_ball`, `popup`, `bunt_grounder` or `bunt_popup`. |
| `hit_data_hardness` | String | How hard the scorer judged the ball was hit: `soft`, `medium` or `hard`. |
| `hit_data_location` | String | Fielding position the ball was hit to (1 pitcher to 9 right field; 78 is between left and center). |
| `position_code` | String | Code of the fielding position a substitute takes (1 pitcher to 9 right field, 10 designated hitter). |
| `position_name` | String | Name of the position a substitute takes. |
| `position_type` | String | Kind of position a substitute takes (Pitcher, Infielder, Outfielder). |
| `position_abbreviation` | String | Abbreviation of the position a substitute takes (P, SS, PH). |
| `review_details_review_type` | String | MLB's code for what was reviewed on this event, such as MJ for a challenged ball or strike. |
| `review_details_player_full_name` | String | Name of the player who asked for a review of this event. |
| `is_pitch` | Boolean | Whether the event is a pitch. |
| `is_base_running_play` | Boolean | Whether the action moved a runner, such as a steal or a wild pitch. |
| `is_substitution` | Boolean | Whether the event is a substitution. |
| `details_is_in_play` | Boolean | Whether the pitch was put in play. |
| `details_is_strike` | Boolean | Whether the pitch counts as a strike, fouls included. |
| `details_is_ball` | Boolean | Whether the pitch was a ball. |
| `details_is_out` | Boolean | Whether the event made an out. |
| `details_is_scoring_play` | Boolean | Whether a run scored on the action. |
| `details_has_review` | Boolean | Whether the event was reviewed. |
| `details_from_catcher` | Boolean | Whether a pickoff throw came from the catcher. |
| `details_runner_going` | Boolean | Whether a runner was going on the pitch. |
| `review_details_is_overturned` | Boolean | Whether the review changed the call on this event. |
| `review_details_in_progress` | Boolean | Whether the review was still going when the feed was read. |
| `pitch_data_start_speed` | Float64 | Speed of the pitch out of the hand, in miles per hour. |
| `pitch_data_end_speed` | Float64 | Speed of the pitch as it crosses the plate, in miles per hour. |
| `pitch_data_strike_zone_top` | Float64 | Top of the batter's strike zone, in feet above the ground. |
| `pitch_data_strike_zone_bottom` | Float64 | Bottom of the batter's strike zone, in feet above the ground. |
| `pitch_data_strike_zone_width` | Float64 | Width of the strike zone, in inches. |
| `pitch_data_strike_zone_depth` | Float64 | How far behind the front of the plate the zone is measured, in inches. |
| `pitch_data_type_confidence` | Float64 | MLB's confidence in the pitch type; its scale has changed over the years. |
| `pitch_data_plate_time` | Float64 | Seconds from the pitcher's hand to the plate. |
| `pitch_data_extension` | Float64 | How far in front of the rubber the ball was let go, in feet. |
| `pitch_data_coordinates_a_x` | Float64 | Sideways acceleration of the pitch, in feet per second squared. |
| `pitch_data_coordinates_a_y` | Float64 | Acceleration of the pitch along the line to the plate, in feet per second squared. |
| `pitch_data_coordinates_a_z` | Float64 | Vertical acceleration of the pitch, in feet per second squared. |
| `pitch_data_coordinates_pfx_x` | Float64 | Sideways movement of the pitch against one thrown without spin, in inches. |
| `pitch_data_coordinates_pfx_z` | Float64 | Vertical movement of the pitch against one thrown without spin, in inches. |
| `pitch_data_coordinates_p_x` | Float64 | Where the pitch crossed the plate, in feet from its middle, seen from the catcher. |
| `pitch_data_coordinates_p_z` | Float64 | Height at which the pitch crossed the plate, in feet above the ground. |
| `pitch_data_coordinates_v_x0` | Float64 | Sideways speed of the pitch at release, in feet per second. |
| `pitch_data_coordinates_v_y0` | Float64 | Speed of the pitch toward the plate at release, in feet per second (negative is toward the plate). |
| `pitch_data_coordinates_v_z0` | Float64 | Vertical speed of the pitch at release, in feet per second. |
| `pitch_data_coordinates_x` | Float64 | Sideways place of the pitch on Gameday's picture of the plate, in pixels. Older games have it without tracking. |
| `pitch_data_coordinates_y` | Float64 | Height of the pitch on Gameday's picture of the plate, in pixels from the top. |
| `pitch_data_coordinates_x0` | Float64 | Sideways place of the ball at release, in feet from the middle of the plate. |
| `pitch_data_coordinates_y0` | Float64 | Distance from the plate at which the release is measured, in feet. |
| `pitch_data_coordinates_z0` | Float64 | Height of the ball at release, in feet. |
| `pitch_data_breaks_break_angle` | Float64 | Angle of the pitch's break, in degrees. |
| `pitch_data_breaks_break_length` | Float64 | Greatest distance between the pitch's path and a straight line, in inches. |
| `pitch_data_breaks_break_y` | Float64 | Distance from the plate at which the break is greatest, in feet. |
| `pitch_data_breaks_break_vertical` | Float64 | Vertical break of the pitch with gravity included, in inches. |
| `pitch_data_breaks_break_vertical_induced` | Float64 | Vertical break of the pitch without gravity, in inches. |
| `pitch_data_breaks_break_horizontal` | Float64 | Sideways break of the pitch, in inches. |
| `hit_data_launch_speed` | Float64 | Speed of the ball off the bat, in miles per hour. |
| `hit_data_launch_angle` | Float64 | Angle at which the ball left the bat, in degrees above level. |
| `hit_data_total_distance` | Float64 | Projected distance of the batted ball, in feet. |
| `hit_data_coordinates_coord_x` | Float64 | Sideways place where the ball was fielded on Gameday's picture of the field, in pixels. |
| `hit_data_coordinates_coord_y` | Float64 | Place where the ball was fielded on Gameday's picture of the field, in pixels from the top. |
| `count_balls_start` | Int64 | Balls before the event. |
| `count_strikes_start` | Int64 | Strikes before the event. |
| `count_outs_start` | Int64 | Outs before the event, those made earlier in the plate appearance included. |
| `count_balls_end` | Int64 | Balls at the end of the plate appearance. |
| `count_strikes_end` | Int64 | Strikes at the end of the plate appearance. |
| `count_outs_end` | Int64 | Outs at the end of the plate appearance. |
| `pre_on_1b` | Int64 | MLBAM id of the runner on first base before the event; null when the base is empty. |
| `pre_on_2b` | Int64 | MLBAM id of the runner on second base before the event, a runner placed there in extra innings included. |
| `pre_on_3b` | Int64 | MLBAM id of the runner on third base before the event; null when the base is empty. |
| `last_pitch_of_ab` | Boolean | Whether the event is the last pitch of its plate appearance. |
| `result_rbi` | Int64 | Runs batted in of the plate appearance. |
| `result_away_score` | Int64 | Runs of the visitors after the plate appearance. |
| `result_home_score` | Int64 | Runs of the home team after the plate appearance. |
| `about_inning` | Int64 | Inning of the plate appearance. |
| `about_captivating_index` | Int64 | MLB's 0 to 100 score of how exciting the play was. |
| `matchup_batter_id` | Int64 | MLBAM id of the batter. |
| `matchup_pitcher_id` | Int64 | MLBAM id of the pitcher who ended the plate appearance. |
| `matchup_post_on_first_id` | Int64 | MLBAM id of the runner on first base after the plate appearance. |
| `matchup_post_on_second_id` | Int64 | MLBAM id of the runner on second base after the plate appearance. |
| `matchup_post_on_third_id` | Int64 | MLBAM id of the runner on third base after the plate appearance. |
| `result_type` | String | Kind of play, always `atBat`. |
| `result_event` | String | Result of the plate appearance in words (Single, Strikeout). |
| `result_event_type` | String | Code of the result of the plate appearance (`single`, `strikeout`). |
| `result_description` | String | Account of the plate appearance in a sentence. |
| `about_half_inning` | String | Half of the inning: `top` or `bottom`. |
| `about_start_time` | String | When the plate appearance began, in UTC (ISO 8601). |
| `about_end_time` | String | When the plate appearance ended, in UTC (ISO 8601). |
| `matchup_batter_full_name` | String | Name of the batter. |
| `matchup_bat_side_code` | String | Side the batter hits from: L or R. |
| `matchup_bat_side_description` | String | Side the batter hits from, in words (Left, Right). |
| `matchup_pitcher_full_name` | String | Name of the pitcher who ended the plate appearance. |
| `matchup_pitch_hand_code` | String | Hand the pitcher throws with: L or R. |
| `matchup_pitch_hand_description` | String | Hand the pitcher throws with, in words (Left, Right). |
| `matchup_splits_batter` | String | Split the plate appearance counts for on the batter's side: `vs_RHP` or `vs_LHP`. |
| `matchup_splits_pitcher` | String | Split the plate appearance counts for on the pitcher's side: `vs_RHB` or `vs_LHB`. |
| `matchup_splits_men_on_base` | String | Runners on base: `Empty`, `Men_On`, `RISP` (one in scoring position) or `Loaded`. |
| `matchup_post_on_first_full_name` | String | Name of the runner on first base after the plate appearance. |
| `matchup_post_on_second_full_name` | String | Name of the runner on second base after the plate appearance. |
| `matchup_post_on_third_full_name` | String | Name of the runner on third base after the plate appearance. |
| `result_is_out` | Boolean | Whether the batter was put out. |
| `about_is_top_inning` | Boolean | Whether it is the top of the inning, when the visitors bat. |
| `about_is_complete` | Boolean | Whether the plate appearance was over when the feed was read. |
| `about_is_scoring_play` | Boolean | Whether a run scored in the plate appearance. |
| `about_has_review` | Boolean | Whether anything in the plate appearance was reviewed. |
| `about_has_out` | Boolean | Whether an out was made in the plate appearance. |
| `play_review_details_challenge_team_id` | Int64 | MLB id of the team that asked for a review of the plate appearance's result. |
| `play_review_details_player_id` | Int64 | MLBAM id of the player who asked for a review of the plate appearance's result. |
| `play_review_details_review_type` | String | MLB's code for what was reviewed about the plate appearance's result, such as MF or MA. |
| `play_review_details_player_full_name` | String | Name of the player who asked for a review of the plate appearance's result. |
| `play_review_details_is_overturned` | Boolean | Whether the review changed the plate appearance's result. |
| `play_review_details_in_progress` | Boolean | Whether that review was still going when the feed was read. |
| `batting_team` | String | Name of the team at bat. |
| `fielding_team` | String | Name of the team in the field. |
| `home_team` | String | Name of the home team. |
| `home_team_id` | Int64 | MLB id of the home team. |
| `home_level_id` | Int64 | Level the home team plays at: 1 MLB, 11 Triple-A, 12 Double-A, 13 High-A, 14 Single-A, 16 Rookie. |
| `home_level_name` | String | Name of the level the home team plays at (Triple-A). |
| `home_parent_org_id` | Int64 | MLB id of the major-league club the home team belongs to; null for a major-league club. |
| `home_parent_org_name` | String | Name of the major-league club the home team belongs to; null for a major-league club. |
| `home_league_id` | Int64 | MLB id of the league of the home team. |
| `home_league_name` | String | Name of the league of the home team. |
| `away_team` | String | Name of the visiting team. |
| `away_team_id` | Int64 | MLB id of the visiting team. |
| `away_level_id` | Int64 | Level the visiting team plays at: 1 MLB, 11 Triple-A, 12 Double-A, 13 High-A, 14 Single-A, 16 Rookie. |
| `away_level_name` | String | Name of the level the visiting team plays at (Triple-A). |
| `away_parent_org_id` | Int64 | MLB id of the major-league club the visiting team belongs to; null for a major-league club. |
| `away_parent_org_name` | String | Name of the major-league club the visiting team belongs to; null for a major-league club. |
| `away_league_id` | Int64 | MLB id of the league of the visiting team. |
| `away_league_name` | String | Name of the league of the visiting team. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mlb_pbp-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mlb_pbp-example}

```python
mlb_pbp(game_pk=716390)
```

## mlb_boxscore

GET /api/v1/game/{gamePk}/boxscore — team + player boxscore for one game.

**Endpoint URL:** `GET https://statsapi.mlb.com/api/v1/game/{game_pk}/boxscore`

**Valid URL:** [https://statsapi.mlb.com/api/v1/game/716390/boxscore](https://statsapi.mlb.com/api/v1/game/716390/boxscore)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `game_pk` | `game_pk` |  | `Y` |  | game_pk path parameter. |
| `timecode` | `timecode` |  |  | `Y` | timecode query parameter. |
| `fields` | `fields` |  |  | `Y` | fields query parameter. |

### Returns {#mlb_boxscore-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `team_side` | String | Whether the player's team was the home or away side in the game, given as `home` or `away`. |
| `team_id` | Int64 | Unique ESPN team identifier. |
| `team_name` | String | Team name. |
| `jersey_number` | String | Jersey number worn (often blank for non-uniformed roles). |
| `parent_team_id` | Int64 | MLB Stats API identifier for the player's parent (MLB-level) organization, useful for tracking players on optional assignment. |
| `batting_order` | String | Spot in the batting order (box-score row order). |
| `all_positions` | String | All fielding positions played by the player during the game, as a list of position codes. |
| `person_id` | Int64 | MLB player ID. |
| `person_full_name` | String | Player full name. |
| `person_link` | String | API relative link to the person. |
| `person_boxscore_name` | String | Name as shown in box scores. |
| `position_code` | String | Numeric scorekeeping position code. |
| `position_name` | String | Position name. |
| `position_type` | String | Position category (e.g. 'Pitcher', 'Infielder'). |
| `position_abbreviation` | String | Position abbreviation. |
| `status_code` | String | Status code identifier (e.g. 'S', 'P', 'I', 'F'). |
| `status_description` | String | Roster status description (e.g. 'Active'). |
| `stats_batting_summary` | String | Condensed text summary of the batter's performance line (e.g., '2-4, HR, 2 RBI') for display purposes. |
| `stats_batting_games_played` | Int64 | Number of games played indicator for this batter's boxscore row (typically 1 for a standard game appearance). |
| `stats_batting_fly_outs` | Int64 | Number of outs recorded by the batter on fly balls in this game. |
| `stats_batting_ground_outs` | Int64 | Number of outs recorded by the batter on ground balls in this game. |
| `stats_batting_air_outs` | Int64 | Number of outs recorded by the batter on balls hit in the air during this game. |
| `stats_batting_runs` | Int64 | Number of runs scored by the batter in this game. |
| `stats_batting_doubles` | Int64 | Number of doubles hit by the batter in this game. |
| `stats_batting_triples` | Int64 | Number of triples hit by the batter in this game. |
| `stats_batting_home_runs` | Int64 | Number of home runs hit by the batter in this game. |
| `stats_batting_strike_outs` | Int64 | Number of times the batter struck out in this game. |
| `stats_batting_base_on_balls` | Int64 | Number of walks (bases on balls) drawn by the batter in this game, including intentional walks. |
| `stats_batting_intentional_walks` | Int64 | Number of intentional walks issued to the batter in this game. |
| `stats_batting_hits` | Int64 | Total number of hits recorded by the batter in this game. |
| `stats_batting_hit_by_pitch` | Int64 | Number of times the batter was hit by a pitch in this game. |
| `stats_batting_at_bats` | Int64 | Number of official at-bats for the batter in this game. |
| `stats_batting_caught_stealing` | Int64 | Number of times the batter was caught stealing in this game. |
| `stats_batting_stolen_bases` | Int64 | Number of stolen bases recorded by the batter in this game. |
| `stats_batting_stolen_base_percentage` | String | Percentage of stolen base attempts that were successful for the batter in this game. |
| `stats_batting_ground_into_double_play` | Int64 | Number of times the batter grounded into a double play in this game. |
| `stats_batting_ground_into_triple_play` | Int64 | Number of times the batter grounded into a triple play in this game. |
| `stats_batting_plate_appearances` | Int64 | Total number of plate appearances for the batter in this game. |
| `stats_batting_total_bases` | Int64 | Total number of bases accumulated by the batter on hits in this game. |
| `stats_batting_rbi` | Int64 | Number of runs batted in (RBI) credited to the batter in this game. |
| `stats_batting_left_on_base` | Int64 | Number of runners left on base when the batter made an out or the inning ended in this game. |
| `stats_batting_sac_bunts` | Int64 | Number of sacrifice bunts executed by the batter in this game. |
| `stats_batting_sac_flies` | Int64 | Number of sacrifice flies hit by the batter that scored a run in this game. |
| `stats_batting_catchers_interference` | Int64 | Number of times the batter reached base due to catcher's interference in this game. |
| `stats_batting_pickoffs` | Int64 | Number of times the batter was picked off base in this game. |
| `stats_batting_at_bats_per_home_run` | String | At-bats per home run ratio for the batter in this game. |
| `stats_batting_pop_outs` | Int64 | Number of outs recorded by the batter on infield pop-ups in this game. |
| `stats_batting_line_outs` | Int64 | Number of outs recorded by the batter on line drives caught in this game. |
| `stats_fielding_caught_stealing` | Int64 | Number of baserunners caught stealing by the player (typically a catcher) in this game. |
| `stats_fielding_stolen_bases` | Int64 | Number of stolen bases allowed by the player while fielding in this game. |
| `stats_fielding_stolen_base_percentage` | String | Percentage of stolen base attempts against the player (catcher perspective) that were successful in this game. |
| `stats_fielding_caught_stealing_percentage` | String | Percentage of stolen base attempts that the player threw out in this game. |
| `stats_fielding_assists` | Int64 | Number of fielding assists recorded by the player in this game. |
| `stats_fielding_put_outs` | Int64 | Number of putouts recorded by the player in this game. |
| `stats_fielding_errors` | Int64 | Number of fielding errors committed by the player in this game. |
| `stats_fielding_chances` | Int64 | Total fielding chances for the player in this game (putouts + assists + errors). |
| `stats_fielding_fielding` | String | Fielding percentage for the player in this game, calculated as (putouts + assists) / total chances. |
| `stats_fielding_passed_ball` | Int64 | Number of passed balls charged to the player (catcher-specific) in this game. |
| `stats_fielding_pickoffs` | Int64 | Number of pickoffs credited to the player as a fielder in this game. |
| `season_stats_batting_games_played` | Int64 | Season-to-date number of games in which the batter appeared. |
| `season_stats_batting_fly_outs` | Int64 | Season-to-date number of outs recorded by the batter on fly balls caught in the outfield. |
| `season_stats_batting_ground_outs` | Int64 | Season-to-date number of outs recorded by the batter on ground balls. |
| `season_stats_batting_air_outs` | Int64 | Season-to-date number of outs recorded by the batter on balls hit in the air (fly balls and line drives caught). |
| `season_stats_batting_runs` | Int64 | Season-to-date number of runs scored by the batter. |
| `season_stats_batting_doubles` | Int64 | Season-to-date number of doubles hit by the batter. |
| `season_stats_batting_triples` | Int64 | Season-to-date number of triples hit by the batter. |
| `season_stats_batting_home_runs` | Int64 | Season-to-date number of home runs hit by the batter. |
| `season_stats_batting_strike_outs` | Int64 | Season-to-date number of times the batter struck out. |
| `season_stats_batting_base_on_balls` | Int64 | Season-to-date total walks (bases on balls) drawn by the batter, including intentional walks. |
| `season_stats_batting_intentional_walks` | Int64 | Season-to-date number of intentional walks (IBB) issued to the batter. |
| `season_stats_batting_hits` | Int64 | Season-to-date total number of hits recorded by the batter. |
| `season_stats_batting_hit_by_pitch` | Int64 | Season-to-date number of times the batter was hit by a pitch. |
| `season_stats_batting_avg` | String | Season-to-date batting average (hits divided by at-bats) for the batter. |
| `season_stats_batting_at_bats` | Int64 | Season-to-date number of official at-bats accumulated by the batter. |
| `season_stats_batting_obp` | String | Season-to-date on-base percentage (OBP), measuring how often the batter reaches base per plate appearance. |
| `season_stats_batting_slg` | String | Season-to-date slugging percentage (SLG), measuring total bases per at-bat. |
| `season_stats_batting_ops` | String | Season-to-date on-base plus slugging percentage (OPS), a combined measure of a batter's ability to get on base and hit for power. |
| `season_stats_batting_caught_stealing` | Int64 | Season-to-date number of times the batter was caught stealing a base. |
| `season_stats_batting_stolen_bases` | Int64 | Season-to-date number of bases stolen by the batter. |
| `season_stats_batting_stolen_base_percentage` | String | Season-to-date percentage of stolen base attempts that were successful for the batter. |
| `season_stats_batting_caught_stealing_percentage` | String | Season-to-date percentage of stolen base attempts that resulted in the batter being caught stealing. |
| `season_stats_batting_ground_into_double_play` | Int64 | Season-to-date number of times the batter grounded into a double play. |
| `season_stats_batting_ground_into_triple_play` | Int64 | Season-to-date number of times the batter grounded into a triple play. |
| `season_stats_batting_plate_appearances` | Int64 | Season-to-date total number of plate appearances for the batter, including at-bats, walks, HBP, and sacrifices. |
| `season_stats_batting_total_bases` | Int64 | Season-to-date total number of bases accumulated by the batter on hits. |
| `season_stats_batting_rbi` | Int64 | Season-to-date number of runs batted in (RBI) credited to the batter. |
| `season_stats_batting_left_on_base` | Int64 | Season-to-date number of runners left on base when the batter made an out or the inning ended. |
| `season_stats_batting_sac_bunts` | Int64 | Season-to-date number of sacrifice bunts executed by the batter. |
| `season_stats_batting_sac_flies` | Int64 | Season-to-date number of sacrifice flies hit by the batter that scored a run. |
| `season_stats_batting_babip` | String | Season-to-date Batting Average on Balls In Play (BABIP), measuring batting average excluding strikeouts and home runs. |
| `season_stats_batting_ground_outs_to_airouts` | String | Season-to-date ratio of ground outs to air outs, indicating the batter's tendency to hit the ball on the ground versus in the air. |
| `season_stats_batting_catchers_interference` | Int64 | Season-to-date number of times the batter reached base due to catcher's interference. |
| `season_stats_batting_pickoffs` | Int64 | Season-to-date number of times the batter was picked off base by a pitcher or catcher. |
| `season_stats_batting_at_bats_per_home_run` | String | Season-to-date ratio of at-bats per home run, reflecting the batter's home run frequency. |
| `season_stats_batting_pop_outs` | Int64 | Season-to-date number of outs recorded by the batter on pop-ups caught in the infield. |
| `season_stats_batting_line_outs` | Int64 | Season-to-date number of outs recorded by the batter on line drives caught. |
| `season_stats_pitching_games_played` | Int64 | Season-to-date number of games the pitcher was active on the roster (may include non-pitching appearances). |
| `season_stats_pitching_games_started` | Int64 | Season-to-date number of games in which the pitcher was the starting pitcher. |
| `season_stats_pitching_fly_outs` | Int64 | Season-to-date number of outs recorded by the pitcher on fly balls. |
| `season_stats_pitching_ground_outs` | Int64 | Season-to-date number of outs recorded by the pitcher on ground balls. |
| `season_stats_pitching_air_outs` | Int64 | Season-to-date number of outs recorded by the pitcher on balls hit in the air. |
| `season_stats_pitching_runs` | Int64 | Season-to-date total runs (earned and unearned) allowed by the pitcher. |
| `season_stats_pitching_doubles` | Int64 | Season-to-date number of doubles allowed by the pitcher. |
| `season_stats_pitching_triples` | Int64 | Season-to-date number of triples allowed by the pitcher. |
| `season_stats_pitching_home_runs` | Int64 | Season-to-date number of home runs allowed by the pitcher. |
| `season_stats_pitching_strike_outs` | Int64 | Season-to-date number of batters struck out by the pitcher. |
| `season_stats_pitching_base_on_balls` | Int64 | Season-to-date total walks (bases on balls) issued by the pitcher, including intentional walks. |
| `season_stats_pitching_intentional_walks` | Int64 | Season-to-date number of intentional walks (IBB) issued by the pitcher. |
| `season_stats_pitching_hits` | Int64 | Season-to-date number of hits allowed by the pitcher. |
| `season_stats_pitching_hit_by_pitch` | Int64 | Season-to-date number of hit-by-pitch events while the pitcher was pitching (alternate field name for hit_batsmen). |
| `season_stats_pitching_at_bats` | Int64 | Season-to-date number of at-bats faced by the pitcher (excluding walks, HBP, and sacrifices). |
| `season_stats_pitching_obp` | String | Season-to-date on-base percentage allowed by the pitcher (opponents' OBP against this pitcher). |
| `season_stats_pitching_caught_stealing` | Int64 | Season-to-date number of baserunners caught stealing while the pitcher was on the mound. |
| `season_stats_pitching_stolen_bases` | Int64 | Season-to-date number of stolen bases allowed while the pitcher was pitching. |
| `season_stats_pitching_stolen_base_percentage` | String | Season-to-date percentage of stolen base attempts that were successful while the pitcher was on the mound. |
| `season_stats_pitching_caught_stealing_percentage` | String | Season-to-date percentage of stolen base attempts that were thrown out while the pitcher was pitching. |
| `season_stats_pitching_number_of_pitches` | Int64 | Season-to-date total number of pitches thrown by the pitcher. |
| `season_stats_pitching_era` | String | Season-to-date Earned Run Average (ERA) for the pitcher, expressed as earned runs per nine innings. |
| `season_stats_pitching_innings_pitched` | String | Season-to-date total innings pitched, expressed as a decimal where each out is one-third of an inning. |
| `season_stats_pitching_wins` | Int64 | Season-to-date number of wins credited to the pitcher. |
| `season_stats_pitching_losses` | Int64 | Season-to-date number of losses charged to the pitcher. |
| `season_stats_pitching_saves` | Int64 | Season-to-date number of saves recorded by the pitcher. |
| `season_stats_pitching_save_opportunities` | Int64 | Season-to-date number of save opportunities the pitcher entered (leads of three runs or fewer in the seventh inning or later, or entering with the tying run on base). |
| `season_stats_pitching_holds` | Int64 | Season-to-date number of holds recorded by the pitcher (relief appearance maintaining a lead without a save situation). |
| `season_stats_pitching_blown_saves` | Int64 | Season-to-date number of blown save opportunities for the pitcher. |
| `season_stats_pitching_earned_runs` | Int64 | Season-to-date number of earned runs allowed by the pitcher. |
| `season_stats_pitching_whip` | String | Season-to-date Walks plus Hits per Inning Pitched (WHIP), measuring baserunners allowed per inning. |
| `season_stats_pitching_batters_faced` | Int64 | Season-to-date total number of batters faced by the pitcher. |
| `season_stats_pitching_outs` | Int64 | Season-to-date total number of outs recorded by the pitcher. |
| `season_stats_pitching_games_pitched` | Int64 | Season-to-date number of games in which the pitcher appeared. |
| `season_stats_pitching_complete_games` | Int64 | Season-to-date number of complete games pitched by the pitcher. |
| `season_stats_pitching_shutouts` | Int64 | Season-to-date number of complete-game shutouts pitched. |
| `season_stats_pitching_balls` | Int64 | Season-to-date number of ball calls recorded against the pitcher. |
| `season_stats_pitching_strikes` | Int64 | Season-to-date total number of strikes thrown by the pitcher. |
| `season_stats_pitching_strike_percentage` | String | Season-to-date percentage of all pitches thrown that were strikes. |
| `season_stats_pitching_hit_batsmen` | Int64 | Season-to-date number of batters hit by a pitch thrown by the pitcher. |
| `season_stats_pitching_balks` | Int64 | Season-to-date number of balks called against the pitcher. |
| `season_stats_pitching_wild_pitches` | Int64 | Season-to-date number of wild pitches thrown by the pitcher. |
| `season_stats_pitching_pickoffs` | Int64 | Season-to-date number of pickoffs executed by the pitcher. |
| `season_stats_pitching_ground_outs_to_airouts` | String | Season-to-date ratio of ground ball outs to air ball outs allowed by the pitcher. |
| `season_stats_pitching_rbi` | Int64 | Season-to-date number of RBI allowed (runs batted in by opposing batters) while this pitcher was pitching. |
| `season_stats_pitching_win_percentage` | String | Season-to-date winning percentage for the pitcher (wins divided by decisions). |
| `season_stats_pitching_pitches_per_inning` | String | Season-to-date average number of pitches thrown per inning by the pitcher. |
| `season_stats_pitching_games_finished` | Int64 | Season-to-date number of games in which the pitcher was the last pitcher used by their team. |
| `season_stats_pitching_strikeout_walk_ratio` | String | Season-to-date ratio of strikeouts to walks, measuring the pitcher's command and dominance. |
| `season_stats_pitching_strikeouts_per9_inn` | String | Season-to-date strikeouts recorded per nine innings pitched (K/9), a rate measure of strikeout ability. |
| `season_stats_pitching_walks_per9_inn` | String | Season-to-date walks issued per nine innings pitched (BB/9), a rate measure of control. |
| `season_stats_pitching_hits_per9_inn` | String | Season-to-date hits allowed per nine innings pitched, a rate stat measuring hit prevention. |
| `season_stats_pitching_runs_scored_per9` | String | Season-to-date total runs (including unearned) allowed per nine innings pitched. |
| `season_stats_pitching_home_runs_per9` | String | Season-to-date home runs allowed per nine innings pitched. |
| `season_stats_pitching_inherited_runners` | Int64 | Season-to-date number of baserunners already on base when the pitcher entered the game. |
| `season_stats_pitching_inherited_runners_scored` | Int64 | Season-to-date number of inherited runners who eventually scored while or after the pitcher was pitching. |
| `season_stats_pitching_catchers_interference` | Int64 | Season-to-date number of times the pitcher benefited from a catcher's interference call. |
| `season_stats_pitching_sac_bunts` | Int64 | Season-to-date number of sacrifice bunts allowed by the pitcher. |
| `season_stats_pitching_sac_flies` | Int64 | Season-to-date number of sacrifice flies allowed by the pitcher. |
| `season_stats_pitching_passed_ball` | Int64 | Season-to-date number of passed balls that occurred while the pitcher was pitching. |
| `season_stats_pitching_pop_outs` | Int64 | Season-to-date number of outs recorded by the pitcher on pop-ups caught in the infield. |
| `season_stats_pitching_line_outs` | Int64 | Season-to-date number of outs recorded by the pitcher on line drives caught. |
| `season_stats_fielding_caught_stealing` | Int64 | Season-to-date number of baserunners caught stealing by the player (typically a catcher stat). |
| `season_stats_fielding_stolen_bases` | Int64 | Season-to-date number of stolen bases allowed by the player while fielding (typically catcher). |
| `season_stats_fielding_stolen_base_percentage` | String | Season-to-date percentage of stolen base attempts against the player that were successful (catcher perspective). |
| `season_stats_fielding_caught_stealing_percentage` | String | Season-to-date percentage of stolen base attempts that the player (usually a catcher) threw out. |
| `season_stats_fielding_assists` | Int64 | Season-to-date number of fielding assists recorded by the player (touching the ball before a putout by a teammate). |
| `season_stats_fielding_put_outs` | Int64 | Season-to-date number of putouts recorded by the player (directly retiring a baserunner or batter). |
| `season_stats_fielding_errors` | Int64 | Season-to-date number of fielding errors committed by the player. |
| `season_stats_fielding_chances` | Int64 | Season-to-date total fielding chances for the player (putouts + assists + errors). |
| `season_stats_fielding_fielding` | String | Season-to-date fielding percentage for the player, calculated as (putouts + assists) / total chances. |
| `season_stats_fielding_passed_ball` | Int64 | Season-to-date number of passed balls charged to the player (catcher-specific). |
| `season_stats_fielding_pickoffs` | Int64 | Season-to-date number of pickoffs credited to the player as a fielder. |
| `game_status_is_current_batter` | Boolean | Indicates whether the player is currently at bat at the moment the boxscore was captured. |
| `game_status_is_current_pitcher` | Boolean | Indicates whether the player is currently pitching at the moment the boxscore was captured. |
| `game_status_is_on_bench` | Boolean | Indicates whether the player is currently on the bench (not in the active lineup) at time of capture. |
| `game_status_is_substitute` | Boolean | Indicates whether the player entered the game as a substitute for another player. |
| `stats_fielding_games_started` | Int64 | Indicator of whether the player started at a fielding position in this game. |
| `season_stats_fielding_games_started` | Int64 | Season-to-date number of games in which the player started at a fielding position. |
| `season_stats_pitching_pitches_thrown` | Int64 | Season-to-date total pitches thrown by the pitcher (may differ from number_of_pitches if strikes/balls are tracked separately). |
| `stats_pitching_summary` | String | Condensed text summary of the pitcher's performance line (e.g., '6.0 IP, 2 ER, 8 K') for display purposes. |
| `stats_pitching_games_played` | Int64 | Number of games the pitcher appeared in for this boxscore row (typically 1). |
| `stats_pitching_games_started` | Int64 | Indicator of whether the pitcher was the starting pitcher in this game. |
| `stats_pitching_fly_outs` | Int64 | Number of outs recorded by the pitcher on fly balls in this game. |
| `stats_pitching_ground_outs` | Int64 | Number of outs recorded by the pitcher on ground balls in this game. |
| `stats_pitching_air_outs` | Int64 | Number of outs recorded by the pitcher on balls hit in the air in this game. |
| `stats_pitching_runs` | Int64 | Total runs (earned and unearned) allowed by the pitcher in this game. |
| `stats_pitching_doubles` | Int64 | Number of doubles allowed by the pitcher in this game. |
| `stats_pitching_triples` | Int64 | Number of triples allowed by the pitcher in this game. |
| `stats_pitching_home_runs` | Int64 | Number of home runs allowed by the pitcher in this game. |
| `stats_pitching_strike_outs` | Int64 | Number of batters struck out by the pitcher in this game. |
| `stats_pitching_base_on_balls` | Int64 | Number of walks (bases on balls) issued by the pitcher in this game, including intentional walks. |
| `stats_pitching_intentional_walks` | Int64 | Number of intentional walks (IBB) issued by the pitcher in this game. |
| `stats_pitching_hits` | Int64 | Number of hits allowed by the pitcher in this game. |
| `stats_pitching_hit_by_pitch` | Int64 | Number of hit-by-pitch events while the pitcher was pitching in this game (alternate field for hit_batsmen). |
| `stats_pitching_at_bats` | Int64 | Number of at-bats faced by the pitcher (excluding walks, HBP, and sacrifices) in this game. |
| `stats_pitching_caught_stealing` | Int64 | Number of baserunners caught stealing while the pitcher was on the mound in this game. |
| `stats_pitching_stolen_bases` | Int64 | Number of stolen bases allowed while the pitcher was pitching in this game. |
| `stats_pitching_stolen_base_percentage` | String | Percentage of stolen base attempts that were successful while the pitcher was on the mound in this game. |
| `stats_pitching_number_of_pitches` | Int64 | Total number of pitches thrown by the pitcher in this game. |
| `stats_pitching_innings_pitched` | String | Total innings pitched by the pitcher in this game, expressed as a decimal (each out counts as one-third of an inning). |
| `stats_pitching_wins` | Int64 | Indicator of whether the pitcher was credited with the win in this game. |
| `stats_pitching_losses` | Int64 | Indicator of whether the pitcher was charged with the loss in this game. |
| `stats_pitching_saves` | Int64 | Indicator of whether the pitcher recorded a save in this game. |
| `stats_pitching_save_opportunities` | Int64 | Number of save opportunities the pitcher entered in this game. |
| `stats_pitching_holds` | Int64 | Number of holds recorded by the pitcher in this game. |
| `stats_pitching_blown_saves` | Int64 | Number of blown save opportunities for the pitcher in this game. |
| `stats_pitching_earned_runs` | Int64 | Number of earned runs allowed by the pitcher in this game. |
| `stats_pitching_batters_faced` | Int64 | Total number of batters faced by the pitcher in this game. |
| `stats_pitching_outs` | Int64 | Total number of outs recorded by the pitcher in this game. |
| `stats_pitching_games_pitched` | Int64 | Number of pitching appearances for the pitcher in this game (typically 1). |
| `stats_pitching_complete_games` | Int64 | Indicator of whether the pitcher threw a complete game in this appearance. |
| `stats_pitching_shutouts` | Int64 | Indicator of whether the pitcher recorded a complete-game shutout in this game. |
| `stats_pitching_pitches_thrown` | Int64 | Total pitches thrown by the pitcher in this game (may differ from number_of_pitches depending on tracking method). |
| `stats_pitching_balls` | Int64 | Number of ball calls recorded against the pitcher in this game. |
| `stats_pitching_strikes` | Int64 | Total number of strikes thrown by the pitcher in this game. |
| `stats_pitching_strike_percentage` | String | Percentage of all pitches thrown that were strikes in this game. |
| `stats_pitching_hit_batsmen` | Int64 | Number of batters hit by a pitch thrown by the pitcher in this game. |
| `stats_pitching_balks` | Int64 | Number of balks called against the pitcher in this game. |
| `stats_pitching_wild_pitches` | Int64 | Number of wild pitches thrown by the pitcher in this game. |
| `stats_pitching_pickoffs` | Int64 | Number of pickoffs executed by the pitcher in this game. |
| `stats_pitching_rbi` | Int64 | Number of RBI allowed (runs batted in by opposing batters off this pitcher) in this game. |
| `stats_pitching_games_finished` | Int64 | Indicator of whether the pitcher was the last pitcher used by their team in this game. |
| `stats_pitching_runs_scored_per9` | String | Total runs (including unearned) allowed per nine innings rate for the pitcher in this game. |
| `stats_pitching_home_runs_per9` | String | Home runs allowed per nine innings rate for the pitcher in this game. |
| `stats_pitching_inherited_runners` | Int64 | Number of baserunners already on base when the pitcher entered the game. |
| `stats_pitching_inherited_runners_scored` | Int64 | Number of inherited runners who scored while or after the pitcher was pitching in this game. |
| `stats_pitching_catchers_interference` | Int64 | Number of catcher's interference calls that occurred while the pitcher was pitching in this game. |
| `stats_pitching_sac_bunts` | Int64 | Number of sacrifice bunts allowed by the pitcher in this game. |
| `stats_pitching_sac_flies` | Int64 | Number of sacrifice flies allowed by the pitcher in this game. |
| `stats_pitching_passed_ball` | Int64 | Number of passed balls that occurred while the pitcher was pitching in this game. |
| `stats_pitching_pop_outs` | Int64 | Number of outs recorded by the pitcher on infield pop-ups in this game. |
| `stats_pitching_line_outs` | Int64 | Number of outs recorded by the pitcher on line drives caught in this game. |
| `stats_pitching_note` | String | Supplementary note or annotation attached to the pitcher's boxscore line (e.g., indicating a special circumstance). |
| `stats_batting_note` | String | Supplementary note or annotation attached to the batter's boxscore line (e.g., indicating a special circumstance). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mlb_boxscore-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mlb_boxscore-example}

```python
mlb_boxscore(game_pk=716390)
```

## mlb_linescore

GET /api/v1/game/{gamePk}/linescore — inning-by-inning + current game state.

**Endpoint URL:** `GET https://statsapi.mlb.com/api/v1/game/{game_pk}/linescore`

**Valid URL:** [https://statsapi.mlb.com/api/v1/game/716390/linescore](https://statsapi.mlb.com/api/v1/game/716390/linescore)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `game_pk` | `game_pk` |  | `Y` |  | game_pk path parameter. |
| `timecode` | `timecode` |  |  | `Y` | timecode query parameter. |
| `fields` | `fields` |  |  | `Y` | fields query parameter. |

### Returns {#mlb_linescore-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `num` | Int64 | Inning number. |
| `ordinal_num` | String | Inning ordinal label (e.g. 1st). |
| `home_runs` | Int64 | Home runs. |
| `home_hits` | Int64 | Home hits in the inning. |
| `home_errors` | Int64 | Home errors in the inning. |
| `home_left_on_base` | Int64 | Home runners left on base in the inning. |
| `away_runs` | Int64 | Away runs scored in the inning. |
| `away_hits` | Int64 | Away hits in the inning. |
| `away_errors` | Int64 | Away errors in the inning. |
| `away_left_on_base` | Int64 | Away runners left on base in the inning. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mlb_linescore-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mlb_linescore-example}

```python
mlb_linescore(game_pk=716390)
```

## mlb_win_probability

GET /api/v1/game/{gamePk}/winProbability — per-play WP timeline.

**Endpoint URL:** `GET https://statsapi.mlb.com/api/v1/game/{game_pk}/winProbability`

**Valid URL:** [https://statsapi.mlb.com/api/v1/game/716390/winProbability](https://statsapi.mlb.com/api/v1/game/716390/winProbability)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `game_pk` | `game_pk` |  | `Y` |  | game_pk path parameter. |
| `fields` | `fields` |  |  | `Y` | fields query parameter. |
| `timecode` | `timecode` |  |  | `Y` | Moment to answer for, as `YYYYMMDD_HHMMSS` in UTC; :func:`mlb_game_timestamps` lists a game's own. |

### Returns {#mlb_win_probability-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `pitch_index` | String | A serialized list of indices identifying individual pitch events within the at-bat for this win-probability row. |
| `action_index` | String | A serialized list of indices identifying action-type events (stolen bases, pickoffs, etc.) within the at-bat for this win-probability row. |
| `runner_index` | String | A serialized list of indices identifying baserunner movement events during the play in this win-probability row. |
| `runners` | String | The runner movements of this play in the win-probability feed (starting base, ending base, event), as JSON text (`json.loads`). |
| `play_events` | String | The pitches and other events of the at-bat for this win-probability row, as JSON text (`json.loads`). |
| `credits` | String | A serialized list of player credit records for this play, linking fielding, pitching, or batting achievements to specific player identifiers. |
| `flags` | String | A serialized representation of situational boolean flags associated with this play (e.g., whether it was a big lead situation or a save opportunity). |
| `home_team_win_probability` | Float64 | Home team win probability (percent) entering the at-bat. |
| `away_team_win_probability` | Float64 | Away team win probability (percent) entering the at-bat. |
| `home_team_win_probability_added` | Float64 | Change in home team win probability attributed to the at-bat. |
| `play_end_time` | String | The ISO 8601 timestamp marking the conclusion of the play associated with this win-probability snapshot. |
| `at_bat_index` | Int64 | Zero-based index of the at-bat within the game. |
| `result_type` | String | The high-level category of the play result in the win-probability feed (e.g., 'atBat', 'action'). |
| `result_event` | String | The short categorical label for the play outcome in the win-probability feed (e.g., 'Single', 'Home Run', 'Strikeout'). |
| `result_event_type` | String | The snake-cased type identifier for the play outcome in the win-probability feed (e.g., 'single', 'home_run'). |
| `result_description` | String | A human-readable text description of the play result as reported in the win-probability game feed. |
| `result_rbi` | Int64 | The number of runs batted in credited to the batter for the play in this win-probability row. |
| `result_away_score` | Int64 | The away team's cumulative run total at the conclusion of the play in this win-probability row. |
| `result_home_score` | Int64 | The home team's cumulative run total at the conclusion of the play in this win-probability row. |
| `result_is_out` | Boolean | Boolean flag indicating whether the batter was retired on the play recorded in this win-probability row. |
| `about_at_bat_index` | Int64 | The sequential index of the at-bat within the game to which this win-probability observation belongs. |
| `about_half_inning` | String | Indicates whether the win-probability observation occurred in the top or bottom half of the inning. |
| `about_is_top_inning` | Boolean | Boolean flag indicating whether this win-probability observation occurred in the top half of the inning. |
| `about_inning` | Int64 | The inning number in which this win-probability observation was recorded. |
| `about_start_time` | String | The ISO 8601 timestamp marking the start of the play event within the win-probability game feed. |
| `about_end_time` | String | The ISO 8601 timestamp marking the end of the play event within the win-probability game feed. |
| `about_is_complete` | Boolean | Boolean flag indicating whether the at-bat associated with this win-probability row has concluded. |
| `about_is_scoring_play` | Boolean | Boolean flag indicating whether this play resulted in one or more runs being scored. |
| `about_has_review` | Boolean | Boolean flag indicating whether this play was subject to a manager's challenge or umpire review. |
| `about_has_out` | Boolean | Boolean flag indicating whether this play resulted in at least one out being recorded. |
| `about_captivating_index` | Int64 | A numeric score reflecting how compelling or exciting this plate appearance was, based on leverage and game-state context. |
| `count_balls` | Int64 | The ball count in the current at-bat at the time this win-probability snapshot was recorded. |
| `count_strikes` | Int64 | The strike count in the current at-bat at the time this win-probability snapshot was recorded. |
| `count_outs` | Int64 | The number of outs in the current half-inning at the time this win-probability snapshot was recorded. |
| `matchup_batter_id` | Int64 | The MLB Stats API (MLBAM) numeric identifier for the batter in this win-probability matchup row. |
| `matchup_batter_full_name` | String | The full name of the batter whose plate appearance generated this win-probability observation. |
| `matchup_batter_link` | String | The MLB Stats API relative URL linking to the batter's player resource for this win-probability row. |
| `matchup_bat_side_code` | String | A single-character code indicating the batter's handedness for this matchup in the win-probability feed (e.g., 'L', 'R', 'S'). |
| `matchup_bat_side_description` | String | The human-readable description of the batter's hitting side for this win-probability matchup row. |
| `matchup_pitcher_id` | Int64 | The MLB Stats API (MLBAM) numeric identifier for the pitcher in this win-probability matchup row. |
| `matchup_pitcher_full_name` | String | The full name of the pitcher who delivered pitches for this win-probability observation. |
| `matchup_pitcher_link` | String | The MLB Stats API relative URL linking to the pitcher's player resource for this win-probability row. |
| `matchup_pitch_hand_code` | String | A single-character code indicating the pitcher's throwing hand for this win-probability matchup (e.g., 'L' or 'R'). |
| `matchup_pitch_hand_description` | String | The human-readable description of the pitcher's throwing arm for this win-probability matchup row. |
| `matchup_post_on_first_id` | Int64 | The MLB Stats API (MLBAM) numeric identifier for the runner on first base after the play in this win-probability row. |
| `matchup_post_on_first_full_name` | String | The full name of the runner occupying first base at the conclusion of the play in this win-probability row. |
| `matchup_post_on_first_link` | String | The MLB Stats API relative URL linking to the player resource of the runner on first base after the play. |
| `matchup_batter_hot_cold_zones` | String | A serialized representation of the batter's hot and cold zone data applicable to this win-probability matchup. |
| `matchup_pitcher_hot_cold_zones` | String | A serialized representation of the pitcher's hot and cold zone data applicable to this win-probability matchup. |
| `matchup_splits_batter` | String | A string describing the batter's situational split for this win-probability matchup (e.g., 'vs. Right'). |
| `matchup_splits_pitcher` | String | A string describing the pitcher's situational split for this win-probability matchup (e.g., 'vs. Left'). |
| `matchup_splits_men_on_base` | String | A string describing the baserunner configuration applicable to the batter's situational split in this win-probability row. |
| `leverage_index` | Float64 | Leverage index quantifying the importance of the at-bat situation. |
| `drama_index` | Float64 | A numeric score quantifying the dramatic significance of this play within the game, based on win-probability swing and game leverage. |
| `matchup_post_on_second_id` | Int64 | The MLB Stats API (MLBAM) numeric identifier for the runner on second base after the play in this win-probability row. |
| `matchup_post_on_second_full_name` | String | The full name of the runner occupying second base at the conclusion of the play in this win-probability row. |
| `matchup_post_on_second_link` | String | The MLB Stats API relative URL linking to the player resource of the runner on second base after the play. |
| `matchup_post_on_third_id` | Int64 | The MLB Stats API (MLBAM) numeric identifier for the runner on third base after the play in this win-probability row. |
| `matchup_post_on_third_full_name` | String | The full name of the runner occupying third base at the conclusion of the play in this win-probability row. |
| `matchup_post_on_third_link` | String | The MLB Stats API relative URL linking to the player resource of the runner on third base after the play. |
| `review_details_is_overturned` | Boolean | Boolean flag indicating whether the original on-field ruling was reversed following the replay review for this play. |
| `review_details_in_progress` | Boolean | Boolean flag indicating whether a replay review of this play was still underway at the time of data capture. |
| `review_details_review_type` | String | The type of review mechanism applied to this play in the win-probability feed (e.g., 'managerChallenge', 'umpireReview'). |
| `review_details_challenge_team_id` | Int64 | The MLB Stats API numeric identifier for the team that initiated a replay challenge on this win-probability play. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mlb_win_probability-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mlb_win_probability-example}

```python
mlb_win_probability(game_pk=716390)
```

## mlb_people

GET /api/v1/people?personIds=... — bulk person lookup by MLBAM id.

**Endpoint URL:** `GET https://statsapi.mlb.com/api/v1/people`

**Valid URL:** [https://statsapi.mlb.com/api/v1/people](https://statsapi.mlb.com/api/v1/people)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `personIds` | `person_ids` |  |  | `Y` | personIds query parameter. |
| `hydrate` | `hydrate` |  |  | `Y` | hydrate query parameter. |
| `fields` | `fields` |  |  | `Y` | fields query parameter. |

### Returns {#mlb_people-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | Int64 | Id. |
| `full_name` | String | Player's full name. |
| `link` | String | API link to the game feed. |
| `first_name` | String | Player first name. |
| `last_name` | String | Player last name. |
| `primary_number` | String | Player uniform number. |
| `birth_date` | String | Date of birth (YYYY-MM-DD). |
| `current_age` | Int64 | Current age in years. |
| `birth_city` | String | City of birth. |
| `birth_country` | String | Country of birth. |
| `height` | String | Height (feet and inches). |
| `weight` | Int64 | Weight in pounds. |
| `active` | Boolean | Whether the player is currently active. |
| `use_name` | String | Preferred first name. |
| `use_last_name` | String | Preferred last name. |
| `boxscore_name` | String | Name as shown in box scores. |
| `nick_name` | String | Player nickname. |
| `gender` | String | Player gender. |
| `is_player` | Boolean | Whether the person is a player. |
| `is_verified` | Boolean | Whether the player profile is verified. |
| `pronunciation` | String | Phonetic name pronunciation. |
| `mlb_debut_date` | String | MLB debut date (YYYY-MM-DD). |
| `name_first_last` | String | Name in first-last order. |
| `name_slug` | String | URL-friendly name slug. |
| `first_last_name` | String | First and last name. |
| `last_first_name` | String | Name in last, first order. |
| `last_init_name` | String | Last name with first initial. |
| `init_last_name` | String | First initial with last name. |
| `full_fml_name` | String | Full name (first-middle-last). |
| `full_lfm_name` | String | Full name (last-first-middle). |
| `strike_zone_top` | Float64 | Top of the player's strike zone (feet). |
| `strike_zone_bottom` | Float64 | Bottom of the player's strike zone (feet). |
| `primary_position_code` | String | Primary position code. |
| `primary_position_name` | String | Primary fielding position name. |
| `primary_position_type` | String | Primary position type (e.g. Infielder). |
| `primary_position_abbreviation` | String | Primary position abbreviation. |
| `bat_side_code` | String | Batting side code (L/R/S). |
| `bat_side_description` | String | Batting side description. |
| `pitch_hand_code` | String | Throwing hand code (L/R). |
| `pitch_hand_description` | String | Throwing hand description. |
| `birth_state_province` | String | State or province of birth. |
| `middle_name` | String | Player middle name. |
| `draft_year` | Int64 | Year the player was drafted. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mlb_people-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mlb_people-example}

```python
mlb_people()
```

## mlb_person

GET /api/v1/people/{personId} — single person detail.

**Endpoint URL:** `GET https://statsapi.mlb.com/api/v1/people/{person_id}`

**Valid URL:** [https://statsapi.mlb.com/api/v1/people/660271](https://statsapi.mlb.com/api/v1/people/660271)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `person_id` | `person_id` |  | `Y` |  | person_id path parameter. |
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |
| `hydrate` | `hydrate` |  |  | `Y` | hydrate query parameter. |
| `fields` | `fields` |  |  | `Y` | fields query parameter. |

### Returns {#mlb_person-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | Int64 | Id. |
| `full_name` | String | Player's full name. |
| `link` | String | API link to the game feed. |
| `first_name` | String | Player first name. |
| `last_name` | String | Player last name. |
| `primary_number` | String | Player uniform number. |
| `birth_date` | String | Date of birth (YYYY-MM-DD). |
| `current_age` | Int64 | Current age in years. |
| `birth_city` | String | City of birth. |
| `birth_country` | String | Country of birth. |
| `height` | String | Height (feet and inches). |
| `weight` | Int64 | Weight in pounds. |
| `active` | Boolean | Whether the player is currently active. |
| `use_name` | String | Preferred first name. |
| `use_last_name` | String | Preferred last name. |
| `boxscore_name` | String | Name as shown in box scores. |
| `nick_name` | String | Player nickname. |
| `gender` | String | Player gender. |
| `is_player` | Boolean | Whether the person is a player. |
| `is_verified` | Boolean | Whether the player profile is verified. |
| `pronunciation` | String | Phonetic name pronunciation. |
| `mlb_debut_date` | String | MLB debut date (YYYY-MM-DD). |
| `name_first_last` | String | Name in first-last order. |
| `name_slug` | String | URL-friendly name slug. |
| `first_last_name` | String | First and last name. |
| `last_first_name` | String | Name in last, first order. |
| `last_init_name` | String | Last name with first initial. |
| `init_last_name` | String | First initial with last name. |
| `full_fml_name` | String | Full name (first-middle-last). |
| `full_lfm_name` | String | Full name (last-first-middle). |
| `strike_zone_top` | Float64 | Top of the player's strike zone (feet). |
| `strike_zone_bottom` | Float64 | Bottom of the player's strike zone (feet). |
| `primary_position_code` | String | Primary position code. |
| `primary_position_name` | String | Primary fielding position name. |
| `primary_position_type` | String | Primary position type (e.g. Infielder). |
| `primary_position_abbreviation` | String | Primary position abbreviation. |
| `bat_side_code` | String | Batting side code (L/R/S). |
| `bat_side_description` | String | Batting side description. |
| `pitch_hand_code` | String | Throwing hand code (L/R). |
| `pitch_hand_description` | String | Throwing hand description. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mlb_person-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mlb_person-example}

```python
mlb_person(person_id=660271)
```

## mlb_person_game_stats

GET /api/v1/people/{personId}/stats/game/{gamePk} — one player, one game.

**Endpoint URL:** `GET https://statsapi.mlb.com/api/v1/people/{person_id}/stats/game/{game_pk}`

**Valid URL:** [https://statsapi.mlb.com/api/v1/people/660271/stats/game/716390](https://statsapi.mlb.com/api/v1/people/660271/stats/game/716390)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `person_id` | `person_id` |  | `Y` |  | person_id path parameter. |
| `game_pk` | `game_pk` |  | `Y` |  | game_pk path parameter. |
| `fields` | `fields` |  |  | `Y` | fields query parameter. |

### Returns {#mlb_person_game_stats-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `total_splits` | Int64 | Total number of splits in the leaderboard. |
| `exemptions` | String | Serialized list of statistical exemptions or special-case flags applied to this player's game-log splits. |
| `splits` | String | Splits. |
| `type_display_name` | String | Stat type display name. |
| `group_display_name` | String | Stat group display name. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mlb_person_game_stats-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mlb_person_game_stats-example}

```python
mlb_person_game_stats(person_id=660271, game_pk=716390)
```
