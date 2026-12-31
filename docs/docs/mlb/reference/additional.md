---
title: MLB — additional Python functions
sidebar_label: Additional functions
description: "MLB — additional Python functions — additional functions in sdv-py, the SportsDataverse Python package."
sidebar_position: 50
---
# MLB — additional Python functions

Hand-written wrappers, loaders, and helpers in `sportsdataverse.mlb` that are not
generated API-endpoint wrappers (those have their own reference pages).

## ESPN

| Function | Summary |
|---|---|
| [espn_mlb_athletes_index](additional/espn.md#espn_mlb_athletes_index) | List the athletes ESPN keeps for one MLB season. |
| [espn_mlb_betting](additional/espn.md#espn_mlb_betting) | Pull the sportsbook lines, spread records and matchup predictor ESPN shows for one MLB game. |
| [espn_mlb_calendar](additional/espn.md#espn_mlb_calendar) | espn_mlb_calendar - look up the MLB game-day calendar for a season. |
| [espn_mlb_coaches](additional/espn.md#espn_mlb_coaches) | Pull the managers ESPN lists for one MLB season. |
| [espn_mlb_draft_status](additional/espn.md#espn_mlb_draft_status) | Pull the state of one season's MLB draft: the current round and whether it is over. |
| [espn_mlb_freeagents](additional/espn.md#espn_mlb_freeagents) | Pull one MLB season's free agents: old team, new team and contract. |
| [espn_mlb_futures](additional/espn.md#espn_mlb_futures) | Pull the season's MLB futures odds: one row per market, sportsbook and team. |
| [espn_mlb_game_all](additional/espn.md#espn_mlb_game_all) | Pull one MLB game's play-by-play, team box and player box from one ESPN request. |
| [espn_mlb_game_info](additional/espn.md#espn_mlb_game_info) | Pull one MLB game's venue, attendance, duration and umpires. |
| [espn_mlb_game_player_box](additional/espn.md#espn_mlb_game_player_box) | Pull every stat ESPN keeps for one player in one MLB game, one row per stat. |
| [espn_mlb_game_probables](additional/espn.md#espn_mlb_game_probables) | Pull one MLB game's probable starting pitchers. |
| [espn_mlb_game_rosters](additional/espn.md#espn_mlb_game_rosters) | espn_mlb_game_rosters - pull the active game rosters for both teams. |
| [espn_mlb_game_team_records](additional/espn.md#espn_mlb_game_team_records) | Pull the win-loss records ESPN attaches to one team in one MLB game. |
| [espn_mlb_game_team_roster_entry](additional/espn.md#espn_mlb_game_team_roster_entry) | Pull one player's roster entry for one MLB game: starter, active, period entered. |
| [espn_mlb_game_team_score](additional/espn.md#espn_mlb_game_team_score) | Pull one team's score in one MLB game. |
| [espn_mlb_pbp](additional/espn.md#espn_mlb_pbp) | espn_mlb_pbp - pull one MLB game's play-by-play from ESPN's `summary` endpoint. |
| [espn_mlb_player_box](additional/espn.md#espn_mlb_player_box) | Pull one MLB game's player box score from ESPN's `summary` endpoint. |
| [espn_mlb_player_contract](additional/espn.md#espn_mlb_player_contract) | Pull one MLB player's contract for one season. |
| [espn_mlb_player_eventlog_v2](additional/espn.md#espn_mlb_player_eventlog_v2) | List the games of one MLB player's team in one season and whether they played. |
| [espn_mlb_player_stats](additional/espn-2.md#espn_mlb_player_stats) | Pull an MLB athlete's ESPN **season** stat line as one wide row. |
| [espn_mlb_schedule](additional/espn-2.md#espn_mlb_schedule) | espn_mlb_schedule - look up the MLB schedule for a given date or season-year. |
| [espn_mlb_season_leaders](additional/espn-2.md#espn_mlb_season_leaders) | Pull ESPN's MLB statistical leaders for one season, every category. |
| [espn_mlb_season_ranking](additional/espn-2.md#espn_mlb_season_ranking) | List the weekly editions of one MLB ranking. |
| [espn_mlb_season_rankings](additional/espn-2.md#espn_mlb_season_rankings) | List the MLB rankings ESPN keeps for one season. |
| [espn_mlb_team_box](additional/espn-2.md#espn_mlb_team_box) | Pull one MLB game's team box score from ESPN's `summary` endpoint. |
| [espn_mlb_team_current_roster](additional/espn-2.md#espn_mlb_team_current_roster) | Pull one MLB team's current roster with every player's details. |
| [espn_mlb_team_depthchart](additional/espn-2.md#espn_mlb_team_depthchart) | Pull one MLB team's depth chart for one season. |
| [espn_mlb_team_odds_records](additional/espn-2.md#espn_mlb_team_odds_records) | Pull one MLB team's betting records for a season: money line, run line and totals. |
| [espn_mlb_team_record_detail](additional/espn-3.md#espn_mlb_team_record_detail) | Pull every statistic of one MLB team's record for one season. |
| [espn_mlb_team_season_profile](additional/espn-3.md#espn_mlb_team_season_profile) | Pull one MLB team as ESPN describes it for one season. |
| [espn_mlb_team_season_roster](additional/espn-3.md#espn_mlb_team_season_roster) | List the athletes ESPN keeps for one MLB team in one season. |
| [espn_mlb_team_season_statistics](additional/espn-3.md#espn_mlb_team_season_statistics) | Pull one MLB team's season statistics, one row per statistic. |
| [espn_mlb_team_stats](additional/espn-3.md#espn_mlb_team_stats) | Pull one MLB team's season statistics as one wide row. |
| [espn_mlb_teams](additional/espn-3.md#espn_mlb_teams) | espn_mlb_teams - look up MLB teams from ESPN's Site v2 API. |
| [espn_mlb_week_ranking](additional/espn-3.md#espn_mlb_week_ranking) | Pull one weekly edition of one MLB ranking: the teams in order. |
| [espn_mlb_week_rankings](additional/espn-3.md#espn_mlb_week_rankings) | List the MLB rankings ESPN keeps for one week. |
| [espn_mlb_wp](additional/espn-3.md#espn_mlb_wp) | Pull ESPN's win probability for one MLB game, one row per plate-appearance result. |

## sportsdataverse-data releases

| Function | Summary |
|---|---|
| [load_mlb_savant_leaderboard](additional/sportsdataverse-data-releases.md#load_mlb_savant_leaderboard) | Load one Baseball Savant leaderboard from its `mlb_savant_<board>` release, one file per season. |
| [mlb_spin_direction_comparison](additional/sportsdataverse-data-releases.md#mlb_spin_direction_comparison) | Compare the spin direction of two pitches for every pitcher who throws both. |

## MLB Stats API

| Function | Summary |
|---|---|
| [mlb_attendance](additional/mlb-stats-api.md#mlb_attendance) | GET /api/v1/attendance — game attendance figures. |
| [mlb_batting_orders](additional/mlb-stats-api.md#mlb_batting_orders) | Batting orders of both teams: the starting nine, or everyone who took a lineup spot. |
| [mlb_divisions](additional/mlb-stats-api.md#mlb_divisions) | GET /api/v1/divisions — list divisions. |
| [mlb_draft_prospects](additional/mlb-stats-api.md#mlb_draft_prospects) | GET /api/v1/draft/prospects/{year} — draft prospect list for a year. |
| [mlb_game_info](additional/mlb-stats-api.md#mlb_game_info) | Venue, weather, attendance, first pitch and length of a game, in one row. |
| [mlb_game_officials](additional/mlb-stats-api.md#mlb_game_officials) | GET /api/v1/game/{gamePk}/boxscore — the umpires who worked one game. |
| [mlb_game_pks](additional/mlb-stats-api.md#mlb_game_pks) | Games of one day in the majors, the minors or any set of levels, with the `game_pk` other functions take. |
| [mlb_pbp_diff](additional/mlb-stats-api.md#mlb_pbp_diff) | GET /api/v1.1/game/{gamePk}/feed/live/diffPatch — JSON-patch diff of the live feed. |
| [mlb_pbp_live](additional/mlb-stats-api.md#mlb_pbp_live) | GET /api/v1.1/game/{gamePk}/feed/live — live firehose (v1.1). |
| [mlb_person_stats](additional/mlb-stats-api.md#mlb_person_stats) | GET /api/v1/people/{personId}/stats — player aggregate stats. |
| [mlb_probables](additional/mlb-stats-api.md#mlb_probables) | Probable starting pitchers for a game, with its home-plate umpire. |
| [mlb_schedule](additional/mlb-stats-api.md#mlb_schedule) | GET /api/v1/schedule — schedule of games for a date, range, team, or season. |
| [mlb_seasons](additional/mlb-stats-api.md#mlb_seasons) | GET /api/v1/seasons — list of seasons for a sport. |
| [mlb_standings](additional/mlb-stats-api.md#mlb_standings) | GET /api/v1/standings — league standings. |
| [mlb_stats](additional/mlb-stats-api.md#mlb_stats) | GET /api/v1/stats — generic stats query. |
| [mlb_stats_leaders](additional/mlb-stats-api.md#mlb_stats_leaders) | GET /api/v1/stats/leaders — top-N leaders for a stat category. |
| [mlb_stats_streaks](additional/mlb-stats-api.md#mlb_stats_streaks) | GET /api/v1/stats/streaks — active or historical streaks. |
| [mlb_team_leaders](additional/mlb-stats-api.md#mlb_team_leaders) | GET /api/v1/teams/{teamId}/leaders — team leaders. |
| [mlb_team_stats](additional/mlb-stats-api.md#mlb_team_stats) | GET /api/v1/teams/{teamId}/stats — team-level stats. |
| [mlb_teams](additional/mlb-stats-api.md#mlb_teams) | GET /api/v1/teams — list teams. `sport_id=1` = MLB. |

## Baseball Savant (Statcast)

| Function | Summary |
|---|---|
| [mlb_statcast_player](additional/baseball-savant-statcast.md#mlb_statcast_player) | GET /savant-player/{player_id} and parse one embedded table into a tidy frame. |
| [mlb_statcast_search](additional/baseball-savant-statcast.md#mlb_statcast_search) | Pitch-by-pitch MLB Statcast search (`/statcast_search/csv`), date-chunked. |
| [mlb_statcast_search_minors](additional/baseball-savant-statcast.md#mlb_statcast_search_minors) | Minor-league Statcast search (`/statcast-search-minors/csv`), date-chunked. |
| [mlb_statcast_search_wbc](additional/baseball-savant-statcast.md#mlb_statcast_search_wbc) | World Baseball Classic Statcast search (`/statcast-search-world-baseball-classic/csv`). |

## Chadwick Baseball Bureau register

| Function | Summary |
|---|---|
| [load_mlb_chadwick_countries](additional/chadwick-baseball-bureau-register.md#load_mlb_chadwick_countries) | Load the Chadwick register's country code table. |
| [load_mlb_chadwick_links](additional/chadwick-baseball-bureau-register.md#load_mlb_chadwick_links) | Load the Chadwick register's ids at sites outside its main table. |
| [load_mlb_chadwick_names](additional/chadwick-baseball-bureau-register.md#load_mlb_chadwick_names) | Load the Chadwick register's table of other names people have gone by. |
| [load_mlb_chadwick_register](additional/chadwick-baseball-bureau-register.md#load_mlb_chadwick_register) | Load the Chadwick Baseball Bureau person register (every baseball person id crosswalk). |
| [mlb_playerid_lookup](additional/chadwick-baseball-bureau-register.md#mlb_playerid_lookup) | Find players' ids (MLBAM, Retrosheet, Baseball-Reference, FanGraphs) from their names. |
| [mlb_playerid_reverse_lookup](additional/chadwick-baseball-bureau-register.md#mlb_playerid_reverse_lookup) | Find players' names and other ids from one provider's ids. |

## Retrosheet

| Function | Summary |
|---|---|
| [load_mlb_retrosheet_ballparks](additional/retrosheet.md#load_mlb_retrosheet_ballparks) | Load Retrosheet's ballparks. |
| [load_mlb_retrosheet_batting](additional/retrosheet.md#load_mlb_retrosheet_batting) | Load Retrosheet's batting box scores: one row per player, game and lineup turn and account. |
| [load_mlb_retrosheet_coaches](additional/retrosheet.md#load_mlb_retrosheet_coaches) | Load Retrosheet's coaches by team and season. |
| [load_mlb_retrosheet_discrepancies](additional/retrosheet.md#load_mlb_retrosheet_discrepancies) | Load Retrosheet's list of where its totals and the official ones disagree, 1895 to 1988. |
| [load_mlb_retrosheet_ejections](additional/retrosheet.md#load_mlb_retrosheet_ejections) | Load Retrosheet's ejections since 1889. |
| [load_mlb_retrosheet_events](additional/retrosheet.md#load_mlb_retrosheet_events) | Load Retrosheet's event files and box score files as they are written, one row per record. |
| [load_mlb_retrosheet_fielding](additional/retrosheet.md#load_mlb_retrosheet_fielding) | Load Retrosheet's fielding box scores: one row per player, game and position and account. |
| [load_mlb_retrosheet_franchises](additional/retrosheet.md#load_mlb_retrosheet_franchises) | Load Retrosheet's list of franchises: every name and team code the 30 clubs of today have played under. |
| [load_mlb_retrosheet_game_logs](additional/retrosheet.md#load_mlb_retrosheet_game_logs) | Load Retrosheet's game logs: 161 fields per major-league game since 1871, with both starting lineups. |
| [load_mlb_retrosheet_games](additional/retrosheet.md#load_mlb_retrosheet_games) | Load Retrosheet's game information: one row per major-league game, 1871 to 1875 and 1895 on. |
| [load_mlb_retrosheet_managers](additional/retrosheet.md#load_mlb_retrosheet_managers) | Load Retrosheet's managers, with their first and last games. |
| [load_mlb_retrosheet_people](additional/retrosheet.md#load_mlb_retrosheet_people) | Load Retrosheet's biographical file: every player, manager, coach and umpire. |
| [load_mlb_retrosheet_pitching](additional/retrosheet.md#load_mlb_retrosheet_pitching) | Load Retrosheet's pitching box scores: one row per pitcher and game and account. |
| [load_mlb_retrosheet_players](additional/retrosheet.md#load_mlb_retrosheet_players) | Load Retrosheet's players by team and season: games at each position, bats, throws, first and last game. |
| [load_mlb_retrosheet_plays](additional/retrosheet-2.md#load_mlb_retrosheet_plays) | Load Retrosheet's parsed play-by-play: one row per play, back to 1903 (and the 1900 postseason). |
| [load_mlb_retrosheet_relatives](additional/retrosheet-2.md#load_mlb_retrosheet_relatives) | Load Retrosheet's family ties between people in the biographical file. |
| [load_mlb_retrosheet_rosters](additional/retrosheet-2.md#load_mlb_retrosheet_rosters) | Load Retrosheet's rosters: every player on every team, by season, from 1871. |
| [load_mlb_retrosheet_schedules](additional/retrosheet-2.md#load_mlb_retrosheet_schedules) | Load the regular season as it was scheduled before it began, from 1877, with postponements and makeup dates. |
| [load_mlb_retrosheet_subset](additional/retrosheet-2.md#load_mlb_retrosheet_subset) | Load one of Retrosheet's special sets of games, every table at once. |
| [load_mlb_retrosheet_team_stats](additional/retrosheet-2.md#load_mlb_retrosheet_team_stats) | Load Retrosheet's team box scores: one row per team and game and account. |
| [load_mlb_retrosheet_teams](additional/retrosheet-2.md#load_mlb_retrosheet_teams) | Load Retrosheet's team codes, with each team's league, city, nickname, first season and last. |
| [load_mlb_retrosheet_transactions](additional/retrosheet-3.md#load_mlb_retrosheet_transactions) | Load Retrosheet's transactions: trades, signings, drafts, releases and the rest, from the 1870s to February 2022. |
| [load_mlb_retrosheet_umpires](additional/retrosheet-3.md#load_mlb_retrosheet_umpires) | Load Retrosheet's umpires, with their first and last games. |
| [load_mlb_retrosheet_wpbl](additional/retrosheet-3.md#load_mlb_retrosheet_wpbl) | Load Retrosheet's Women's Pro Baseball League data, every table at once: the 2026 season, playoffs included. |
| [mlb_retrosheet_base_out_states](additional/retrosheet-3.md#mlb_retrosheet_base_out_states) | One row per plate appearance (PA) from Retrosheet's plays: the situation before it and the runs after it. |
| [mlb_retrosheet_elo](additional/retrosheet-3.md#mlb_retrosheet_elo) | Elo rating of both teams before and after every major-league game since 1871. |
| [mlb_retrosheet_play_values](additional/retrosheet-3.md#mlb_retrosheet_play_values) | Runs and win probability each plate appearance (PA) added, against the run environment of its own era. |
| [mlb_retrosheet_run_expectancy](additional/retrosheet-3.md#mlb_retrosheet_run_expectancy) | Runs a team still scores in the half-inning from each of the 24 base-out states, in each era since 1907. |
| [mlb_retrosheet_win_expectancy](additional/retrosheet-3.md#mlb_retrosheet_win_expectancy) | Chance of winning from every inning, score, base state and number of outs, in each era since 1907. |

## Fox Sports API

| Function | Summary |
|---|---|
| [fox_mlb_event_matchup](additional/fox-sports-api.md#fox_mlb_event_matchup) | Fox Sports mlb pregame team-stat comparison (one row per stat). |
| [fox_mlb_event_recap](additional/fox-sports-api.md#fox_mlb_event_recap) | Fox Sports mlb postgame top performers (one row per player). |
| [fox_mlb_event_standings](additional/fox-sports-api.md#fox_mlb_event_standings) | Fox Sports mlb the two teams' standings context. |
| [fox_mlb_league_conferences](additional/fox-sports-api.md#fox_mlb_league_conferences) | Fox Sports mlb conference / group directory. |
| [fox_mlb_league_header](additional/fox-sports-api.md#fox_mlb_league_header) | Fox Sports mlb league header (one row). |
| [fox_mlb_league_leaders](additional/fox-sports-api.md#fox_mlb_league_leaders) | MLB statistical leaders (`stats-con`); who=player\|team. |
| [fox_mlb_league_odds](additional/fox-sports-api.md#fox_mlb_league_odds) | Fox Sports mlb league odds board (one row per team per game). |
| [fox_mlb_league_player_news](additional/fox-sports-api.md#fox_mlb_league_player_news) | Fox Sports mlb league-wide player news feed. |
| [fox_mlb_league_polls](additional/fox-sports-api.md#fox_mlb_league_polls) | Fox Sports mlb rankings / polls rendered as standings tables. |
| [fox_mlb_league_schedule](additional/fox-sports-api.md#fox_mlb_league_schedule) | Fox Sports mlb league schedule nav selections. |
| [fox_mlb_league_scores](additional/fox-sports-api.md#fox_mlb_league_scores) | Fox Sports mlb league scores nav selections. |
| [fox_mlb_league_standings](additional/fox-sports-api.md#fox_mlb_league_standings) | Fox Sports mlb league-wide standings tables. |
| [fox_mlb_league_stat_leaders](additional/fox-sports-api.md#fox_mlb_league_stat_leaders) | Fox Sports mlb league stats landing leaders. |
| [fox_mlb_odds](additional/fox-sports-api.md#fox_mlb_odds) | MLB game odds six-pack (run line / to-win / total per team). |
| [fox_mlb_scoreboard](additional/fox-sports-api.md#fox_mlb_scoreboard) | Fox Sports mlb scoreboard nav selections (weeks / dates / groups). |
| [fox_mlb_scorechip](additional/fox-sports-api.md#fox_mlb_scorechip) | Fox Sports mlb compact live score chip (raw dict -- live-only, uncaptured shape). |
| [fox_mlb_scores_segment](additional/fox-sports-api.md#fox_mlb_scores_segment) | Fox Sports mlb one row per game in a scoreboard segment. |
| [fox_mlb_standings](additional/fox-sports-api.md#fox_mlb_standings) | MLB standings for a team's division/league. |
| [fox_mlb_team_gamelog](additional/fox-sports-api.md#fox_mlb_team_gamelog) | MLB team game log (long: one row per game-stat). |
| [fox_mlb_team_header](additional/fox-sports-api.md#fox_mlb_team_header) | Fox Sports mlb team header (one row). |
| [fox_mlb_team_roster](additional/fox-sports-api.md#fox_mlb_team_roster) | MLB team roster (one row per player). |
| [fox_mlb_team_stats](additional/fox-sports-api.md#fox_mlb_team_stats) | MLB team stat leaders by category. |
| [fox_mlb_teamnav](additional/fox-sports-api.md#fox_mlb_teamnav) | Fox Sports mlb team directory (one row per team). |

## Models and calculators

| Function | Summary |
|---|---|
| [as_of_split](additional/models-and-calculators.md#as_of_split) | Leakage boundary: rows strictly before `cutoff_date` only. |
| [build_we_table](additional/models-and-calculators.md#build_we_table) | Empirical, Laplace-smoothed home win-expectancy table. |
| [count_strike_run_value](additional/models-and-calculators.md#count_strike_run_value) | Ball-to-strike run-expectancy delta per count, from `delta_run_exp`. |
| [event_run_value](additional/models-and-calculators.md#event_run_value) | Empirical run value of an event set, from mean `delta_run_exp`. |
| [leverage_index](additional/models-and-calculators.md#leverage_index) | Empirical (Tango) leverage index per base-out-score-inning state bucket. |
| [mae](additional/models-and-calculators.md#mae) | Mean absolute error between two arrays. |
| [mlb_base_out_transitions](additional/models-and-calculators.md#mlb_base_out_transitions) | Base-out transition counts between consecutive plate appearances. |
| [mlb_batter_projection](additional/models-and-calculators.md#mlb_batter_projection) | Next-season xwOBA projection (Marcel + delta-method aging) for every batter. |
| [mlb_command_plus](additional/models-and-calculators.md#mlb_command_plus) | Score pitches with the bundled Command+/Location+ (②) run-value model. |
| [mlb_expected_home_runs](additional/models-and-calculators.md#mlb_expected_home_runs) | Per player-season park-neutral xHR, park-adjusted xHR, and HR-above-expected. |
| [mlb_expected_stats](additional/models-and-calculators.md#mlb_expected_stats) | Per player-season xwOBA/xBA/xSLG from an on-the-fly EV x LA empirical grid. |
| [mlb_markov_run_expectancy](additional/models-and-calculators.md#mlb_markov_run_expectancy) | Markov-chain RE24: expected runs to the end of the half-inning by base-out state. |
| [mlb_pitch_classify](additional/models-and-calculators.md#mlb_pitch_classify) | Per-pitcher Gaussian-mixture pitch reclassification. |
| [mlb_prop_strikeouts](additional/models-and-calculators.md#mlb_prop_strikeouts) | Expected pitcher/team strikeouts via a K/9-and-opponent-K-rate blend. |
| [mlb_prop_team_runs](additional/models-and-calculators.md#mlb_prop_team_runs) | Expected team runs via a log5-style rate blend. |
| [mlb_props](additional/models-and-calculators.md#mlb_props) | Expected team runs + strikeouts for a slate of matchups. |
| [mlb_pythagenpat](additional/models-and-calculators.md#mlb_pythagenpat) | Pythagenpat expected win percentage (Smyth-Patriot, run-environment adaptive exponent). |
| [mlb_pythagenpat_table](additional/models-and-calculators.md#mlb_pythagenpat_table) | Per-(season, team) pythagenpat table from game-level results. |
| [mlb_run_expectancy_matrix](additional/models-and-calculators.md#mlb_run_expectancy_matrix) | Empirical RE24 run-expectancy matrix by base-out state. |
| [mlb_stuff_plus](additional/models-and-calculators.md#mlb_stuff_plus) | Score pitches with the bundled Stuff+ (①) run-value model. |
| [mlb_swing_decision](additional/models-and-calculators.md#mlb_swing_decision) | Per player-season swing/take run value + selective-aggression (SEAGER analog). |
| [mlb_team_elo](additional/models-and-calculators.md#mlb_team_elo) | As-of-date iterative Elo run-differential rating. |
| [mlb_team_projection](additional/models-and-calculators.md#mlb_team_projection) | Combined pythagenpat + Elo team projection. |
| [mlb_win_expectancy](additional/models-and-calculators.md#mlb_win_expectancy) | Home win expectancy before each plate appearance, between two equal teams. |
| [mlb_win_probability_added](additional/models-and-calculators.md#mlb_win_probability_added) | Per-play win-probability-added from a `mlb_win_expectancy` frame. |
| [pbp_base_out_states](additional/models-and-calculators-2.md#pbp_base_out_states) | Reconstruct pre-play base-out state from statsapi play-by-play. |
| [pearson_corr](additional/models-and-calculators-2.md#pearson_corr) | Pearson correlation coefficient between two 1-D arrays. |
| [prop_over_prob](additional/models-and-calculators-2.md#prop_over_prob) | P(realized count > line) under a Poisson(expected) model. |
| [run_value](additional/models-and-calculators-2.md#run_value) | Run value of a single event: `re[after] - re[before] + runs_on_play`. |
| [spearman_corr](additional/models-and-calculators-2.md#spearman_corr) | Spearman rank correlation between two arrays. |

## Analytics

| Function | Summary |
|---|---|
| [add_sequence_features](additional/analytics.md#add_sequence_features) | Add within-game sequence, times-through-order, and workload features. |
| [advancement_opportunities](additional/analytics.md#advancement_opportunities) | Extract each runner's chance to take an extra base, and what came of it. |
| [bip_trajectory_features](additional/analytics.md#bip_trajectory_features) | Add spray angle / hit distance / launch-angle bin / out label / position. |
| [called_strike_prob_grid](additional/analytics.md#called_strike_prob_grid) | Empirical called-strike-probability grid over `(stand, plate_x, pz_norm)`. |
| [catch_prob_surface](additional/analytics.md#catch_prob_surface) | Empirical catch-probability surface over `(position, distance, spray, launch angle)`. |
| [fit_zone_model](additional/analytics.md#fit_zone_model) | Fit a logistic P(called strike \| zone coordinates) on called pitches. |
| [mlb_baserunning_value](additional/analytics.md#mlb_baserunning_value) | Per-runner baserunning runs from extra bases taken above expected. |
| [mlb_catcher_blocking](additional/analytics.md#mlb_catcher_blocking) | Per-catcher blocking runs: wild pitches and passed balls against the number expected. |
| [mlb_catcher_framing](additional/analytics.md#mlb_catcher_framing) | Per-catcher framing runs from a smooth called-strike logistic (Savant method). |
| [mlb_catcher_throwing](additional/analytics.md#mlb_catcher_throwing) | Per-catcher caught-stealing (throwing) value = caught-stealing above average. |
| [mlb_event_run_values](additional/analytics.md#mlb_event_run_values) | Average run value of each way a plate appearance can end, in one season's own play. |
| [mlb_fielding_oaa](additional/analytics.md#mlb_fielding_oaa) | Per-fielder outs above average from a per-position catch-probability logistic. |
| [mlb_game_story](additional/analytics.md#mlb_game_story) | How the winner won it, for one or many MLB games: edges in runs, the moment, innings, runs, performers. |
| [mlb_injury_risk](additional/analytics.md#mlb_injury_risk) | Composite pitcher injury-risk index from leakage-safe trailing trends. |
| [mlb_park_run_factors](additional/analytics.md#mlb_park_run_factors) | Runs scored in each park against its clubs' road games, pulled toward 1. |
| [mlb_pitch_era](additional/analytics.md#mlb_pitch_era) | Combined xERA + SIERA-like estimator (model ③). |
| [mlb_pitch_tunneling](additional/analytics.md#mlb_pitch_tunneling) | Per-pitch release/plate distance from the previous pitch + tunnel ratio. |
| [mlb_player_value](additional/analytics.md#mlb_player_value) | Runs above average, runs and wins above replacement, and an 80% range, by player and season. |
| [mlb_player_value_parts](additional/analytics-2.md#mlb_player_value_parts) | One season's value parts, in runs against the league average, by player and game. |
| [mlb_runs_per_win](additional/analytics-2.md#mlb_runs_per_win) | Runs that buy one win at each season's scoring level. |
| [mlb_sequence_run_value](additional/analytics-2.md#mlb_sequence_run_value) | Mean run value grouped by the ordered `(prev_pitch_type, pitch_type)` sequence. |
| [mlb_stolen_base_value](additional/analytics-2.md#mlb_stolen_base_value) | Per-runner stolen-base run value, from what each attempt came to. |
| [mlb_times_through_order](additional/analytics-2.md#mlb_times_through_order) | Per-pitch fitted times-through-order fatigue adjustment. |
| [mlb_umpire_bias](additional/analytics-2.md#mlb_umpire_bias) | Per-umpire called-strike bias residual (observed minus expected). |
| [mlb_umpire_called_strike_prob](additional/analytics-2.md#mlb_umpire_called_strike_prob) | P(called strike) per pitch from the zone logistic. |
| [pitch_features](additional/analytics-2.md#pitch_features) | Build the per-pitch feature substrate every pitching model consumes. |
| [pitcher_appearance_trends](additional/analytics-2.md#pitcher_appearance_trends) | Leakage-safe per-appearance trailing velocity/workload trends. |
| [predict_sb_success](additional/analytics-2.md#predict_sb_success) | As-of-date predictive P(success): the surface is fit on history strictly before `cutoff_date`. |
| [retrosheet_fielding_time](additional/analytics-2.md#retrosheet_fielding_time) | Time at each position by game from Retrosheet, for seasons before Statcast names the fielders. |
| [sb_attempts_from_pitches](additional/analytics-2.md#sb_attempts_from_pitches) | Extract stolen-base / caught-stealing attempts from pitch-level Statcast rows. |
| [sb_attempts_from_statsapi](additional/analytics-2.md#sb_attempts_from_statsapi) | Extract every stolen-base / caught-stealing attempt from StatsAPI game feeds. |
| [sb_success_surface](additional/analytics-2.md#sb_success_surface) | Empirical P(stolen-base success) surface over `(sprint speed, pop time, base)`. |
| [siera_like](additional/analytics-2.md#siera_like) | SIERA-like ERA estimator from K%/BB%/GB% (**experimental / provisional**). |
| [tto_penalty_table](additional/analytics-2.md#tto_penalty_table) | Observed mean run value by times-through-order, with the penalty vs TTO=1. |
| [x_era](additional/analytics-2.md#x_era) | Parametric xERA from Statcast expected wOBA allowed. |

## Dates and seasons

| Function | Summary |
|---|---|
| [most_recent_mlb_season](additional/dates-and-seasons.md#most_recent_mlb_season) | most_recent_mlb_season - return the most recent / current MLB season year. |

## IDs and crosswalks

| Function | Summary |
|---|---|
| [load_mlb_team_ids](additional/ids-and-crosswalks.md#load_mlb_team_ids) | Load every major league team's id in each source, one row per team and season since 1871. |
