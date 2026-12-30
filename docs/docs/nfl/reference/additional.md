---
title: NFL — additional Python functions
sidebar_label: Additional functions
description: "NFL — additional Python functions — additional functions in sdv-py, the SportsDataverse Python package."
sidebar_position: 50
---
# NFL — additional Python functions

Hand-written wrappers, loaders, and helpers in `sportsdataverse.nfl` that are not
generated API-endpoint wrappers (those have their own reference pages).

## ESPN

| Function | Summary |
|---|---|
| [espn_nfl_calendar](additional/espn.md#espn_nfl_calendar) | espn_nfl_calendar - look up the NFL calendar for a given season |
| [espn_nfl_game_rosters](additional/espn.md#espn_nfl_game_rosters) | espn_nfl_game_rosters() - Pull the game by id. |
| [espn_nfl_play_participants](additional/espn.md#espn_nfl_play_participants) | Pull ESPN per-play participants for an NFL game. |
| [espn_nfl_player_stats](additional/espn.md#espn_nfl_player_stats) | Pull an NFL athlete's ESPN **season** stat line as one wide row. |
| [espn_nfl_schedule](additional/espn.md#espn_nfl_schedule) | espn_nfl_schedule - look up the NFL schedule for a given season |
| [espn_nfl_teams](additional/espn.md#espn_nfl_teams) | espn_nfl_teams - look up NFL teams |
| [scoreboard_event_parsing](additional/espn.md#scoreboard_event_parsing) | Normalize one ESPN scoreboard `event` into a flatter shape. |

## NFL.com Shield API

| Function | Summary |
|---|---|
| [nfl_clear_token_cache](additional/nfl-com-shield-api.md#nfl_clear_token_cache) | Drop the cached `api.nfl.com` token (forces a fresh mint on the next call). |
| [nfl_game_details](additional/nfl-com-shield-api.md#nfl_game_details) | Pull full `api.nfl.com` game details (drives + plays) by game id. |
| [nfl_game_pbp](additional/nfl-com-shield-api.md#nfl_game_pbp) | Parsed `api.nfl.com` play-by-play -- one row per play (polars/pandas frame). |
| [nfl_game_schedule](additional/nfl-com-shield-api.md#nfl_game_schedule) | List `api.nfl.com` games for a season/week slice (`/football/v2/games`). |
| [nfl_headers_gen](additional/nfl-com-shield-api.md#nfl_headers_gen) | Build the request-header dict expected by `api.nfl.com`. |
| [nfl_token_gen](additional/nfl-com-shield-api.md#nfl_token_gen) | Return a valid `api.nfl.com` bearer token, minting + caching as needed. |
| [nfl_week_games](additional/nfl-com-shield-api.md#nfl_week_games) | Parsed `api.nfl.com` week schedule -- one row per game (polars/pandas frame). |

## NFL Pro

| Function | Summary |
|---|---|
| [nfl_ngs_gamecenter_overview](additional/nfl-pro.md#nfl_ngs_gamecenter_overview) | NGS gamecenter overview for one game -- one row per player on a side. |
| [nfl_ngs_leaders](additional/nfl-pro.md#nfl_ngs_leaders) | NGS top-N "leaders" board for a single category (one row per leader play). |
| [nfl_ngs_league_schedule](additional/nfl-pro.md#nfl_ngs_league_schedule) | NGS league schedule -- one row per game; source of NGS `gameId` values. |
| [nfl_ngs_league_schedule_current](additional/nfl-pro.md#nfl_ngs_league_schedule_current) | NGS schedule for the *current* week -- one row per game. |
| [nfl_ngs_league_teams](additional/nfl-pro.md#nfl_ngs_league_teams) | NGS team directory -- one row per team. |
| [nfl_ngs_man_zone_rates](additional/nfl-pro.md#nfl_ngs_man_zone_rates) | Descriptive man/zone coverage rates from NGS-charted labels — NOT a trained classifier. |
| [nfl_ngs_microsite_chart](additional/nfl-pro.md#nfl_ngs_microsite_chart) | NGS microsite chart catalog -- one row per rendered player chart image. |
| [nfl_ngs_microsite_chart_players](additional/nfl-pro.md#nfl_ngs_microsite_chart_players) | NGS microsite chart player index -- one row per player with a chart. |
| [nfl_ngs_play_is_highlight](additional/nfl-pro.md#nfl_ngs_play_is_highlight) | Look up whether a single play is an NGS highlight -- one-row frame. |
| [nfl_ngs_ryoe](additional/nfl-pro.md#nfl_ngs_ryoe) | Rush yards over expected per rusher-season, stabilized with EB shrinkage. |
| [nfl_ngs_separation_oe](additional/nfl-pro.md#nfl_ngs_separation_oe) | Separation over a built context expectation, per receiver-season. |
| [nfl_ngs_statboard](additional/nfl-pro.md#nfl_ngs_statboard) | NGS season/week statboard leaderboard for a stat family (one row per player). |
| [nfl_ngs_statboard_leaders](additional/nfl-pro-2.md#nfl_ngs_statboard_leaders) | NGS cross-stat "leaders" board, stacked long with a `category` column. |
| [nfl_ngs_yac_oe](additional/nfl-pro-2.md#nfl_ngs_yac_oe) | YAC over expected per receiver-season, stabilized with EB shrinkage. |
| [scrape_ngs_season](additional/nfl-pro-2.md#scrape_ngs_season) | Scrape a full season of NGS statboard data, shaped like the nflverse parquet. |
| [scrape_ngs_week](additional/nfl-pro-2.md#scrape_ngs_week) | Scrape one (season, week) NGS statboard slice, shaped like the nflverse parquet. |

## nflverse data releases

| Function | Summary |
|---|---|
| [load_combine](additional/nflverse-data-releases.md#load_combine) | Load NFL Combine information |
| [load_contracts](additional/nflverse-data-releases.md#load_contracts) | Load NFL Historical contracts information |
| [load_depth_charts](additional/nflverse-data-releases.md#load_depth_charts) | Load NFL Depth Chart data for selected seasons |
| [load_draft_picks](additional/nflverse-data-releases.md#load_draft_picks) | Load NFL Draft picks information |
| [load_espn_qbr](additional/nflverse-data-releases.md#load_espn_qbr) | Load ESPN Total QBR (Quarterback Rating) data going back to 2006. |
| [load_ff_opportunity](additional/nflverse-data-releases.md#load_ff_opportunity) | Load NFL fantasy football opportunity data from ffverse/ffopportunity |
| [load_ff_playerids](additional/nflverse-data-releases.md#load_ff_playerids) | Load fantasy football player IDs from DynastyProcess.com |
| [load_ff_rankings](additional/nflverse-data-releases.md#load_ff_rankings) | Load fantasy football rankings and projections |
| [load_ftn_charting](additional/nflverse-data-releases.md#load_ftn_charting) | Load NFL FTN charting data going back to 2022 |
| [load_injuries](additional/nflverse-data-releases.md#load_injuries) | Load NFL injuries data for selected seasons |
| [load_nextgen_stats](additional/nflverse-data-releases.md#load_nextgen_stats) | Load NFL NextGen Stats data going back to 2016. |
| [load_nfl_combine](additional/nflverse-data-releases.md#load_nfl_combine) | Load NFL Combine information |
| [load_nfl_contract_history](additional/nflverse-data-releases.md#load_nfl_contract_history) | Load the contract history of each NFL player, one row per contract and team |
| [load_nfl_contract_seasons](additional/nflverse-data-releases-2.md#load_nfl_contract_seasons) | Load NFL cap and cash figures, one row per player and season |
| [load_nfl_contracts](additional/nflverse-data-releases-2.md#load_nfl_contracts) | Load NFL Historical contracts information |
| [load_nfl_draft_picks](additional/nflverse-data-releases-2.md#load_nfl_draft_picks) | Load NFL Draft picks information |
| [load_nfl_espn_qbr](additional/nflverse-data-releases-2.md#load_nfl_espn_qbr) | Load ESPN Total QBR (Quarterback Rating) data going back to 2006. |
| [load_nfl_ff_opportunity](additional/nflverse-data-releases-2.md#load_nfl_ff_opportunity) | Load NFL fantasy football opportunity data from ffverse/ffopportunity |
| [load_nfl_ff_playerids](additional/nflverse-data-releases-2.md#load_nfl_ff_playerids) | Load fantasy football player IDs from DynastyProcess.com |
| [load_nfl_ff_rankings](additional/nflverse-data-releases-2.md#load_nfl_ff_rankings) | Load fantasy football rankings and projections |
| [load_nfl_nextgen_stats](additional/nflverse-data-releases-2.md#load_nfl_nextgen_stats) | Load NFL NextGen Stats data going back to 2016. |
| [load_nfl_officials](additional/nflverse-data-releases-2.md#load_nfl_officials) | Load NFL Officials information |
| [load_nfl_pfr_advstats](additional/nflverse-data-releases-2.md#load_nfl_pfr_advstats) | Load Pro-Football Reference advanced statistics going back to 2018. |
| [load_nfl_player_stats](additional/nflverse-data-releases-3.md#load_nfl_player_stats) | Load NFL player stats data |
| [load_nfl_players](additional/nflverse-data-releases-3.md#load_nfl_players) | Load the nflverse NFL player-identity master. |
| [load_nfl_schedule](additional/nflverse-data-releases-3.md#load_nfl_schedule) | Load NFL schedule data |
| [load_nfl_team_stats](additional/nflverse-data-releases-3.md#load_nfl_team_stats) | Load NFL team stats data going back to 1999 |
| [load_nfl_teams](additional/nflverse-data-releases-3.md#load_nfl_teams) | Load NFL team ID information and logos |
| [load_nfl_trades](additional/nflverse-data-releases-3.md#load_nfl_trades) | Load NFL trades data |
| [load_officials](additional/nflverse-data-releases-3.md#load_officials) | Load NFL Officials information |
| [load_participation](additional/nflverse-data-releases-3.md#load_participation) | Load NFL play-by-play participation data for selected seasons |
| [load_pbp](additional/nflverse-data-releases-4.md#load_pbp) | Load NFL play by play data going back to 1999 |
| [load_pfr_advstats](additional/nflverse-data-releases-4.md#load_pfr_advstats) | Load Pro-Football Reference advanced statistics going back to 2018. |
| [load_player_stats](additional/nflverse-data-releases-4.md#load_player_stats) | Load NFL player stats data |
| [load_players](additional/nflverse-data-releases-4.md#load_players) | Load the nflverse NFL player-identity master. |
| [load_rosters](additional/nflverse-data-releases-4.md#load_rosters) | Load NFL season roster data for the requested seasons. |
| [load_rosters_weekly](additional/nflverse-data-releases-5.md#load_rosters_weekly) | Load NFL weekly roster data for the requested seasons. |
| [load_schedules](additional/nflverse-data-releases-5.md#load_schedules) | Load NFL schedule data |
| [load_snap_counts](additional/nflverse-data-releases-5.md#load_snap_counts) | Load NFL snap counts data for selected seasons |
| [load_team_stats](additional/nflverse-data-releases-5.md#load_team_stats) | Load NFL team stats data going back to 1999 |
| [load_teams](additional/nflverse-data-releases-5.md#load_teams) | Load NFL team ID information and logos |
| [load_trades](additional/nflverse-data-releases-5.md#load_trades) | Load NFL trades data |

## Fox Sports API

| Function | Summary |
|---|---|
| [fox_nfl_boxscore](additional/fox-sports-api.md#fox_nfl_boxscore) | NFL boxscore (long: one row per player-stat). |
| [fox_nfl_event_matchup](additional/fox-sports-api.md#fox_nfl_event_matchup) | Fox Sports nfl pregame team-stat comparison (one row per stat). |
| [fox_nfl_event_recap](additional/fox-sports-api.md#fox_nfl_event_recap) | Fox Sports nfl postgame top performers (one row per player). |
| [fox_nfl_event_standings](additional/fox-sports-api.md#fox_nfl_event_standings) | Fox Sports nfl the two teams' standings context. |
| [fox_nfl_league_conferences](additional/fox-sports-api.md#fox_nfl_league_conferences) | Fox Sports nfl conference / group directory. |
| [fox_nfl_league_header](additional/fox-sports-api.md#fox_nfl_league_header) | Fox Sports nfl league header (one row). |
| [fox_nfl_league_leaders](additional/fox-sports-api.md#fox_nfl_league_leaders) | NFL statistical leaders (`stats-con`); who=player\|team. |
| [fox_nfl_league_odds](additional/fox-sports-api.md#fox_nfl_league_odds) | Fox Sports nfl league odds board (one row per team per game). |
| [fox_nfl_league_player_news](additional/fox-sports-api.md#fox_nfl_league_player_news) | Fox Sports nfl league-wide player news feed. |
| [fox_nfl_league_polls](additional/fox-sports-api.md#fox_nfl_league_polls) | Fox Sports nfl rankings / polls rendered as standings tables. |
| [fox_nfl_league_schedule](additional/fox-sports-api.md#fox_nfl_league_schedule) | Fox Sports nfl league schedule nav selections. |
| [fox_nfl_league_scores](additional/fox-sports-api.md#fox_nfl_league_scores) | Fox Sports nfl league scores nav selections. |
| [fox_nfl_league_standings](additional/fox-sports-api.md#fox_nfl_league_standings) | Fox Sports nfl league-wide standings tables. |
| [fox_nfl_league_stat_leaders](additional/fox-sports-api.md#fox_nfl_league_stat_leaders) | Fox Sports nfl league stats landing leaders. |
| [fox_nfl_odds](additional/fox-sports-api.md#fox_nfl_odds) | NFL game odds six-pack (spread / to-win / total per team). |
| [fox_nfl_pbp](additional/fox-sports-api.md#fox_nfl_pbp) | NFL play-by-play (one row per play, oldest first, live or final; drive-based). |
| [fox_nfl_scoreboard](additional/fox-sports-api.md#fox_nfl_scoreboard) | Fox Sports nfl scoreboard nav selections (weeks / dates / groups). |
| [fox_nfl_scorechip](additional/fox-sports-api.md#fox_nfl_scorechip) | Fox Sports nfl compact live score chip (raw dict -- live-only, uncaptured shape). |
| [fox_nfl_scores_segment](additional/fox-sports-api.md#fox_nfl_scores_segment) | Fox Sports nfl one row per game in a scoreboard segment. |
| [fox_nfl_standings](additional/fox-sports-api.md#fox_nfl_standings) | NFL standings for a team's conference/division. |
| [fox_nfl_team_gamelog](additional/fox-sports-api.md#fox_nfl_team_gamelog) | NFL team game log (long: one row per game-stat). |
| [fox_nfl_team_header](additional/fox-sports-api.md#fox_nfl_team_header) | Fox Sports nfl team header (one row). |
| [fox_nfl_team_roster](additional/fox-sports-api.md#fox_nfl_team_roster) | NFL team roster (one row per player). |
| [fox_nfl_team_stats](additional/fox-sports-api.md#fox_nfl_team_stats) | NFL team stat leaders by category. |
| [fox_nfl_teamnav](additional/fox-sports-api.md#fox_nfl_teamnav) | Fox Sports nfl team directory (one row per team). |

## Play-by-play processing

| Function | Summary |
|---|---|
| [NFLPlayProcess](additional/play-by-play-processing.md#NFLPlayProcess) | Process ESPN NFL play-by-play feeds into a tidy game-level dictionary. |
| [build_nfl_player_stats](additional/play-by-play-processing.md#build_nfl_player_stats) | Build nflverse **player_stats** by aggregating SDV-native play-by-play. |
| [build_nfl_player_stats_def](additional/play-by-play-processing.md#build_nfl_player_stats_def) | Build player-level defensive stats from play-by-play (nflfastR parity). |
| [build_nfl_player_stats_kicking](additional/play-by-play-processing.md#build_nfl_player_stats_kicking) | Build player-level kicking stats from play-by-play (nflfastR parity). |
| [build_nfl_rosters](additional/play-by-play-processing.md#build_nfl_rosters) | Build SDV-native NFL season rosters from the public Shield API. |
| [build_nfl_season](additional/play-by-play-processing-2.md#build_nfl_season) | Compile play-by-play for multiple NFL games into one tidy frame. |
| [build_nfl_team_stats](additional/play-by-play-processing-3.md#build_nfl_team_stats) | Build nflverse **team_stats** by aggregating SDV-native play-by-play. |
| [calculate_nfl_series_conversion_rates](additional/play-by-play-processing-3.md#calculate_nfl_series_conversion_rates) | Compute per-team offense + defense series conversion rates. |
| [clean_nfl_pbp](additional/play-by-play-processing-3.md#clean_nfl_pbp) | Canonicalize names/ids/teams on a play-by-play frame (nflfastR `clean_pbp` port). |
| [espn_nfl_pbp_nflverse](additional/play-by-play-processing-4.md#espn_nfl_pbp_nflverse) | ESPN NFL play-by-play in nflverse `play_by_play` names, conventions and dtypes. |
| [shield_nfl_pbp](additional/play-by-play-processing-5.md#shield_nfl_pbp) | Build one NFL game's nflverse-shape play-by-play from Shield, at ANY game phase. |
| [shield_to_espn_summary](additional/play-by-play-processing-5.md#shield_to_espn_summary) | Project one Shield game (any phase) onto an ESPN-summary-shaped dict. |
| [split_pat_rows](additional/play-by-play-processing-6.md#split_pat_rows) | Give every PAT that ESPN folded into its touchdown row a row of its own, as nflverse does. |
| [team_name_fn](additional/play-by-play-processing-7.md#team_name_fn) | Fold historical/relocated team codes onto their current abbreviation. |

## Models and calculators

| Function | Summary |
|---|---|
| [adjust_pressure_pairs](additional/models-and-calculators.md#adjust_pressure_pairs) | Opponent-adjust matchup pressure rates via an additive fixed point. |
| [calculate_completion_probability](additional/models-and-calculators.md#calculate_completion_probability) | Compute completion probability (CP) and CPOE for pass plays. |
| [calculate_epa](additional/models-and-calculators-2.md#calculate_epa) | Derive expected points added (EPA) from pre-scored EP point estimates. |
| [calculate_expected_points](additional/models-and-calculators-3.md#calculate_expected_points) | Compute expected points for provided plays. |
| [calculate_win_probability](additional/models-and-calculators-4.md#calculate_win_probability) | Compute win probability for provided plays. |
| [calculate_wpa](additional/models-and-calculators-5.md#calculate_wpa) | Derive win probability added (WPA) from pre-scored WP point estimates. |
| [calculate_xpass](additional/models-and-calculators-6.md#calculate_xpass) | Compute expected dropback probability (`xpass`) and `pass_oe`. |
| [calculate_xyac](additional/models-and-calculators-7.md#calculate_xyac) | Compute expected yards after catch (xYAC) for intended pass plays. |
| [efficiency_ratings](additional/models-and-calculators-7.md#efficiency_ratings) | One row per team: opponent-adjusted offense/defense EPA per play. |
| [enrich_nfl_pbp](additional/models-and-calculators-8.md#enrich_nfl_pbp) | Enrich an nflverse-shape PBP frame with EP/EPA/WP/WPA/CP/CPOE/xYAC. |
| [env_adjusted_make_prob](additional/models-and-calculators-8.md#env_adjusted_make_prob) | Add `base_make_prob` + environment-adjusted `exp_make_prob`. |
| [fei_ratings](additional/models-and-calculators-8.md#fei_ratings) | One row per team: opponent-adjusted EPA per drive (the NFL twin of the CFB `fei_*`). |
| [fg_make_probability](additional/models-and-calculators-8.md#fg_make_probability) | Predict FG make probability from the bundled `fg_model` (public wrapper). |
| [fit_nfl_field_position_ep](additional/models-and-calculators-8.md#fit_nfl_field_position_ep) | Fit the NFL EP-by-starting-yardline curve from released `espn_nfl_pbp` plays. |
| [get_2pt_probs](additional/models-and-calculators-8.md#get_2pt_probs) | The PAT-vs-2pt decision surface for post-touchdown states (CFB-shaped). |
| [get_2pt_wp](additional/models-and-calculators-9.md#get_2pt_wp) | Win probability of the PAT-vs-2pt choice after a touchdown (nfl4th `get_2pt_wp`). |
| [get_4th_down_probs](additional/models-and-calculators-9.md#get_4th_down_probs) | Full 4th-down decision surface (nfl4th `add_4th_probs`) + recommendation. |
| [get_fg_wp](additional/models-and-calculators-10.md#get_fg_wp) | Expected win probability of attempting a field goal (nfl4th `get_fg_wp`). |
| [get_go_wp](additional/models-and-calculators-11.md#get_go_wp) | Expected win probability of going for it on 4th down (nfl4th `get_go_wp`). |
| [get_punt_wp](additional/models-and-calculators-12.md#get_punt_wp) | Expected win probability of punting on 4th down (nfl4th `get_punt_wp`). |
| [home_team_roof](additional/models-and-calculators-12.md#home_team_roof) | The roof of *team*'s home stadium in *season*, from `NFL_HOME_ROOF_BY_SEASON`. |
| [load_nfl_fp_curve](additional/models-and-calculators-12.md#load_nfl_fp_curve) | Load the bundled NFL EP-by-yardline curve (no network). |
| [nfl_adjusted_breakdowns](additional/models-and-calculators-12.md#nfl_adjusted_breakdowns) | Season NFL team breakdowns, raw and shrunk toward the league mean for display; every `_adj` is null. |
| [nfl_adjusted_epa_ledger](additional/models-and-calculators-12.md#nfl_adjusted_epa_ledger) | A team's season opponent-adjusted net EPA per play, game by game, for the NFL. |
| [nfl_compute_results](additional/models-and-calculators-13.md#nfl_compute_results) | Compute NFL game results for one week of a season simulation. |
| [nfl_draft_projection](additional/models-and-calculators-13.md#nfl_draft_projection) | Draft outcome projection for one draft class. |
| [nfl_fantasy_projection](additional/models-and-calculators-13.md#nfl_fantasy_projection) | Fantasy-points projection: deterministic scoring of the Marcel component |
| [nfl_kicker_rating](additional/models-and-calculators-13.md#nfl_kicker_rating) | Environment-adjusted kicker FG-over-expected ratings. |
| [nfl_line_grades](additional/models-and-calculators-13.md#nfl_line_grades) | Team-season OL pass-block + DL pass-rush grades (opponent-adjusted, EB-shrunk). |
| [nfl_player_projection](additional/models-and-calculators-13.md#nfl_player_projection) | Marcel-style next-season player projection with delta-method aging. |
| [nfl_player_war](additional/models-and-calculators-13.md#nfl_player_war) | Offensive player wins above replacement per season, by the nflWAR method (WPA-based). |
| [nfl_ratings](additional/models-and-calculators-13.md#nfl_ratings) | One row per team: the native NFL ratings spine (off/def/ST EPA + EPA per drive). |
| [nfl_simulations](additional/models-and-calculators-13.md#nfl_simulations) | Simulate an NFL season from a schedule with (partially) missing results. |
| [nfl_special_teams_phase](additional/models-and-calculators-13.md#nfl_special_teams_phase) | Season NFL special-teams value per team by phase (punt, kickoff, punt return, kick return) and FG makes over expected. |
| [nfl_team_week_profile](additional/models-and-calculators-13.md#nfl_team_week_profile) | Per team-game offense and defense profile: efficiency and neutral-script tendencies, with season to date and ranks. |
| [nfl_usage_projection](additional/models-and-calculators-13.md#nfl_usage_projection) | Project next-season target share, air-yards share, and WOPR. |
| [opponent_adjusted_ridge](additional/models-and-calculators-13.md#opponent_adjusted_ridge) | Ridge-regress `resp_col` on offense + defense team indicators + HFA. |
| [pressure_pairs](additional/models-and-calculators-13.md#pressure_pairs) | Per (season, off_team, def_team) dropbacks + pressures (matchup grid). |
| [special_teams_ratings](additional/models-and-calculators-13.md#special_teams_ratings) | One row per team: opponent-adjusted special-teams EPA per play. |
| [team_pressure_rates](additional/models-and-calculators-13.md#team_pressure_rates) | Per (season, team) raw pressure rates, both sides of the ball. |
| [touchback_yardline_expr](additional/models-and-calculators-13.md#touchback_yardline_expr) | Polars form of `touchback_yardline` for a `season` column expression. |

## Analytics

| Function | Summary |
|---|---|
| [calculate_nfl_standings](additional/analytics.md#calculate_nfl_standings) | Compute NFL division standings + conference playoff seeds. |
| [compose_counting_projection](additional/analytics.md#compose_counting_projection) | Compose skill and availability into a counting projection. |
| [nfl_availability_projection](additional/analytics.md#nfl_availability_projection) | Empirical-Bayes availability projection: expected fraction of team games. |
| [nfl_expected_starters](additional/analytics.md#nfl_expected_starters) | Pregame expected starting QB, backup, report status and start probability per team-game. |
| [nfl_game_excitement](additional/analytics.md#nfl_game_excitement) | Every NFL game's excitement index, lead changes and biggest swing, ranked within its season. |
| [nfl_game_script](additional/analytics.md#nfl_game_script) | Team-season pace / PROE / expected-plays engine. |
| [nfl_game_story](additional/analytics.md#nfl_game_story) | How the winner won it, for one or many NFL games: edges in EPA, the moment, periods, runs, performers. |
| [nfl_play_call_probabilities](additional/analytics.md#nfl_play_call_probabilities) | Score the bundled play-call classifier over offensive plays. |
| [nfl_play_call_tendencies](additional/analytics.md#nfl_play_call_tendencies) | Aggregate scored play-call probabilities to team-season tendencies. |
| [nfl_play_text_cpoe](additional/analytics.md#nfl_play_text_cpoe) | Estimate each passer's completion percentage over expected (CPOE) from the play text, for a game in progress. |
| [nfl_player_props](additional/analytics.md#nfl_player_props) | Empirical-Bayes player-prop projections, leakage-safe per week. |
| [nfl_predict_games](additional/analytics.md#nfl_predict_games) | Vectorized pregame predictions (+ display-only market edge) per game. |
| [nfl_punter_value](additional/analytics.md#nfl_punter_value) | Punter net-field-position value over expected. |
| [nfl_qb_dropbacks](additional/analytics.md#nfl_qb_dropbacks) | One row per offensive pass or run play, with the QB on dropbacks. |
| [nfl_qb_margin_mixture](additional/analytics.md#nfl_qb_margin_mixture) | Mean, win probability and 80% interval of a Normal mixture of home margins. |
| [nfl_qb_predict_games](additional/analytics.md#nfl_qb_predict_games) | Base spine and QB-layer pregame margin, win probability and 80% interval per game. |
| [nfl_qb_values](additional/analytics.md#nfl_qb_values) | Shrunk career EPA per dropback for every QB, as of a date. |
| [nfl_season_standings](additional/analytics.md#nfl_season_standings) | Compute NFL standings with the real NFL tiebreaking procedures. |
| [nfl_special_teams_epa](additional/analytics.md#nfl_special_teams_epa) | Special-teams EPA by team-unit. |
| [playcall_features](additional/analytics.md#playcall_features) | Build the play-call feature frame (one row per offensive run/pass play). |
| [player_usage_efficiency](additional/analytics.md#player_usage_efficiency) | Per-player as-of usage + efficiency with empirical-Bayes shrinkage. |
| [predict_margin](additional/analytics.md#predict_margin) | Expected home scoring margin from two net ratings. |
| [predict_total](additional/analytics.md#predict_total) | Expected combined point total from the four efficiency components. |
| [team_game_pace](additional/analytics-2.md#team_game_pace) | Per team-game pace + pass-rate-over-expected. |
| [win_prob_from_margin](additional/analytics-2.md#win_prob_from_margin) | Home win probability from an expected margin (Gaussian margin model). |

## Cache and configuration

| Function | Summary |
|---|---|
| [NflConfig](additional/cache-and-configuration.md#NflConfig) | Runtime configuration for sdv-py NFL loaders. |
| [cached_loader](additional/cache-and-configuration.md#cached_loader) | Decorator that adds caching to a `load_nfl_*` function. |
| [clear_cache](additional/cache-and-configuration.md#clear_cache) | Clear both memory and filesystem caches. |
| [get_config](additional/cache-and-configuration.md#get_config) | Return the live `NflConfig` singleton. |
| [reset_config](additional/cache-and-configuration.md#reset_config) | Reset the active config to its env-var-derived defaults. |
| [update_config](additional/cache-and-configuration.md#update_config) | Update the active config in place. |

## Dates and seasons

| Function | Summary |
|---|---|
| [get_current_nfl_season](additional/dates-and-seasons.md#get_current_nfl_season) | Return the current NFL season year. |
| [get_current_nfl_week](additional/dates-and-seasons.md#get_current_nfl_week) | Return the current NFL week (1-22). |
| [get_current_season](additional/dates-and-seasons.md#get_current_season) | Return the current NFL season year. |
| [get_current_week](additional/dates-and-seasons.md#get_current_week) | Return the current NFL week (1-22). |
| [most_recent_nfl_season](additional/dates-and-seasons.md#most_recent_nfl_season) | Alias for `get_current_nfl_season()` mirroring nflreadr's |

## IDs and crosswalks

| Function | Summary |
|---|---|
| [build_nfl_players](additional/ids-and-crosswalks.md#build_nfl_players) | Build an SDV-native NFL players frame from ESPN's public athletes endpoint. |
| [nfl_player_moves](additional/ids-and-crosswalks.md#nfl_player_moves) | List NFL roster moves as one row per player and move, from ESPN's and Yahoo's feeds together. |
| [nfl_players_crosswalk](additional/ids-and-crosswalks.md#nfl_players_crosswalk) | Pure-consumer ID crosswalk sliced from `load_nfl_players`. |
