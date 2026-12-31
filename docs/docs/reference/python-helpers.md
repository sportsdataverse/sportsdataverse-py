---
title: Package — additional Python functions
sidebar_label: Additional functions
description: "Package — additional Python functions — additional functions in sdv-py, the SportsDataverse Python package."
sidebar_position: 50
---
# Package — additional Python functions

Hand-written wrappers, loaders, and helpers in `sportsdataverse` that are not
generated API-endpoint wrappers (those have their own reference pages).

## ESPN

| Function | Summary |
|---|---|
| [espn_coaches_snapshot](python-helpers/espn.md#espn_coaches_snapshot) | Fetch a season's head coaches: the Core v2 list, then each coach's `$ref` in turn. |
| [espn_depthcharts_snapshot](python-helpers/espn.md#espn_depthcharts_snapshot) | Fetch today's depth chart for every team in a league, stamped with the date. |
| [espn_event_odds_snapshot](python-helpers/espn.md#espn_event_odds_snapshot) | Fetch the scoreboard odds for `start_date` .. `start_date + days` in each league. |
| [espn_futures_snapshot](python-helpers/espn.md#espn_futures_snapshot) | Fetch the Core v2 futures markets for one or more leagues. |
| [espn_injuries_snapshot](python-helpers/espn.md#espn_injuries_snapshot) | Fetch today's injury report for one or more leagues, stamped with the date. |
| [espn_transactions_snapshot](python-helpers/espn.md#espn_transactions_snapshot) | Fetch the league `transactions` feed (500 rows a page) for one or more leagues. |
| [pregame_state_as_of](python-helpers/espn.md#pregame_state_as_of) | Keep the snapshot rows that were known at decision time `t`. |
| [xfl_pbp](python-helpers/espn.md#xfl_pbp) | Enriched XFL play-by-play (EP/EPA/WP/WPA/CP/CPOE). |

## PFF Premium Stats (LEGACY)

| Function | Summary |
|---|---|
| [pff_aaf_facet_blocking_summary](python-helpers/pff-premium-stats-legacy.md#pff_aaf_facet_blocking_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /offense/blocking (By Position leaderboard; add franchiseId for … |
| [pff_aaf_facet_coverage_scheme](python-helpers/pff-premium-stats-legacy.md#pff_aaf_facet_coverage_scheme) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /defense/coverage_scheme (By Position leaderboard; add … |
| [pff_aaf_facet_coverage_summary](python-helpers/pff-premium-stats-legacy.md#pff_aaf_facet_coverage_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /defense/coverage (By Position leaderboard; add franchiseId for … |
| [pff_aaf_facet_defense_summary](python-helpers/pff-premium-stats-legacy.md#pff_aaf_facet_defense_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /defense/summary (By Position leaderboard; add franchiseId for … |
| [pff_aaf_facet_field_goal_summary](python-helpers/pff-premium-stats-legacy.md#pff_aaf_facet_field_goal_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /field_goal/summary (By Position leaderboard; add franchiseId … |
| [pff_aaf_facet_kicking_summary](python-helpers/pff-premium-stats-legacy.md#pff_aaf_facet_kicking_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /kickoff/summary (By Position leaderboard; add franchiseId for … |
| [pff_aaf_facet_offense_summary](python-helpers/pff-premium-stats-legacy.md#pff_aaf_facet_offense_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /offense/summary (By Position leaderboard; add franchiseId for … |
| [pff_aaf_facet_pass_blocking](python-helpers/pff-premium-stats-legacy.md#pff_aaf_facet_pass_blocking) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /offense/pass_blocking (By Position leaderboard; add … |
| [pff_aaf_facet_pass_rush_summary](python-helpers/pff-premium-stats-legacy.md#pff_aaf_facet_pass_rush_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /defense/pass_rush (By Position leaderboard; add franchiseId … |
| [pff_aaf_facet_passing_allowed_pressure](python-helpers/pff-premium-stats-legacy.md#pff_aaf_facet_passing_allowed_pressure) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /passing/allowed_pressure (By Position leaderboard; add … |
| [pff_aaf_facet_passing_concept](python-helpers/pff-premium-stats-legacy.md#pff_aaf_facet_passing_concept) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /passing/concept (By Position leaderboard; add franchiseId for … |
| [pff_aaf_facet_passing_depth](python-helpers/pff-premium-stats-legacy.md#pff_aaf_facet_passing_depth) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /passing/depth (By Position leaderboard; add franchiseId for By … |
| [pff_aaf_facet_passing_detail_stats](python-helpers/pff-premium-stats-legacy.md#pff_aaf_facet_passing_detail_stats) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /passing/detail (By Position leaderboard; add franchiseId for … |
| [pff_aaf_facet_passing_pressure](python-helpers/pff-premium-stats-legacy.md#pff_aaf_facet_passing_pressure) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /passing/pressure (By Position leaderboard; add franchiseId for … |
| [pff_aaf_facet_passing_summary](python-helpers/pff-premium-stats-legacy.md#pff_aaf_facet_passing_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /passing/summary (By Position leaderboard; add franchiseId for … |
| [pff_aaf_facet_pbes](python-helpers/pff-premium-stats-legacy.md#pff_aaf_facet_pbes) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /signature/pass-blocking/efficiency/line (By Position … |
| [pff_aaf_facet_prps](python-helpers/pff-premium-stats-legacy.md#pff_aaf_facet_prps) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /signature/defense/outside_pass_rush (By Position leaderboard; … |
| [pff_aaf_facet_punting_summary](python-helpers/pff-premium-stats-legacy.md#pff_aaf_facet_punting_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /punting/summary (By Position leaderboard; add franchiseId for … |
| [pff_aaf_facet_receiving_concept](python-helpers/pff-premium-stats-legacy.md#pff_aaf_facet_receiving_concept) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /receiving/concept (By Position leaderboard; add franchiseId … |
| [pff_aaf_facet_receiving_coverage](python-helpers/pff-premium-stats-legacy.md#pff_aaf_facet_receiving_coverage) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /receiving/coverage (By Position leaderboard; add franchiseId … |
| [pff_aaf_facet_receiving_coverage_stats](python-helpers/pff-premium-stats-legacy.md#pff_aaf_facet_receiving_coverage_stats) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /defense/coverage_matchup (By Position leaderboard; add … |
| [pff_aaf_facet_receiving_depth](python-helpers/pff-premium-stats-legacy.md#pff_aaf_facet_receiving_depth) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /receiving/depth (By Position leaderboard; add franchiseId for … |
| [pff_aaf_facet_receiving_scheme](python-helpers/pff-premium-stats-legacy.md#pff_aaf_facet_receiving_scheme) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /receiving/scheme (By Position leaderboard; add franchiseId for … |
| [pff_aaf_facet_receiving_summary](python-helpers/pff-premium-stats-legacy.md#pff_aaf_facet_receiving_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /receiving/summary (By Position leaderboard; add franchiseId … |
| [pff_aaf_facet_return_summary](python-helpers/pff-premium-stats-legacy.md#pff_aaf_facet_return_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /return/summary (By Position leaderboard; add franchiseId for … |
| [pff_aaf_facet_run_blocking](python-helpers/pff-premium-stats-legacy.md#pff_aaf_facet_run_blocking) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /offense/run_blocking (By Position leaderboard; add franchiseId … |
| [pff_aaf_facet_run_defense_summary](python-helpers/pff-premium-stats-legacy.md#pff_aaf_facet_run_defense_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /defense/run (By Position leaderboard; add franchiseId for By … |
| [pff_aaf_facet_rushing_direction_stats](python-helpers/pff-premium-stats-legacy.md#pff_aaf_facet_rushing_direction_stats) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /rushing/direction (By Position leaderboard; add franchiseId … |
| [pff_aaf_facet_rushing_summary](python-helpers/pff-premium-stats-legacy-2.md#pff_aaf_facet_rushing_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /rushing/summary (By Position leaderboard; add franchiseId for … |
| [pff_aaf_facet_slot_coverages](python-helpers/pff-premium-stats-legacy-2.md#pff_aaf_facet_slot_coverages) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /signature/defense/slot_coverage (By Position leaderboard; add … |
| [pff_aaf_facet_special_teams_summary](python-helpers/pff-premium-stats-legacy-2.md#pff_aaf_facet_special_teams_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /special/summary (By Position leaderboard; add franchiseId for … |
| [pff_aaf_facet_time_in_pockets](python-helpers/pff-premium-stats-legacy-2.md#pff_aaf_facet_time_in_pockets) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /signature/passing/time_in_pocket (By Position leaderboard; add … |
| [pff_aaf_games](python-helpers/pff-premium-stats-legacy-2.md#pff_aaf_games) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Games list for league-season(-week) |
| [pff_aaf_leagues](python-helpers/pff-premium-stats-legacy-2.md#pff_aaf_leagues) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Leagues + seasons + week groups (bootstrap) |
| [pff_aaf_player_defense_summary](python-helpers/pff-premium-stats-legacy-2.md#pff_aaf_player_defense_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Player-detail report /defense/summary (per-week + totals for one player) |
| [pff_aaf_player_offense_blocking](python-helpers/pff-premium-stats-legacy-2.md#pff_aaf_player_offense_blocking) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Player-detail report /offense/blocking (per-week + totals for one player) |
| [pff_aaf_player_offense_summary](python-helpers/pff-premium-stats-legacy-2.md#pff_aaf_player_offense_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Player-detail report /offense/summary (per-week + totals for one player) |
| [pff_aaf_player_passing_summary](python-helpers/pff-premium-stats-legacy-2.md#pff_aaf_player_passing_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Player-detail report /passing/summary (per-week + totals for one player) |
| [pff_aaf_player_position_pivot](python-helpers/pff-premium-stats-legacy-2.md#pff_aaf_player_position_pivot) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Positional-pivot export (JSON; UI also uses this for CSV download) |
| [pff_aaf_player_receiving_summary](python-helpers/pff-premium-stats-legacy-2.md#pff_aaf_player_receiving_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Player-detail report /receiving/summary (per-week + totals for one player) |
| [pff_aaf_player_rushing_summary](python-helpers/pff-premium-stats-legacy-2.md#pff_aaf_player_rushing_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Player-detail report /rushing/summary (per-week + totals for one player) |
| [pff_aaf_player_seasons](python-helpers/pff-premium-stats-legacy-2.md#pff_aaf_player_seasons) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Seasons a player has data for |
| [pff_aaf_player_snaps_summary](python-helpers/pff-premium-stats-legacy-2.md#pff_aaf_player_snaps_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Player-detail report /snaps/summary (per-week + totals for one player) |
| [pff_aaf_players](python-helpers/pff-premium-stats-legacy-2.md#pff_aaf_players) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Player search (name=) or lookup (id=) |
| [pff_aaf_teams](python-helpers/pff-premium-stats-legacy-2.md#pff_aaf_teams) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Teams / franchise groups + games for a league-season |
| [pff_aaf_teams_overview](python-helpers/pff-premium-stats-legacy-2.md#pff_aaf_teams_overview) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Team overview table (By Team landing) |
| [pff_ncaa_facet_blocking_summary](python-helpers/pff-premium-stats-legacy-2.md#pff_ncaa_facet_blocking_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /offense/blocking (By Position leaderboard; add franchiseId for … |
| [pff_ncaa_facet_coverage_scheme](python-helpers/pff-premium-stats-legacy-2.md#pff_ncaa_facet_coverage_scheme) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /defense/coverage_scheme (By Position leaderboard; add … |
| [pff_ncaa_facet_coverage_summary](python-helpers/pff-premium-stats-legacy-2.md#pff_ncaa_facet_coverage_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /defense/coverage (By Position leaderboard; add franchiseId for … |
| [pff_ncaa_facet_defense_summary](python-helpers/pff-premium-stats-legacy-2.md#pff_ncaa_facet_defense_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /defense/summary (By Position leaderboard; add franchiseId for … |
| [pff_ncaa_facet_field_goal_summary](python-helpers/pff-premium-stats-legacy-2.md#pff_ncaa_facet_field_goal_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /field_goal/summary (By Position leaderboard; add franchiseId … |
| [pff_ncaa_facet_kicking_summary](python-helpers/pff-premium-stats-legacy-2.md#pff_ncaa_facet_kicking_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /kickoff/summary (By Position leaderboard; add franchiseId for … |
| [pff_ncaa_facet_offense_summary](python-helpers/pff-premium-stats-legacy-2.md#pff_ncaa_facet_offense_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /offense/summary (By Position leaderboard; add franchiseId for … |
| [pff_ncaa_facet_pass_blocking](python-helpers/pff-premium-stats-legacy-2.md#pff_ncaa_facet_pass_blocking) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /offense/pass_blocking (By Position leaderboard; add … |
| [pff_ncaa_facet_pass_rush_summary](python-helpers/pff-premium-stats-legacy-2.md#pff_ncaa_facet_pass_rush_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /defense/pass_rush (By Position leaderboard; add franchiseId … |
| [pff_ncaa_facet_passing_allowed_pressure](python-helpers/pff-premium-stats-legacy-2.md#pff_ncaa_facet_passing_allowed_pressure) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /passing/allowed_pressure (By Position leaderboard; add … |
| [pff_ncaa_facet_passing_concept](python-helpers/pff-premium-stats-legacy-2.md#pff_ncaa_facet_passing_concept) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /passing/concept (By Position leaderboard; add franchiseId for … |
| [pff_ncaa_facet_passing_depth](python-helpers/pff-premium-stats-legacy-2.md#pff_ncaa_facet_passing_depth) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /passing/depth (By Position leaderboard; add franchiseId for By … |
| [pff_ncaa_facet_passing_detail_stats](python-helpers/pff-premium-stats-legacy-3.md#pff_ncaa_facet_passing_detail_stats) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /passing/detail (By Position leaderboard; add franchiseId for … |
| [pff_ncaa_facet_passing_pressure](python-helpers/pff-premium-stats-legacy-3.md#pff_ncaa_facet_passing_pressure) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /passing/pressure (By Position leaderboard; add franchiseId for … |
| [pff_ncaa_facet_passing_summary](python-helpers/pff-premium-stats-legacy-3.md#pff_ncaa_facet_passing_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /passing/summary (By Position leaderboard; add franchiseId for … |
| [pff_ncaa_facet_pbes](python-helpers/pff-premium-stats-legacy-3.md#pff_ncaa_facet_pbes) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /signature/pass-blocking/efficiency/line (By Position … |
| [pff_ncaa_facet_prps](python-helpers/pff-premium-stats-legacy-3.md#pff_ncaa_facet_prps) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /signature/defense/outside_pass_rush (By Position leaderboard; … |
| [pff_ncaa_facet_punting_summary](python-helpers/pff-premium-stats-legacy-3.md#pff_ncaa_facet_punting_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /punting/summary (By Position leaderboard; add franchiseId for … |
| [pff_ncaa_facet_receiving_concept](python-helpers/pff-premium-stats-legacy-3.md#pff_ncaa_facet_receiving_concept) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /receiving/concept (By Position leaderboard; add franchiseId … |
| [pff_ncaa_facet_receiving_coverage](python-helpers/pff-premium-stats-legacy-3.md#pff_ncaa_facet_receiving_coverage) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /receiving/coverage (By Position leaderboard; add franchiseId … |
| [pff_ncaa_facet_receiving_coverage_stats](python-helpers/pff-premium-stats-legacy-3.md#pff_ncaa_facet_receiving_coverage_stats) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /defense/coverage_matchup (By Position leaderboard; add … |
| [pff_ncaa_facet_receiving_depth](python-helpers/pff-premium-stats-legacy-3.md#pff_ncaa_facet_receiving_depth) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /receiving/depth (By Position leaderboard; add franchiseId for … |
| [pff_ncaa_facet_receiving_scheme](python-helpers/pff-premium-stats-legacy-3.md#pff_ncaa_facet_receiving_scheme) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /receiving/scheme (By Position leaderboard; add franchiseId for … |
| [pff_ncaa_facet_receiving_summary](python-helpers/pff-premium-stats-legacy-3.md#pff_ncaa_facet_receiving_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /receiving/summary (By Position leaderboard; add franchiseId … |
| [pff_ncaa_facet_return_summary](python-helpers/pff-premium-stats-legacy-3.md#pff_ncaa_facet_return_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /return/summary (By Position leaderboard; add franchiseId for … |
| [pff_ncaa_facet_run_blocking](python-helpers/pff-premium-stats-legacy-3.md#pff_ncaa_facet_run_blocking) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /offense/run_blocking (By Position leaderboard; add franchiseId … |
| [pff_ncaa_facet_run_defense_summary](python-helpers/pff-premium-stats-legacy-3.md#pff_ncaa_facet_run_defense_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /defense/run (By Position leaderboard; add franchiseId for By … |
| [pff_ncaa_facet_rushing_direction_stats](python-helpers/pff-premium-stats-legacy-3.md#pff_ncaa_facet_rushing_direction_stats) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /rushing/direction (By Position leaderboard; add franchiseId … |
| [pff_ncaa_facet_rushing_summary](python-helpers/pff-premium-stats-legacy-3.md#pff_ncaa_facet_rushing_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /rushing/summary (By Position leaderboard; add franchiseId for … |
| [pff_ncaa_facet_slot_coverages](python-helpers/pff-premium-stats-legacy-3.md#pff_ncaa_facet_slot_coverages) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /signature/defense/slot_coverage (By Position leaderboard; add … |
| [pff_ncaa_facet_special_teams_summary](python-helpers/pff-premium-stats-legacy-3.md#pff_ncaa_facet_special_teams_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /special/summary (By Position leaderboard; add franchiseId for … |
| [pff_ncaa_facet_time_in_pockets](python-helpers/pff-premium-stats-legacy-3.md#pff_ncaa_facet_time_in_pockets) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /signature/passing/time_in_pocket (By Position leaderboard; add … |
| [pff_ncaa_games](python-helpers/pff-premium-stats-legacy-3.md#pff_ncaa_games) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Games list for league-season(-week) |
| [pff_ncaa_leagues](python-helpers/pff-premium-stats-legacy-3.md#pff_ncaa_leagues) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Leagues + seasons + week groups (bootstrap) |
| [pff_ncaa_player_defense_summary](python-helpers/pff-premium-stats-legacy-3.md#pff_ncaa_player_defense_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Player-detail report /defense/summary (per-week + totals for one player) |
| [pff_ncaa_player_offense_blocking](python-helpers/pff-premium-stats-legacy-3.md#pff_ncaa_player_offense_blocking) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Player-detail report /offense/blocking (per-week + totals for one player) |
| [pff_ncaa_player_offense_summary](python-helpers/pff-premium-stats-legacy-3.md#pff_ncaa_player_offense_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Player-detail report /offense/summary (per-week + totals for one player) |
| [pff_ncaa_player_passing_summary](python-helpers/pff-premium-stats-legacy-3.md#pff_ncaa_player_passing_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Player-detail report /passing/summary (per-week + totals for one player) |
| [pff_ncaa_player_position_pivot](python-helpers/pff-premium-stats-legacy-3.md#pff_ncaa_player_position_pivot) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Positional-pivot export (JSON; UI also uses this for CSV download) |
| [pff_ncaa_player_receiving_summary](python-helpers/pff-premium-stats-legacy-3.md#pff_ncaa_player_receiving_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Player-detail report /receiving/summary (per-week + totals for one player) |
| [pff_ncaa_player_rushing_summary](python-helpers/pff-premium-stats-legacy-3.md#pff_ncaa_player_rushing_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Player-detail report /rushing/summary (per-week + totals for one player) |
| [pff_ncaa_player_seasons](python-helpers/pff-premium-stats-legacy-4.md#pff_ncaa_player_seasons) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Seasons a player has data for |
| [pff_ncaa_player_snaps_summary](python-helpers/pff-premium-stats-legacy-4.md#pff_ncaa_player_snaps_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Player-detail report /snaps/summary (per-week + totals for one player) |
| [pff_ncaa_players](python-helpers/pff-premium-stats-legacy-4.md#pff_ncaa_players) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Player search (name=) or lookup (id=) |
| [pff_ncaa_teams](python-helpers/pff-premium-stats-legacy-4.md#pff_ncaa_teams) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Teams / franchise groups + games for a league-season |
| [pff_ncaa_teams_overview](python-helpers/pff-premium-stats-legacy-4.md#pff_ncaa_teams_overview) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Team overview table (By Team landing) |
| [pff_nfl_facet_blocking_summary](python-helpers/pff-premium-stats-legacy-4.md#pff_nfl_facet_blocking_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /offense/blocking (By Position leaderboard; add franchiseId for … |
| [pff_nfl_facet_coverage_scheme](python-helpers/pff-premium-stats-legacy-4.md#pff_nfl_facet_coverage_scheme) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /defense/coverage_scheme (By Position leaderboard; add … |
| [pff_nfl_facet_coverage_summary](python-helpers/pff-premium-stats-legacy-4.md#pff_nfl_facet_coverage_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /defense/coverage (By Position leaderboard; add franchiseId for … |
| [pff_nfl_facet_defense_summary](python-helpers/pff-premium-stats-legacy-4.md#pff_nfl_facet_defense_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /defense/summary (By Position leaderboard; add franchiseId for … |
| [pff_nfl_facet_field_goal_summary](python-helpers/pff-premium-stats-legacy-4.md#pff_nfl_facet_field_goal_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /field_goal/summary (By Position leaderboard; add franchiseId … |
| [pff_nfl_facet_kicking_summary](python-helpers/pff-premium-stats-legacy-4.md#pff_nfl_facet_kicking_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /kickoff/summary (By Position leaderboard; add franchiseId for … |
| [pff_nfl_facet_offense_summary](python-helpers/pff-premium-stats-legacy-4.md#pff_nfl_facet_offense_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /offense/summary (By Position leaderboard; add franchiseId for … |
| [pff_nfl_facet_pass_blocking](python-helpers/pff-premium-stats-legacy-4.md#pff_nfl_facet_pass_blocking) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /offense/pass_blocking (By Position leaderboard; add … |
| [pff_nfl_facet_pass_rush_summary](python-helpers/pff-premium-stats-legacy-4.md#pff_nfl_facet_pass_rush_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /defense/pass_rush (By Position leaderboard; add franchiseId … |
| [pff_nfl_facet_passing_allowed_pressure](python-helpers/pff-premium-stats-legacy-4.md#pff_nfl_facet_passing_allowed_pressure) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /passing/allowed_pressure (By Position leaderboard; add … |
| [pff_nfl_facet_passing_concept](python-helpers/pff-premium-stats-legacy-4.md#pff_nfl_facet_passing_concept) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /passing/concept (By Position leaderboard; add franchiseId for … |
| [pff_nfl_facet_passing_depth](python-helpers/pff-premium-stats-legacy-4.md#pff_nfl_facet_passing_depth) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /passing/depth (By Position leaderboard; add franchiseId for By … |
| [pff_nfl_facet_passing_detail_stats](python-helpers/pff-premium-stats-legacy-4.md#pff_nfl_facet_passing_detail_stats) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /passing/detail (By Position leaderboard; add franchiseId for … |
| [pff_nfl_facet_passing_pressure](python-helpers/pff-premium-stats-legacy-4.md#pff_nfl_facet_passing_pressure) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /passing/pressure (By Position leaderboard; add franchiseId for … |
| [pff_nfl_facet_passing_summary](python-helpers/pff-premium-stats-legacy-4.md#pff_nfl_facet_passing_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /passing/summary (By Position leaderboard; add franchiseId for … |
| [pff_nfl_facet_pbes](python-helpers/pff-premium-stats-legacy-4.md#pff_nfl_facet_pbes) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /signature/pass-blocking/efficiency/line (By Position … |
| [pff_nfl_facet_prps](python-helpers/pff-premium-stats-legacy-4.md#pff_nfl_facet_prps) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /signature/defense/outside_pass_rush (By Position leaderboard; … |
| [pff_nfl_facet_punting_summary](python-helpers/pff-premium-stats-legacy-4.md#pff_nfl_facet_punting_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /punting/summary (By Position leaderboard; add franchiseId for … |
| [pff_nfl_facet_receiving_concept](python-helpers/pff-premium-stats-legacy-4.md#pff_nfl_facet_receiving_concept) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /receiving/concept (By Position leaderboard; add franchiseId … |
| [pff_nfl_facet_receiving_coverage](python-helpers/pff-premium-stats-legacy-4.md#pff_nfl_facet_receiving_coverage) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /receiving/coverage (By Position leaderboard; add franchiseId … |
| [pff_nfl_facet_receiving_coverage_stats](python-helpers/pff-premium-stats-legacy-4.md#pff_nfl_facet_receiving_coverage_stats) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /defense/coverage_matchup (By Position leaderboard; add … |
| [pff_nfl_facet_receiving_depth](python-helpers/pff-premium-stats-legacy-4.md#pff_nfl_facet_receiving_depth) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /receiving/depth (By Position leaderboard; add franchiseId for … |
| [pff_nfl_facet_receiving_scheme](python-helpers/pff-premium-stats-legacy-4.md#pff_nfl_facet_receiving_scheme) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /receiving/scheme (By Position leaderboard; add franchiseId for … |
| [pff_nfl_facet_receiving_summary](python-helpers/pff-premium-stats-legacy-4.md#pff_nfl_facet_receiving_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /receiving/summary (By Position leaderboard; add franchiseId … |
| [pff_nfl_facet_return_summary](python-helpers/pff-premium-stats-legacy-5.md#pff_nfl_facet_return_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /return/summary (By Position leaderboard; add franchiseId for … |
| [pff_nfl_facet_run_blocking](python-helpers/pff-premium-stats-legacy-5.md#pff_nfl_facet_run_blocking) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /offense/run_blocking (By Position leaderboard; add franchiseId … |
| [pff_nfl_facet_run_defense_summary](python-helpers/pff-premium-stats-legacy-5.md#pff_nfl_facet_run_defense_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /defense/run (By Position leaderboard; add franchiseId for By … |
| [pff_nfl_facet_rushing_direction_stats](python-helpers/pff-premium-stats-legacy-5.md#pff_nfl_facet_rushing_direction_stats) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /rushing/direction (By Position leaderboard; add franchiseId … |
| [pff_nfl_facet_rushing_summary](python-helpers/pff-premium-stats-legacy-5.md#pff_nfl_facet_rushing_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /rushing/summary (By Position leaderboard; add franchiseId for … |
| [pff_nfl_facet_slot_coverages](python-helpers/pff-premium-stats-legacy-5.md#pff_nfl_facet_slot_coverages) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /signature/defense/slot_coverage (By Position leaderboard; add … |
| [pff_nfl_facet_special_teams_summary](python-helpers/pff-premium-stats-legacy-5.md#pff_nfl_facet_special_teams_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /special/summary (By Position leaderboard; add franchiseId for … |
| [pff_nfl_facet_time_in_pockets](python-helpers/pff-premium-stats-legacy-5.md#pff_nfl_facet_time_in_pockets) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /signature/passing/time_in_pocket (By Position leaderboard; add … |
| [pff_nfl_games](python-helpers/pff-premium-stats-legacy-5.md#pff_nfl_games) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Games list for league-season(-week) |
| [pff_nfl_leagues](python-helpers/pff-premium-stats-legacy-5.md#pff_nfl_leagues) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Leagues + seasons + week groups (bootstrap) |
| [pff_nfl_player_defense_summary](python-helpers/pff-premium-stats-legacy-5.md#pff_nfl_player_defense_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Player-detail report /defense/summary (per-week + totals for one player) |
| [pff_nfl_player_offense_blocking](python-helpers/pff-premium-stats-legacy-5.md#pff_nfl_player_offense_blocking) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Player-detail report /offense/blocking (per-week + totals for one player) |
| [pff_nfl_player_offense_summary](python-helpers/pff-premium-stats-legacy-5.md#pff_nfl_player_offense_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Player-detail report /offense/summary (per-week + totals for one player) |
| [pff_nfl_player_passing_summary](python-helpers/pff-premium-stats-legacy-5.md#pff_nfl_player_passing_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Player-detail report /passing/summary (per-week + totals for one player) |
| [pff_nfl_player_position_pivot](python-helpers/pff-premium-stats-legacy-5.md#pff_nfl_player_position_pivot) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Positional-pivot export (JSON; UI also uses this for CSV download) |
| [pff_nfl_player_receiving_summary](python-helpers/pff-premium-stats-legacy-5.md#pff_nfl_player_receiving_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Player-detail report /receiving/summary (per-week + totals for one player) |
| [pff_nfl_player_rushing_summary](python-helpers/pff-premium-stats-legacy-5.md#pff_nfl_player_rushing_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Player-detail report /rushing/summary (per-week + totals for one player) |
| [pff_nfl_player_seasons](python-helpers/pff-premium-stats-legacy-5.md#pff_nfl_player_seasons) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Seasons a player has data for |
| [pff_nfl_player_snaps_summary](python-helpers/pff-premium-stats-legacy-5.md#pff_nfl_player_snaps_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Player-detail report /snaps/summary (per-week + totals for one player) |
| [pff_nfl_players](python-helpers/pff-premium-stats-legacy-5.md#pff_nfl_players) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Player search (name=) or lookup (id=) |
| [pff_nfl_teams](python-helpers/pff-premium-stats-legacy-5.md#pff_nfl_teams) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Teams / franchise groups + games for a league-season |
| [pff_nfl_teams_overview](python-helpers/pff-premium-stats-legacy-5.md#pff_nfl_teams_overview) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Team overview table (By Team landing) |
| [pff_ufl_facet_blocking_summary](python-helpers/pff-premium-stats-legacy-5.md#pff_ufl_facet_blocking_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /offense/blocking (By Position leaderboard; add franchiseId for … |
| [pff_ufl_facet_coverage_scheme](python-helpers/pff-premium-stats-legacy-5.md#pff_ufl_facet_coverage_scheme) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /defense/coverage_scheme (By Position leaderboard; add … |
| [pff_ufl_facet_coverage_summary](python-helpers/pff-premium-stats-legacy-5.md#pff_ufl_facet_coverage_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /defense/coverage (By Position leaderboard; add franchiseId for … |
| [pff_ufl_facet_defense_summary](python-helpers/pff-premium-stats-legacy-5.md#pff_ufl_facet_defense_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /defense/summary (By Position leaderboard; add franchiseId for … |
| [pff_ufl_facet_field_goal_summary](python-helpers/pff-premium-stats-legacy-5.md#pff_ufl_facet_field_goal_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /field_goal/summary (By Position leaderboard; add franchiseId … |
| [pff_ufl_facet_kicking_summary](python-helpers/pff-premium-stats-legacy-5.md#pff_ufl_facet_kicking_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /kickoff/summary (By Position leaderboard; add franchiseId for … |
| [pff_ufl_facet_offense_summary](python-helpers/pff-premium-stats-legacy-5.md#pff_ufl_facet_offense_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /offense/summary (By Position leaderboard; add franchiseId for … |
| [pff_ufl_facet_pass_blocking](python-helpers/pff-premium-stats-legacy-5.md#pff_ufl_facet_pass_blocking) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /offense/pass_blocking (By Position leaderboard; add … |
| [pff_ufl_facet_pass_rush_summary](python-helpers/pff-premium-stats-legacy-6.md#pff_ufl_facet_pass_rush_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /defense/pass_rush (By Position leaderboard; add franchiseId … |
| [pff_ufl_facet_passing_allowed_pressure](python-helpers/pff-premium-stats-legacy-6.md#pff_ufl_facet_passing_allowed_pressure) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /passing/allowed_pressure (By Position leaderboard; add … |
| [pff_ufl_facet_passing_concept](python-helpers/pff-premium-stats-legacy-6.md#pff_ufl_facet_passing_concept) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /passing/concept (By Position leaderboard; add franchiseId for … |
| [pff_ufl_facet_passing_depth](python-helpers/pff-premium-stats-legacy-6.md#pff_ufl_facet_passing_depth) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /passing/depth (By Position leaderboard; add franchiseId for By … |
| [pff_ufl_facet_passing_detail_stats](python-helpers/pff-premium-stats-legacy-6.md#pff_ufl_facet_passing_detail_stats) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /passing/detail (By Position leaderboard; add franchiseId for … |
| [pff_ufl_facet_passing_pressure](python-helpers/pff-premium-stats-legacy-6.md#pff_ufl_facet_passing_pressure) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /passing/pressure (By Position leaderboard; add franchiseId for … |
| [pff_ufl_facet_passing_summary](python-helpers/pff-premium-stats-legacy-6.md#pff_ufl_facet_passing_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /passing/summary (By Position leaderboard; add franchiseId for … |
| [pff_ufl_facet_pbes](python-helpers/pff-premium-stats-legacy-6.md#pff_ufl_facet_pbes) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /signature/pass-blocking/efficiency/line (By Position … |
| [pff_ufl_facet_prps](python-helpers/pff-premium-stats-legacy-6.md#pff_ufl_facet_prps) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /signature/defense/outside_pass_rush (By Position leaderboard; … |
| [pff_ufl_facet_punting_summary](python-helpers/pff-premium-stats-legacy-6.md#pff_ufl_facet_punting_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /punting/summary (By Position leaderboard; add franchiseId for … |
| [pff_ufl_facet_receiving_concept](python-helpers/pff-premium-stats-legacy-6.md#pff_ufl_facet_receiving_concept) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /receiving/concept (By Position leaderboard; add franchiseId … |
| [pff_ufl_facet_receiving_coverage](python-helpers/pff-premium-stats-legacy-6.md#pff_ufl_facet_receiving_coverage) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /receiving/coverage (By Position leaderboard; add franchiseId … |
| [pff_ufl_facet_receiving_coverage_stats](python-helpers/pff-premium-stats-legacy-6.md#pff_ufl_facet_receiving_coverage_stats) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /defense/coverage_matchup (By Position leaderboard; add … |
| [pff_ufl_facet_receiving_depth](python-helpers/pff-premium-stats-legacy-6.md#pff_ufl_facet_receiving_depth) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /receiving/depth (By Position leaderboard; add franchiseId for … |
| [pff_ufl_facet_receiving_scheme](python-helpers/pff-premium-stats-legacy-6.md#pff_ufl_facet_receiving_scheme) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /receiving/scheme (By Position leaderboard; add franchiseId for … |
| [pff_ufl_facet_receiving_summary](python-helpers/pff-premium-stats-legacy-6.md#pff_ufl_facet_receiving_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /receiving/summary (By Position leaderboard; add franchiseId … |
| [pff_ufl_facet_return_summary](python-helpers/pff-premium-stats-legacy-6.md#pff_ufl_facet_return_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /return/summary (By Position leaderboard; add franchiseId for … |
| [pff_ufl_facet_run_blocking](python-helpers/pff-premium-stats-legacy-6.md#pff_ufl_facet_run_blocking) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /offense/run_blocking (By Position leaderboard; add franchiseId … |
| [pff_ufl_facet_run_defense_summary](python-helpers/pff-premium-stats-legacy-6.md#pff_ufl_facet_run_defense_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /defense/run (By Position leaderboard; add franchiseId for By … |
| [pff_ufl_facet_rushing_direction_stats](python-helpers/pff-premium-stats-legacy-6.md#pff_ufl_facet_rushing_direction_stats) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /rushing/direction (By Position leaderboard; add franchiseId … |
| [pff_ufl_facet_rushing_summary](python-helpers/pff-premium-stats-legacy-6.md#pff_ufl_facet_rushing_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /rushing/summary (By Position leaderboard; add franchiseId for … |
| [pff_ufl_facet_slot_coverages](python-helpers/pff-premium-stats-legacy-6.md#pff_ufl_facet_slot_coverages) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /signature/defense/slot_coverage (By Position leaderboard; add … |
| [pff_ufl_facet_special_teams_summary](python-helpers/pff-premium-stats-legacy-6.md#pff_ufl_facet_special_teams_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /special/summary (By Position leaderboard; add franchiseId for … |
| [pff_ufl_facet_time_in_pockets](python-helpers/pff-premium-stats-legacy-6.md#pff_ufl_facet_time_in_pockets) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Facet report /signature/passing/time_in_pocket (By Position leaderboard; add … |
| [pff_ufl_games](python-helpers/pff-premium-stats-legacy-6.md#pff_ufl_games) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Games list for league-season(-week) |
| [pff_ufl_leagues](python-helpers/pff-premium-stats-legacy-6.md#pff_ufl_leagues) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Leagues + seasons + week groups (bootstrap) |
| [pff_ufl_player_defense_summary](python-helpers/pff-premium-stats-legacy-6.md#pff_ufl_player_defense_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Player-detail report /defense/summary (per-week + totals for one player) |
| [pff_ufl_player_offense_blocking](python-helpers/pff-premium-stats-legacy-6.md#pff_ufl_player_offense_blocking) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Player-detail report /offense/blocking (per-week + totals for one player) |
| [pff_ufl_player_offense_summary](python-helpers/pff-premium-stats-legacy-7.md#pff_ufl_player_offense_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Player-detail report /offense/summary (per-week + totals for one player) |
| [pff_ufl_player_passing_summary](python-helpers/pff-premium-stats-legacy-7.md#pff_ufl_player_passing_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Player-detail report /passing/summary (per-week + totals for one player) |
| [pff_ufl_player_position_pivot](python-helpers/pff-premium-stats-legacy-7.md#pff_ufl_player_position_pivot) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Positional-pivot export (JSON; UI also uses this for CSV download) |
| [pff_ufl_player_receiving_summary](python-helpers/pff-premium-stats-legacy-7.md#pff_ufl_player_receiving_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Player-detail report /receiving/summary (per-week + totals for one player) |
| [pff_ufl_player_rushing_summary](python-helpers/pff-premium-stats-legacy-7.md#pff_ufl_player_rushing_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Player-detail report /rushing/summary (per-week + totals for one player) |
| [pff_ufl_player_seasons](python-helpers/pff-premium-stats-legacy-7.md#pff_ufl_player_seasons) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Seasons a player has data for |
| [pff_ufl_player_snaps_summary](python-helpers/pff-premium-stats-legacy-7.md#pff_ufl_player_snaps_summary) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Player-detail report /snaps/summary (per-week + totals for one player) |
| [pff_ufl_players](python-helpers/pff-premium-stats-legacy-7.md#pff_ufl_players) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Player search (name=) or lookup (id=) |
| [pff_ufl_teams](python-helpers/pff-premium-stats-legacy-7.md#pff_ufl_teams) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Teams / franchise groups + games for a league-season |
| [pff_ufl_teams_overview](python-helpers/pff-premium-stats-legacy-7.md#pff_ufl_teams_overview) | LEGACY (premium.pff.com cookie auth; prefer the pff_api_* Developer API wrappers). Team overview table (By Team landing) |

## sportsdataverse-data releases

| Function | Summary |
|---|---|
| [load_source_pbp](python-helpers/sportsdataverse-data-releases.md#load_source_pbp) | Load play-by-play as one source supplies it, with nothing repaired, reordered or modeled. |

## stats.ncaa.org

| Function | Summary |
|---|---|
| [college_softball_re24](python-helpers/stats-ncaa-org.md#college_softball_re24) | see the core function's Returns table. |
| [college_softball_state](python-helpers/stats-ncaa-org.md#college_softball_state) | see the core function's Returns table. |
| [college_softball_wpa](python-helpers/stats-ncaa-org.md#college_softball_wpa) | see the core function's Returns table. |

## MLS official web API

| Function | Summary |
|---|---|
| [mls_match_report](python-helpers/mls-official-web-api.md#mls_match_report) | One MLS match as a report: score, team and player totals, shot map, running xG and key moments. |
| [mls_match_report_tables](python-helpers/mls-official-web-api.md#mls_match_report_tables) | Build a match report from the match, its key events and its commentary, already read. |

## Yahoo Sports Shangrila

| Function | Summary |
|---|---|
| [yahoo_injuries_snapshot](python-helpers/yahoo-sports-shangrila.md#yahoo_injuries_snapshot) | Fetch Yahoo's league injury report for one or more leagues (one request each). |
| [yahoo_odds_snapshot](python-helpers/yahoo-sports-shangrila.md#yahoo_odds_snapshot) | Fetch Yahoo's playbook game odds for one or more leagues (one request each). |
| [yahoo_transactions_snapshot](python-helpers/yahoo-sports-shangrila.md#yahoo_transactions_snapshot) | Fetch Yahoo's per-team transaction pages for the given teams. |

## Play-by-play processing

| Function | Summary |
|---|---|
| [nbagl_enhanced_pbp](python-helpers/play-by-play-processing.md#nbagl_enhanced_pbp) | Return a normalized enhanced play-by-play frame for a G-League game. |
| [nbagl_on_court](python-helpers/play-by-play-processing.md#nbagl_on_court) | Return the rotation-keyed on-court player frame for a G-League game. |
| [nbagl_possessions](python-helpers/play-by-play-processing.md#nbagl_possessions) | Return the possession-level lineup stint matrix for a G-League game. |
| [nbagl_rapm_from_games](python-helpers/play-by-play-processing.md#nbagl_rapm_from_games) | Compute per-player RAPM estimates over a sequence of G-League games. |

## Models and calculators

| Function | Summary |
|---|---|
| [cricket_expected_runs](python-helpers/models-and-calculators.md#cricket_expected_runs) | Expected remaining runs + run rate from a win-probability-scored state frame. |
| [cricket_match_state](python-helpers/models-and-calculators.md#cricket_match_state) | Extract over-level match state from an ESPN cricket summary/scoreboard payload. |
| [cricket_win_probability](python-helpers/models-and-calculators.md#cricket_win_probability) | In-play win probability for the batting/chasing team from match state. |
| [cricket_wpa](python-helpers/models-and-calculators.md#cricket_wpa) | Batting/bowling win-probability added per over/wicket transition. |
| [deserved_wins](python-helpers/models-and-calculators.md#deserved_wins) | Season deserved wins and luck per team from `paper_index_games` rows. |
| [paper_index_game](python-helpers/models-and-calculators.md#paper_index_game) | Paper Index of one game: each side's deserved-win share and the eight margins. |
| [paper_index_games](python-helpers/models-and-calculators.md#paper_index_games) | Paper Index of every completed game in a pbp frame, one row per team per game. |
| [wch_ratings](python-helpers/models-and-calculators.md#wch_ratings) | WCH opponent-adjusted goal-margin ratings over a set of scoreboard dates. |

## Analytics

| Function | Summary |
|---|---|
| [basketball_percentiles](python-helpers/analytics.md#basketball_percentiles) | The percentile ladder of a season's team-games, one season after another. |
| [basketball_team_games](python-helpers/analytics.md#basketball_team_games) | One row per team and game with the rates a percentile ladder ranks. |
| [chain_adjusted_splits](python-helpers/analytics.md#chain_adjusted_splits) | What a drive is worth in each split, adjusted for the offense and the defense on the field. |
| [chain_game_check](python-helpers/analytics.md#chain_game_check) | Game by game: points on the chain, points known to be off it, and the final score. |
| [chain_starts](python-helpers/analytics.md#chain_starts) | Where units start and what one is worth: the first draw of a simulator. |
| [chain_transitions](python-helpers/analytics.md#chain_transitions) | From each node: what happens, where it goes, how often, and what it is worth. |
| [college_shot_attempts](python-helpers/analytics.md#college_shot_attempts) | The source is the stats.ncaa.org shot chart (2019 on), whose `dist_ft` is never null. ESPN's |
| [college_shot_events](python-helpers/analytics.md#college_shot_events) | Field-goal-attempt events from released ESPN men's / women's college shots. |
| [defense_vs_position](python-helpers/analytics.md#defense_vs_position) | EPA/play, success and explosive rate each defense allowed to QBs, RBs, WRs and TEs. |
| [espn_fantasy_season](python-helpers/analytics.md#espn_fantasy_season) | Fetch a public ESPN fantasy league's regular season (one request). |
| [fantasy_luck](python-helpers/analytics.md#fantasy_luck) | Expected wins and luck for every team in a head-to-head points league. |
| [fantasy_playoff_odds](python-helpers/analytics.md#fantasy_playoff_odds) | Playoff odds for every team, by playing out the rest of the regular season `n_sims` times. |
| [football_attempts](python-helpers/analytics.md#football_attempts) | Field-goal, air-yards, fourth-down and down-x-distance attempts from released `espn_{cfb,nfl}_pbp`. |
| [football_chain_steps](python-helpers/analytics.md#football_chain_steps) | Drive steps for the NFL or college football from the ESPN releases. |
| [football_events](python-helpers/analytics.md#football_events) | Dropback / target / carry / team-play events from released `espn_{cfb,nfl}_pbp` plays. |
| [metric_curves](python-helpers/analytics.md#metric_curves) | League, team and player rate curves from an `ATTEMPT_SCHEMA` frame. |
| [mlb_count_chain_steps](python-helpers/analytics.md#mlb_count_chain_steps) | Plate-appearance steps for MLB: the count, pitch by pitch, then the ball in play. |
| [mlb_inning_chain_steps](python-helpers/analytics.md#mlb_inning_chain_steps) | Half-inning steps for MLB: 24 base-out states, one step per plate appearance, points are runs. |
| [nba_chain_steps](python-helpers/analytics.md#nba_chain_steps) | Possession steps for the NBA or WNBA from the stats.nba.com / stats.wnba.com releases. |
| [ncaa_basketball_chain_steps](python-helpers/analytics.md#ncaa_basketball_chain_steps) | Possession steps for men's or women's college basketball from the stats.ncaa.org releases. |
| [nflfastr_attempts](python-helpers/analytics.md#nflfastr_attempts) | The same attempts from `nfl_model_pbp` (the nflfastR shape), which carries air yards. |
| [nhl_chain_steps](python-helpers/analytics.md#nhl_chain_steps) | Steps between whistles for the NHL, seen from the team that won the faceoff. |
| [rolling_windows](python-helpers/analytics-2.md#rolling_windows) | Rolling-window form for every entity with an event in `season`. |
| [shot_attempts](python-helpers/analytics-2.md#shot_attempts) | Regular-season (`season_type_id` `"2"`) and playoff (`"4"`) shots; success = |
| [shot_events](python-helpers/analytics-2.md#shot_events) | Field-goal-attempt events from released `{nba,wnba}_stats_shots`. |
| [sleeper_fantasy_season](python-helpers/analytics-2.md#sleeper_fantasy_season) | Fetch a Sleeper league's regular season (three requests, plus one per week). |

## Cache and configuration

| Function | Summary |
|---|---|
| [cache_stats](python-helpers/cache-and-configuration.md#cache_stats) | Return a snapshot of the cache for debugging / inspection. |
| [clear_team_cache](python-helpers/cache-and-configuration.md#clear_team_cache) | Reset the in-process team-list cache. |
| [get_cache_mode](python-helpers/cache-and-configuration.md#get_cache_mode) | Return the current cache mode. |
| [set_cache_mode](python-helpers/cache-and-configuration.md#set_cache_mode) | Switch the global cache mode. |
| [set_default_ttl](python-helpers/cache-and-configuration.md#set_default_ttl) | Override the default TTL for endpoints not matched by the tier rules. |

## IDs and crosswalks

| Function | Summary |
|---|---|
| [find_athlete](python-helpers/ids-and-crosswalks.md#find_athlete) | Resolve an athlete name to ESPN athlete metadata. |
| [find_event](python-helpers/ids-and-crosswalks.md#find_event) | Resolve a game to its ESPN event ID via the scoreboard endpoint. |
| [find_team](python-helpers/ids-and-crosswalks.md#find_team) | Resolve a team name to ESPN team metadata. |
| [function_count](python-helpers/ids-and-crosswalks.md#function_count) | Count the public callables returned by `list_functions` for each league or provider. |
| [list_functions](python-helpers/ids-and-crosswalks.md#list_functions) | List public SportsDataverse callables by league or provider. |
| [load_field_descriptions](python-helpers/ids-and-crosswalks.md#load_field_descriptions) | Load the column descriptions of every documented function, as one table. |
