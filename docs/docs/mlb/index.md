---
title: MLB
sidebar_label: MLB
description: "sdv-py MLB: endpoint references, dataset loaders and parsers for MLB in the SportsDataverse Python package."
---
# MLB (`sportsdataverse.mlb`)

## Data sources

| Source | APIs / hosts | Functions | Auth |
|---|---|---:|---|
| [ESPN](#espn) | `cdn.espn.com`, `site.api.espn.com`, `site.web.api.espn.com` +1 more | 156 | none |
| [sportsdataverse-data releases](#sportsdataverse-data-releases) | `github.com` | 83 | none |
| [MLB Stats API](#mlb-stats-api) | `statsapi.mlb.com` | 84 | none |
| [Baseball Savant (Statcast)](#baseball-savant-statcast) | `baseballsavant.mlb.com` | 43 | none |
| [Chadwick Baseball Bureau register](#chadwick-baseball-bureau-register) | `github.com` | 6 | none |
| [Retrosheet](#retrosheet) | `www.retrosheet.org` | 29 | none |
| [Fox Sports API](#fox-sports-api) | `api.foxsports.com` | 23 | none |
| [Additional functions](reference/additional) | hand-written wrappers & helpers | 188 | — |

## ESPN {#espn}

| Reference | Functions |
|---|---:|
| [ESPN site API (v2)](reference/site) | 23 |
| [ESPN web API (v3)](reference/web) | 6 |
| [ESPN core API (v2)](reference/core) | 85 |
| [ESPN FPI API (fitt v3)](reference/fitt) | 1 |
| [ESPN CDN API (cdn.espn.com)](reference/cdn) | 4 |
| [Hand-written wrappers](reference/additional/espn) | 37 |

## sportsdataverse-data releases {#sportsdataverse-data-releases}

| Reference | Functions |
|---|---:|
| [sportsdataverse-data releases](reference/loaders) | 81 |
| [Hand-written wrappers](reference/additional/sportsdataverse-data-releases) | 2 |

## MLB Stats API {#mlb-stats-api}

| Reference | Functions |
|---|---:|
| [MLB Stats API](reference/mlb_api) | 64 |
| [Hand-written wrappers](reference/additional/mlb-stats-api) | 20 |

## Baseball Savant (Statcast) {#baseball-savant-statcast}

| Reference | Functions |
|---|---:|
| [MLB Statcast (Baseball Savant)](reference/mlb_statcast) | 39 |
| [Hand-written wrappers](reference/additional/baseball-savant-statcast) | 4 |

## Chadwick Baseball Bureau register {#chadwick-baseball-bureau-register}

| Reference | Functions |
|---|---:|
| [Hand-written wrappers](reference/additional/chadwick-baseball-bureau-register) | 6 |

## Retrosheet {#retrosheet}

| Reference | Functions |
|---|---:|
| [Hand-written wrappers](reference/additional/retrosheet) | 29 |

## Fox Sports API {#fox-sports-api}

| Reference | Functions |
|---|---:|
| [Hand-written wrappers](reference/additional/fox-sports-api) | 23 |
## Tools and helpers

### Models and calculators {#models-and-calculators}

- [`as_of_split`](reference/additional/models-and-calculators#as_of_split)
- [`build_we_table`](reference/additional/models-and-calculators#build_we_table)
- [`count_strike_run_value`](reference/additional/models-and-calculators#count_strike_run_value)
- [`event_run_value`](reference/additional/models-and-calculators#event_run_value)
- [`leverage_index`](reference/additional/models-and-calculators#leverage_index)
- [`mae`](reference/additional/models-and-calculators#mae)
- [`mlb_base_out_transitions`](reference/additional/models-and-calculators#mlb_base_out_transitions)
- [`mlb_batter_projection`](reference/additional/models-and-calculators#mlb_batter_projection)
- [`mlb_command_plus`](reference/additional/models-and-calculators#mlb_command_plus)
- [`mlb_expected_home_runs`](reference/additional/models-and-calculators#mlb_expected_home_runs)
- [`mlb_expected_stats`](reference/additional/models-and-calculators#mlb_expected_stats)
- [`mlb_markov_run_expectancy`](reference/additional/models-and-calculators#mlb_markov_run_expectancy)
- [`mlb_pitch_classify`](reference/additional/models-and-calculators#mlb_pitch_classify)
- [`mlb_prop_strikeouts`](reference/additional/models-and-calculators#mlb_prop_strikeouts)
- [`mlb_prop_team_runs`](reference/additional/models-and-calculators#mlb_prop_team_runs)
- [`mlb_props`](reference/additional/models-and-calculators#mlb_props)
- [`mlb_pythagenpat`](reference/additional/models-and-calculators#mlb_pythagenpat)
- [`mlb_pythagenpat_table`](reference/additional/models-and-calculators#mlb_pythagenpat_table)
- [`mlb_run_expectancy_matrix`](reference/additional/models-and-calculators#mlb_run_expectancy_matrix)
- [`mlb_stuff_plus`](reference/additional/models-and-calculators#mlb_stuff_plus)
- [`mlb_swing_decision`](reference/additional/models-and-calculators#mlb_swing_decision)
- [`mlb_team_elo`](reference/additional/models-and-calculators#mlb_team_elo)
- [`mlb_team_projection`](reference/additional/models-and-calculators#mlb_team_projection)
- [`mlb_win_expectancy`](reference/additional/models-and-calculators#mlb_win_expectancy)
- [`mlb_win_probability_added`](reference/additional/models-and-calculators#mlb_win_probability_added)
- [`pbp_base_out_states`](reference/additional/models-and-calculators-2#pbp_base_out_states)
- [`pearson_corr`](reference/additional/models-and-calculators-2#pearson_corr)
- [`prop_over_prob`](reference/additional/models-and-calculators-2#prop_over_prob)
- [`run_value`](reference/additional/models-and-calculators-2#run_value)
- [`spearman_corr`](reference/additional/models-and-calculators-2#spearman_corr)

### Analytics {#analytics}

- [`add_sequence_features`](reference/additional/analytics#add_sequence_features)
- [`advancement_opportunities`](reference/additional/analytics#advancement_opportunities)
- [`bip_trajectory_features`](reference/additional/analytics#bip_trajectory_features)
- [`called_strike_prob_grid`](reference/additional/analytics#called_strike_prob_grid)
- [`catch_prob_surface`](reference/additional/analytics#catch_prob_surface)
- [`fit_zone_model`](reference/additional/analytics#fit_zone_model)
- [`mlb_baserunning_value`](reference/additional/analytics#mlb_baserunning_value)
- [`mlb_catcher_blocking`](reference/additional/analytics#mlb_catcher_blocking)
- [`mlb_catcher_framing`](reference/additional/analytics#mlb_catcher_framing)
- [`mlb_catcher_throwing`](reference/additional/analytics#mlb_catcher_throwing)
- [`mlb_event_run_values`](reference/additional/analytics#mlb_event_run_values)
- [`mlb_fielding_oaa`](reference/additional/analytics#mlb_fielding_oaa)
- [`mlb_game_story`](reference/additional/analytics#mlb_game_story)
- [`mlb_injury_risk`](reference/additional/analytics#mlb_injury_risk)
- [`mlb_park_run_factors`](reference/additional/analytics#mlb_park_run_factors)
- [`mlb_pitch_era`](reference/additional/analytics#mlb_pitch_era)
- [`mlb_pitch_tunneling`](reference/additional/analytics#mlb_pitch_tunneling)
- [`mlb_player_value`](reference/additional/analytics#mlb_player_value)
- [`mlb_player_value_parts`](reference/additional/analytics-2#mlb_player_value_parts)
- [`mlb_runs_per_win`](reference/additional/analytics-2#mlb_runs_per_win)
- [`mlb_sequence_run_value`](reference/additional/analytics-2#mlb_sequence_run_value)
- [`mlb_stolen_base_value`](reference/additional/analytics-2#mlb_stolen_base_value)
- [`mlb_times_through_order`](reference/additional/analytics-2#mlb_times_through_order)
- [`mlb_umpire_bias`](reference/additional/analytics-2#mlb_umpire_bias)
- [`mlb_umpire_called_strike_prob`](reference/additional/analytics-2#mlb_umpire_called_strike_prob)
- [`pitch_features`](reference/additional/analytics-2#pitch_features)
- [`pitcher_appearance_trends`](reference/additional/analytics-2#pitcher_appearance_trends)
- [`predict_sb_success`](reference/additional/analytics-2#predict_sb_success)
- [`retrosheet_fielding_time`](reference/additional/analytics-2#retrosheet_fielding_time)
- [`sb_attempts_from_pitches`](reference/additional/analytics-2#sb_attempts_from_pitches)
- [`sb_attempts_from_statsapi`](reference/additional/analytics-2#sb_attempts_from_statsapi)
- [`sb_success_surface`](reference/additional/analytics-2#sb_success_surface)
- [`siera_like`](reference/additional/analytics-2#siera_like)
- [`tto_penalty_table`](reference/additional/analytics-2#tto_penalty_table)
- [`x_era`](reference/additional/analytics-2#x_era)

### Dates and seasons {#dates-and-seasons}

- [`most_recent_mlb_season`](reference/additional/dates-and-seasons#most_recent_mlb_season)

### IDs and crosswalks {#ids-and-crosswalks}

- [`load_mlb_team_ids`](reference/additional/ids-and-crosswalks#load_mlb_team_ids)


## See also

- [sdvplot](https://sdvplot.sportsdataverse.org/) — `surface("mlb")` draws the field in a team's colors
- [sportypy](https://sportypy.sportsdataverse.org/) — the regulation MLB field sdvplot draws with

## Examples

Worked examples — executed notebooks rendered as pages (refreshed weekly against the live APIs):

- [Quickstart](../tutorials/01_quickstart.md)
- [MLB tutorial](../tutorials/09_mlb_intro.md)

## Python ↔ R parity

Each `sportsdataverse` function and its equivalent in the sister R package, [`baseballr`](https://billpetti.github.io/baseballr). Same-named where possible; the R column links the package's pkgdown reference.

| `sportsdataverse.mlb` (Python) | `baseballr` (R) |
|---|---|
| [`espn_mlb_athletes_index`](reference/additional/espn#espn_mlb_athletes_index) | [`espn_mlb_athletes_index`](https://billpetti.github.io/baseballr/reference/espn_mlb_athletes_index.html) |
| [`espn_mlb_award`](reference/core/other#espn_mlb_award) | [`espn_mlb_award`](https://billpetti.github.io/baseballr/reference/espn_mlb_award.html) |
| [`espn_mlb_betting`](reference/additional/espn#espn_mlb_betting) | [`espn_mlb_betting`](https://billpetti.github.io/baseballr/reference/espn_mlb_betting.html) |
| [`espn_mlb_calendar`](reference/additional/espn#espn_mlb_calendar) | [`espn_mlb_calendar`](https://billpetti.github.io/baseballr/reference/espn_mlb_calendar.html) |
| [`espn_mlb_coach`](reference/core/other#espn_mlb_coach) | [`espn_mlb_coach`](https://billpetti.github.io/baseballr/reference/espn_mlb_coach.html) |
| [`espn_mlb_coach_record`](reference/core/other#espn_mlb_coach_record) | [`espn_mlb_coach_record`](https://billpetti.github.io/baseballr/reference/espn_mlb_coach_record.html) |
| [`espn_mlb_coach_season`](reference/core/other#espn_mlb_coach_season) | [`espn_mlb_coach_season`](https://billpetti.github.io/baseballr/reference/espn_mlb_coach_season.html) |
| [`espn_mlb_coaches`](reference/additional/espn#espn_mlb_coaches) | [`espn_mlb_coaches`](https://billpetti.github.io/baseballr/reference/espn_mlb_coaches.html) |
| [`espn_mlb_conferences`](reference/site/other#espn_mlb_conferences) | [`espn_mlb_conferences`](https://billpetti.github.io/baseballr/reference/espn_mlb_conferences.html) |
| [`espn_mlb_draft`](reference/site/other#espn_mlb_draft) | [`espn_mlb_draft`](https://billpetti.github.io/baseballr/reference/espn_mlb_draft.html) |
| [`espn_mlb_draft_status`](reference/additional/espn#espn_mlb_draft_status) | [`espn_mlb_draft_status`](https://billpetti.github.io/baseballr/reference/espn_mlb_draft_status.html) |
| [`espn_mlb_franchise`](reference/core/other#espn_mlb_franchise) | [`espn_mlb_franchise`](https://billpetti.github.io/baseballr/reference/espn_mlb_franchise.html) |
| [`espn_mlb_franchises`](reference/core/other#espn_mlb_franchises) | [`espn_mlb_franchises`](https://billpetti.github.io/baseballr/reference/espn_mlb_franchises.html) |
| [`espn_mlb_freeagents`](reference/additional/espn#espn_mlb_freeagents) | [`espn_mlb_freeagents`](https://billpetti.github.io/baseballr/reference/espn_mlb_freeagents.html) |
| [`espn_mlb_futures`](reference/additional/espn#espn_mlb_futures) | [`espn_mlb_futures`](https://billpetti.github.io/baseballr/reference/espn_mlb_futures.html) |
| [`espn_mlb_game_all`](reference/additional/espn#espn_mlb_game_all) | [`espn_mlb_game_all`](https://billpetti.github.io/baseballr/reference/espn_mlb_game_all.html) |
| [`espn_mlb_game_broadcasts`](reference/core/game-2#espn_mlb_game_broadcasts) | [`espn_mlb_game_broadcasts`](https://billpetti.github.io/baseballr/reference/espn_mlb_game_broadcasts.html) |
| [`espn_mlb_game_info`](reference/additional/espn#espn_mlb_game_info) | [`espn_mlb_game_info`](https://billpetti.github.io/baseballr/reference/espn_mlb_game_info.html) |
| [`espn_mlb_game_odds`](reference/core/game#espn_mlb_game_odds) | [`espn_mlb_game_odds`](https://billpetti.github.io/baseballr/reference/espn_mlb_game_odds.html) |
| [`espn_mlb_game_official_detail`](reference/core/game-2#espn_mlb_game_official_detail) | [`espn_mlb_game_official_detail`](https://billpetti.github.io/baseballr/reference/espn_mlb_game_official_detail.html) |
| [`espn_mlb_game_officials`](reference/core/game-2#espn_mlb_game_officials) | [`espn_mlb_game_officials`](https://billpetti.github.io/baseballr/reference/espn_mlb_game_officials.html) |
| [`espn_mlb_game_play`](reference/core/game#espn_mlb_game_play) | [`espn_mlb_game_play`](https://billpetti.github.io/baseballr/reference/espn_mlb_game_play.html) |
| [`espn_mlb_game_play_personnel`](reference/core/game-2#espn_mlb_game_play_personnel) | [`espn_mlb_game_play_personnel`](https://billpetti.github.io/baseballr/reference/espn_mlb_game_play_personnel.html) |
| [`espn_mlb_game_player_box`](reference/additional/espn#espn_mlb_game_player_box) | [`espn_mlb_game_player_box`](https://billpetti.github.io/baseballr/reference/espn_mlb_game_player_box.html) |
| [`espn_mlb_game_powerindex`](reference/core/game-2#espn_mlb_game_powerindex) | [`espn_mlb_game_powerindex`](https://billpetti.github.io/baseballr/reference/espn_mlb_game_powerindex.html) |
| [`espn_mlb_game_predictor`](reference/core/game-2#espn_mlb_game_predictor) | [`espn_mlb_game_predictor`](https://billpetti.github.io/baseballr/reference/espn_mlb_game_predictor.html) |
| [`espn_mlb_game_probabilities`](reference/core/game#espn_mlb_game_probabilities) | [`espn_mlb_game_probabilities`](https://billpetti.github.io/baseballr/reference/espn_mlb_game_probabilities.html) |
| [`espn_mlb_game_probables`](reference/additional/espn#espn_mlb_game_probables) | [`espn_mlb_game_probables`](https://billpetti.github.io/baseballr/reference/espn_mlb_game_probables.html) |
| [`espn_mlb_game_propbets`](reference/core/game-2#espn_mlb_game_propbets) | [`espn_mlb_game_propbets`](https://billpetti.github.io/baseballr/reference/espn_mlb_game_propbets.html) |
| [`espn_mlb_game_rosters`](reference/additional/espn#espn_mlb_game_rosters) | [`espn_mlb_game_rosters`](https://billpetti.github.io/baseballr/reference/espn_mlb_game_rosters.html) |
| [`espn_mlb_game_situation`](reference/core/game-2#espn_mlb_game_situation) | [`espn_mlb_game_situation`](https://billpetti.github.io/baseballr/reference/espn_mlb_game_situation.html) |
| [`espn_mlb_game_team_leaders`](reference/core/game#espn_mlb_game_team_leaders) | [`espn_mlb_game_team_leaders`](https://billpetti.github.io/baseballr/reference/espn_mlb_game_team_leaders.html) |
| [`espn_mlb_game_team_linescores`](reference/core/game#espn_mlb_game_team_linescores) | [`espn_mlb_game_team_linescores`](https://billpetti.github.io/baseballr/reference/espn_mlb_game_team_linescores.html) |
| [`espn_mlb_game_team_records`](reference/additional/espn#espn_mlb_game_team_records) | [`espn_mlb_game_team_records`](https://billpetti.github.io/baseballr/reference/espn_mlb_game_team_records.html) |
| [`espn_mlb_game_team_roster`](reference/core/game#espn_mlb_game_team_roster) | [`espn_mlb_game_team_roster`](https://billpetti.github.io/baseballr/reference/espn_mlb_game_team_roster.html) |
| [`espn_mlb_game_team_roster_entry`](reference/additional/espn#espn_mlb_game_team_roster_entry) | [`espn_mlb_game_team_roster_entry`](https://billpetti.github.io/baseballr/reference/espn_mlb_game_team_roster_entry.html) |
| [`espn_mlb_game_team_score`](reference/additional/espn#espn_mlb_game_team_score) | [`espn_mlb_game_team_score`](https://billpetti.github.io/baseballr/reference/espn_mlb_game_team_score.html) |
| [`espn_mlb_game_team_statistics`](reference/core/game#espn_mlb_game_team_statistics) | [`espn_mlb_game_team_statistics`](https://billpetti.github.io/baseballr/reference/espn_mlb_game_team_statistics.html) |
| [`espn_mlb_injuries`](reference/site/other#espn_mlb_injuries) | [`espn_mlb_injuries`](https://billpetti.github.io/baseballr/reference/espn_mlb_injuries.html) |
| [`espn_mlb_leaders`](reference/web#espn_mlb_leaders) | [`espn_mlb_leaders`](https://billpetti.github.io/baseballr/reference/espn_mlb_leaders.html) |
| [`espn_mlb_news`](reference/site/other#espn_mlb_news) | [`espn_mlb_news`](https://billpetti.github.io/baseballr/reference/espn_mlb_news.html) |
| [`espn_mlb_pbp`](reference/additional/espn#espn_mlb_pbp) | [`espn_mlb_pbp`](https://billpetti.github.io/baseballr/reference/espn_mlb_pbp.html) |
| [`espn_mlb_player_awards`](reference/core/player#espn_mlb_player_awards) | [`espn_mlb_player_awards`](https://billpetti.github.io/baseballr/reference/espn_mlb_player_awards.html) |
| [`espn_mlb_player_box`](reference/additional/espn#espn_mlb_player_box) | [`espn_mlb_player_box`](https://billpetti.github.io/baseballr/reference/espn_mlb_player_box.html) |
| [`espn_mlb_player_career_stats`](reference/core/player#espn_mlb_player_career_stats) | [`espn_mlb_player_career_stats`](https://billpetti.github.io/baseballr/reference/espn_mlb_player_career_stats.html) |
| [`espn_mlb_player_contract`](reference/additional/espn#espn_mlb_player_contract) | [`espn_mlb_player_contract`](https://billpetti.github.io/baseballr/reference/espn_mlb_player_contract.html) |
| [`espn_mlb_player_contracts`](reference/core/player#espn_mlb_player_contracts) | [`espn_mlb_player_contracts`](https://billpetti.github.io/baseballr/reference/espn_mlb_player_contracts.html) |
| [`espn_mlb_player_eventlog`](reference/core/player#espn_mlb_player_eventlog) | [`espn_mlb_player_eventlog`](https://billpetti.github.io/baseballr/reference/espn_mlb_player_eventlog.html) |
| [`espn_mlb_player_eventlog_v2`](reference/additional/espn#espn_mlb_player_eventlog_v2) | [`espn_mlb_player_eventlog_v2`](https://billpetti.github.io/baseballr/reference/espn_mlb_player_eventlog_v2.html) |
| [`espn_mlb_player_gamelog`](reference/web#espn_mlb_player_gamelog) | [`espn_mlb_player_gamelog`](https://billpetti.github.io/baseballr/reference/espn_mlb_player_gamelog.html) |
| [`espn_mlb_player_info`](reference/site/other#espn_mlb_player_info) | [`espn_mlb_player_info`](https://billpetti.github.io/baseballr/reference/espn_mlb_player_info.html) |
| [`espn_mlb_player_overview`](reference/web#espn_mlb_player_overview) | [`espn_mlb_player_overview`](https://billpetti.github.io/baseballr/reference/espn_mlb_player_overview.html) |
| [`espn_mlb_player_seasons`](reference/core/player#espn_mlb_player_seasons) | [`espn_mlb_player_seasons`](https://billpetti.github.io/baseballr/reference/espn_mlb_player_seasons.html) |
| [`espn_mlb_player_splits`](reference/web#espn_mlb_player_splits) | [`espn_mlb_player_splits`](https://billpetti.github.io/baseballr/reference/espn_mlb_player_splits.html) |
| [`espn_mlb_player_statisticslog`](reference/core/player#espn_mlb_player_statisticslog) | [`espn_mlb_player_statisticslog`](https://billpetti.github.io/baseballr/reference/espn_mlb_player_statisticslog.html) |
| [`espn_mlb_player_stats`](reference/additional/espn-2#espn_mlb_player_stats) | [`espn_mlb_player_stats`](https://billpetti.github.io/baseballr/reference/espn_mlb_player_stats.html) |
| [`espn_mlb_player_stats_v3`](reference/web#espn_mlb_player_stats_v3) | [`espn_mlb_player_stats_v3`](https://billpetti.github.io/baseballr/reference/espn_mlb_player_stats_v3.html) |
| [`espn_mlb_position`](reference/core/other#espn_mlb_position) | [`espn_mlb_position`](https://billpetti.github.io/baseballr/reference/espn_mlb_position.html) |
| [`espn_mlb_positions`](reference/core/other#espn_mlb_positions) | [`espn_mlb_positions`](https://billpetti.github.io/baseballr/reference/espn_mlb_positions.html) |
| [`espn_mlb_scoreboard`](reference/site/other#espn_mlb_scoreboard) | [`espn_mlb_scoreboard`](https://billpetti.github.io/baseballr/reference/espn_mlb_scoreboard.html) |
| [`espn_mlb_season_awards`](reference/core/season-2#espn_mlb_season_awards) | [`espn_mlb_season_awards`](https://billpetti.github.io/baseballr/reference/espn_mlb_season_awards.html) |
| [`espn_mlb_season_coaches`](reference/core/season#espn_mlb_season_coaches) | [`espn_mlb_coaches`](https://billpetti.github.io/baseballr/reference/espn_mlb_coaches.html) |
| [`espn_mlb_season_draft`](reference/core/season#espn_mlb_season_draft) | [`espn_mlb_season_draft`](https://billpetti.github.io/baseballr/reference/espn_mlb_season_draft.html) |
| [`espn_mlb_season_freeagents`](reference/core/season#espn_mlb_season_freeagents) | [`espn_mlb_freeagents`](https://billpetti.github.io/baseballr/reference/espn_mlb_freeagents.html) |
| [`espn_mlb_season_futures`](reference/core/season#espn_mlb_season_futures) | [`espn_mlb_futures`](https://billpetti.github.io/baseballr/reference/espn_mlb_futures.html) |
| [`espn_mlb_season_group`](reference/core/season#espn_mlb_season_group) | [`espn_mlb_season_group`](https://billpetti.github.io/baseballr/reference/espn_mlb_season_group.html) |
| [`espn_mlb_season_group_children`](reference/core/season#espn_mlb_season_group_children) | [`espn_mlb_season_group_children`](https://billpetti.github.io/baseballr/reference/espn_mlb_season_group_children.html) |
| [`espn_mlb_season_group_teams`](reference/core/season#espn_mlb_season_group_teams) | [`espn_mlb_season_group_teams`](https://billpetti.github.io/baseballr/reference/espn_mlb_season_group_teams.html) |
| [`espn_mlb_season_groups`](reference/core/season#espn_mlb_season_groups) | [`espn_mlb_season_groups`](https://billpetti.github.io/baseballr/reference/espn_mlb_season_groups.html) |
| [`espn_mlb_season_info`](reference/core/season#espn_mlb_season_info) | [`espn_mlb_season_info`](https://billpetti.github.io/baseballr/reference/espn_mlb_season_info.html) |
| [`espn_mlb_season_leaders`](reference/additional/espn-2#espn_mlb_season_leaders) | [`espn_mlb_season_leaders`](https://billpetti.github.io/baseballr/reference/espn_mlb_season_leaders.html) |
| [`espn_mlb_season_players`](reference/core/season#espn_mlb_season_players) | [`espn_mlb_athletes_index`](https://billpetti.github.io/baseballr/reference/espn_mlb_athletes_index.html) |
| [`espn_mlb_season_powerindex`](reference/core/season-2#espn_mlb_season_powerindex) | [`espn_mlb_powerindex`](https://billpetti.github.io/baseballr/reference/espn_mlb_powerindex.html) |
| [`espn_mlb_season_ranking`](reference/additional/espn-2#espn_mlb_season_ranking) | [`espn_mlb_season_ranking`](https://billpetti.github.io/baseballr/reference/espn_mlb_season_ranking.html) |
| [`espn_mlb_season_rankings`](reference/additional/espn-2#espn_mlb_season_rankings) | [`espn_mlb_season_rankings`](https://billpetti.github.io/baseballr/reference/espn_mlb_season_rankings.html) |
| [`espn_mlb_season_type`](reference/core/season#espn_mlb_season_type) | [`espn_mlb_season_type`](https://billpetti.github.io/baseballr/reference/espn_mlb_season_type.html) |
| [`espn_mlb_season_type_leaders`](reference/core/season#espn_mlb_season_type_leaders) | [`espn_mlb_season_leaders`](https://billpetti.github.io/baseballr/reference/espn_mlb_season_leaders.html) |
| [`espn_mlb_season_types`](reference/core/season#espn_mlb_season_types) | [`espn_mlb_season_types`](https://billpetti.github.io/baseballr/reference/espn_mlb_season_types.html) |
| [`espn_mlb_season_week`](reference/core/season#espn_mlb_season_week) | [`espn_mlb_season_week`](https://billpetti.github.io/baseballr/reference/espn_mlb_season_week.html) |
| [`espn_mlb_season_weeks`](reference/core/season#espn_mlb_season_weeks) | [`espn_mlb_season_weeks`](https://billpetti.github.io/baseballr/reference/espn_mlb_season_weeks.html) |
| [`espn_mlb_seasons`](reference/core/other#espn_mlb_seasons) | [`espn_mlb_seasons`](https://billpetti.github.io/baseballr/reference/espn_mlb_seasons.html) |
| [`espn_mlb_standings`](reference/site/other#espn_mlb_standings) | [`espn_mlb_standings`](https://billpetti.github.io/baseballr/reference/espn_mlb_standings.html) |
| [`espn_mlb_summary`](reference/site/other#espn_mlb_summary) | [`espn_mlb_game_all`](https://billpetti.github.io/baseballr/reference/espn_mlb_game_all.html) |
| [`espn_mlb_team`](reference/site/team#espn_mlb_team) | [`espn_mlb_team`](https://billpetti.github.io/baseballr/reference/espn_mlb_team.html) |
| [`espn_mlb_team_box`](reference/additional/espn-2#espn_mlb_team_box) | [`espn_mlb_team_box`](https://billpetti.github.io/baseballr/reference/espn_mlb_team_box.html) |
| [`espn_mlb_team_current_roster`](reference/additional/espn-2#espn_mlb_team_current_roster) | [`espn_mlb_team_current_roster`](https://billpetti.github.io/baseballr/reference/espn_mlb_team_current_roster.html) |
| [`espn_mlb_team_depthchart`](reference/additional/espn-2#espn_mlb_team_depthchart) | [`espn_mlb_team_depthchart`](https://billpetti.github.io/baseballr/reference/espn_mlb_team_depthchart.html) |
| [`espn_mlb_team_injuries`](reference/site/team#espn_mlb_team_injuries) | [`espn_mlb_team_injuries`](https://billpetti.github.io/baseballr/reference/espn_mlb_team_injuries.html) |
| [`espn_mlb_team_leaders`](reference/site/team#espn_mlb_team_leaders) | [`espn_mlb_team_leaders`](https://billpetti.github.io/baseballr/reference/espn_mlb_team_leaders.html) |
| [`espn_mlb_team_news`](reference/site/team#espn_mlb_team_news) | [`espn_mlb_team_news`](https://billpetti.github.io/baseballr/reference/espn_mlb_team_news.html) |
| [`espn_mlb_team_odds_records`](reference/additional/espn-2#espn_mlb_team_odds_records) | [`espn_mlb_team_odds_records`](https://billpetti.github.io/baseballr/reference/espn_mlb_team_odds_records.html) |
| [`espn_mlb_team_record`](reference/site/team#espn_mlb_team_record) | [`espn_mlb_team_record`](https://billpetti.github.io/baseballr/reference/espn_mlb_team_record.html) |
| [`espn_mlb_team_record_detail`](reference/additional/espn-3#espn_mlb_team_record_detail) | [`espn_mlb_team_record_detail`](https://billpetti.github.io/baseballr/reference/espn_mlb_team_record_detail.html) |
| [`espn_mlb_team_roster`](reference/site/team#espn_mlb_team_roster) | [`espn_mlb_team_roster`](https://billpetti.github.io/baseballr/reference/espn_mlb_team_roster.html) |
| [`espn_mlb_team_schedule`](reference/site/team#espn_mlb_team_schedule) | [`espn_mlb_team_schedule`](https://billpetti.github.io/baseballr/reference/espn_mlb_team_schedule.html) |
| [`espn_mlb_team_season_profile`](reference/additional/espn-3#espn_mlb_team_season_profile) | [`espn_mlb_team_season_profile`](https://billpetti.github.io/baseballr/reference/espn_mlb_team_season_profile.html) |
| [`espn_mlb_team_season_roster`](reference/additional/espn-3#espn_mlb_team_season_roster) | [`espn_mlb_team_season_roster`](https://billpetti.github.io/baseballr/reference/espn_mlb_team_season_roster.html) |
| [`espn_mlb_team_season_statistics`](reference/additional/espn-3#espn_mlb_team_season_statistics) | [`espn_mlb_team_season_statistics`](https://billpetti.github.io/baseballr/reference/espn_mlb_team_season_statistics.html) |
| [`espn_mlb_team_stats`](reference/additional/espn-3#espn_mlb_team_stats) | [`espn_mlb_team_stats`](https://billpetti.github.io/baseballr/reference/espn_mlb_team_stats.html) |
| [`espn_mlb_teams`](reference/additional/espn-3#espn_mlb_teams) | [`espn_mlb_teams`](https://billpetti.github.io/baseballr/reference/espn_mlb_teams.html) |
| [`espn_mlb_tournaments`](reference/core/other#espn_mlb_tournaments) | [`espn_mlb_tournaments`](https://billpetti.github.io/baseballr/reference/espn_mlb_tournaments.html) |
| [`espn_mlb_transactions`](reference/site/other#espn_mlb_transactions) | [`espn_mlb_transactions`](https://billpetti.github.io/baseballr/reference/espn_mlb_transactions.html) |
| [`espn_mlb_venues`](reference/core/other#espn_mlb_venues) | [`espn_mlb_venues`](https://billpetti.github.io/baseballr/reference/espn_mlb_venues.html) |
| [`espn_mlb_week_ranking`](reference/additional/espn-3#espn_mlb_week_ranking) | [`espn_mlb_week_ranking`](https://billpetti.github.io/baseballr/reference/espn_mlb_week_ranking.html) |
| [`espn_mlb_week_rankings`](reference/additional/espn-3#espn_mlb_week_rankings) | [`espn_mlb_week_rankings`](https://billpetti.github.io/baseballr/reference/espn_mlb_week_rankings.html) |
| [`espn_mlb_wp`](reference/additional/espn-3#espn_mlb_wp) | [`espn_mlb_wp`](https://billpetti.github.io/baseballr/reference/espn_mlb_wp.html) |
| [`fox_mlb_league_leaders`](reference/additional/fox-sports-api#fox_mlb_league_leaders) | [`fox_mlb_league_leaders`](https://billpetti.github.io/baseballr/reference/fox_mlb_league_leaders.html) |
| [`fox_mlb_odds`](reference/additional/fox-sports-api#fox_mlb_odds) | [`fox_mlb_odds`](https://billpetti.github.io/baseballr/reference/fox_mlb_odds.html) |
| [`fox_mlb_standings`](reference/additional/fox-sports-api#fox_mlb_standings) | [`fox_mlb_standings`](https://billpetti.github.io/baseballr/reference/fox_mlb_standings.html) |
| [`fox_mlb_team_gamelog`](reference/additional/fox-sports-api#fox_mlb_team_gamelog) | [`fox_mlb_team_gamelog`](https://billpetti.github.io/baseballr/reference/fox_mlb_team_gamelog.html) |
| [`fox_mlb_team_roster`](reference/additional/fox-sports-api#fox_mlb_team_roster) | [`fox_mlb_team_roster`](https://billpetti.github.io/baseballr/reference/fox_mlb_team_roster.html) |
| [`fox_mlb_team_stats`](reference/additional/fox-sports-api#fox_mlb_team_stats) | [`fox_mlb_team_stats`](https://billpetti.github.io/baseballr/reference/fox_mlb_team_stats.html) |
| [`load_mlb_batter_projection`](reference/loaders/other#load_mlb_batter_projection) | [`load_mlb_batter_projection`](https://billpetti.github.io/baseballr/reference/load_mlb_batter_projection.html) |
| [`load_mlb_catcher_framing`](reference/loaders/other#load_mlb_catcher_framing) | [`load_mlb_catcher_framing`](https://billpetti.github.io/baseballr/reference/load_mlb_catcher_framing.html) |
| [`load_mlb_chadwick_register`](reference/additional/chadwick-baseball-bureau-register#load_mlb_chadwick_register) | [`chadwick_player_lu`](https://billpetti.github.io/baseballr/reference/chadwick_player_lu.html) |
| [`load_mlb_command_plus`](reference/loaders/other#load_mlb_command_plus) | [`load_mlb_command_plus`](https://billpetti.github.io/baseballr/reference/load_mlb_command_plus.html) |
| [`load_mlb_expected_hr`](reference/loaders/other#load_mlb_expected_hr) | [`load_mlb_expected_hr`](https://billpetti.github.io/baseballr/reference/load_mlb_expected_hr.html) |
| [`load_mlb_expected_stats`](reference/loaders/other#load_mlb_expected_stats) | [`load_mlb_expected_stats`](https://billpetti.github.io/baseballr/reference/load_mlb_expected_stats.html) |
| [`load_mlb_group_aliases`](reference/loaders/other#load_mlb_group_aliases) | [`load_mlb_group_aliases`](https://billpetti.github.io/baseballr/reference/load_mlb_group_aliases.html) |
| [`load_mlb_group_seasons`](reference/loaders/other#load_mlb_group_seasons) | [`load_mlb_group_seasons`](https://billpetti.github.io/baseballr/reference/load_mlb_group_seasons.html) |
| [`load_mlb_groups`](reference/loaders/other#load_mlb_groups) | [`load_mlb_groups`](https://billpetti.github.io/baseballr/reference/load_mlb_groups.html) |
| [`load_mlb_leverage_index`](reference/loaders/other#load_mlb_leverage_index) | [`load_mlb_leverage_index`](https://billpetti.github.io/baseballr/reference/load_mlb_leverage_index.html) |
| [`load_mlb_oaa`](reference/loaders/other#load_mlb_oaa) | [`load_mlb_oaa`](https://billpetti.github.io/baseballr/reference/load_mlb_oaa.html) |
| [`load_mlb_oaa_direction`](reference/loaders/other#load_mlb_oaa_direction) | [`load_mlb_oaa_direction`](https://billpetti.github.io/baseballr/reference/load_mlb_oaa_direction.html) |
| [`load_mlb_park_dimensions`](reference/loaders/other#load_mlb_park_dimensions) | [`load_mlb_park_dimensions`](https://billpetti.github.io/baseballr/reference/load_mlb_park_dimensions.html) |
| [`load_mlb_pbp`](reference/loaders/other#load_mlb_pbp) | [`load_mlb_pbp`](https://billpetti.github.io/baseballr/reference/load_mlb_pbp.html) |
| [`load_mlb_pitches`](reference/loaders/other#load_mlb_pitches) | [`load_mlb_pitches`](https://billpetti.github.io/baseballr/reference/load_mlb_pitches.html) |
| [`load_mlb_re24_matrix`](reference/loaders/other#load_mlb_re24_matrix) | [`load_mlb_re24_matrix`](https://billpetti.github.io/baseballr/reference/load_mlb_re24_matrix.html) |
| [`load_mlb_runners`](reference/loaders/other#load_mlb_runners) | [`load_mlb_runners`](https://billpetti.github.io/baseballr/reference/load_mlb_runners.html) |
| [`load_mlb_schedule`](reference/loaders/other#load_mlb_schedule) | [`load_mlb_schedule`](https://billpetti.github.io/baseballr/reference/load_mlb_schedule.html) |
| [`load_mlb_statcast`](reference/loaders/other#load_mlb_statcast) | [`load_mlb_statcast`](https://billpetti.github.io/baseballr/reference/load_mlb_statcast.html) |
| [`load_mlb_stuff_plus`](reference/loaders/other#load_mlb_stuff_plus) | [`load_mlb_stuff_plus`](https://billpetti.github.io/baseballr/reference/load_mlb_stuff_plus.html) |
| [`load_mlb_team_aliases`](reference/loaders/other#load_mlb_team_aliases) | [`load_mlb_team_aliases`](https://billpetti.github.io/baseballr/reference/load_mlb_team_aliases.html) |
| [`load_mlb_team_group_seasons`](reference/loaders/other#load_mlb_team_group_seasons) | [`load_mlb_team_group_seasons`](https://billpetti.github.io/baseballr/reference/load_mlb_team_group_seasons.html) |
| [`load_mlb_we_table`](reference/loaders/other#load_mlb_we_table) | [`load_mlb_we_table`](https://billpetti.github.io/baseballr/reference/load_mlb_we_table.html) |
| [`load_mlb_wpa`](reference/loaders/other#load_mlb_wpa) | [`load_mlb_wpa`](https://billpetti.github.io/baseballr/reference/load_mlb_wpa.html) |
| [`load_mlb_xera`](reference/loaders/other#load_mlb_xera) | [`load_mlb_xera`](https://billpetti.github.io/baseballr/reference/load_mlb_xera.html) |
| [`load_ncaa_baseball_games`](reference/loaders/ncaa#load_ncaa_baseball_games) | [`load_ncaa_baseball_games`](https://billpetti.github.io/baseballr/reference/load_ncaa_baseball_games.html) |
| [`load_ncaa_baseball_group_aliases`](reference/loaders/ncaa#load_ncaa_baseball_group_aliases) | [`load_ncaa_baseball_group_aliases`](https://billpetti.github.io/baseballr/reference/load_ncaa_baseball_group_aliases.html) |
| [`load_ncaa_baseball_group_seasons`](reference/loaders/ncaa#load_ncaa_baseball_group_seasons) | [`load_ncaa_baseball_group_seasons`](https://billpetti.github.io/baseballr/reference/load_ncaa_baseball_group_seasons.html) |
| [`load_ncaa_baseball_groups`](reference/loaders/ncaa#load_ncaa_baseball_groups) | [`load_ncaa_baseball_groups`](https://billpetti.github.io/baseballr/reference/load_ncaa_baseball_groups.html) |
| [`load_ncaa_baseball_linescore`](reference/loaders/ncaa#load_ncaa_baseball_linescore) | [`load_ncaa_baseball_linescore`](https://billpetti.github.io/baseballr/reference/load_ncaa_baseball_linescore.html) |
| [`load_ncaa_baseball_pbp`](reference/loaders/ncaa#load_ncaa_baseball_pbp) | [`load_ncaa_baseball_pbp`](https://billpetti.github.io/baseballr/reference/load_ncaa_baseball_pbp.html) |
| [`load_ncaa_baseball_player_stats`](reference/loaders/ncaa#load_ncaa_baseball_player_stats) | [`load_ncaa_baseball_player_stats`](https://billpetti.github.io/baseballr/reference/load_ncaa_baseball_player_stats.html) |
| [`load_ncaa_baseball_rosters`](reference/loaders/ncaa#load_ncaa_baseball_rosters) | [`load_ncaa_baseball_rosters`](https://billpetti.github.io/baseballr/reference/load_ncaa_baseball_rosters.html) |
| [`load_ncaa_baseball_schedule`](reference/loaders/ncaa#load_ncaa_baseball_schedule) | [`load_ncaa_baseball_schedule`](https://billpetti.github.io/baseballr/reference/load_ncaa_baseball_schedule.html) |
| [`load_ncaa_baseball_situational_stats`](reference/loaders/ncaa#load_ncaa_baseball_situational_stats) | [`load_ncaa_baseball_situational_stats`](https://billpetti.github.io/baseballr/reference/load_ncaa_baseball_situational_stats.html) |
| [`load_ncaa_baseball_team_group_seasons`](reference/loaders/ncaa#load_ncaa_baseball_team_group_seasons) | [`load_ncaa_baseball_team_group_seasons`](https://billpetti.github.io/baseballr/reference/load_ncaa_baseball_team_group_seasons.html) |
| [`load_ncaa_baseball_team_stats`](reference/loaders/ncaa#load_ncaa_baseball_team_stats) | [`load_ncaa_baseball_team_stats`](https://billpetti.github.io/baseballr/reference/load_ncaa_baseball_team_stats.html) |
| [`load_ncaa_baseball_teams`](reference/loaders/ncaa#load_ncaa_baseball_teams) | [`load_ncaa_baseball_teams`](https://billpetti.github.io/baseballr/reference/load_ncaa_baseball_teams.html) |
| [`mlb_all_star_ballot`](reference/mlb_api/all#mlb_all_star_ballot) | [`mlb_all_star_ballots`](https://billpetti.github.io/baseballr/reference/mlb_all_star_ballots.html) |
| [`mlb_all_star_final_vote`](reference/mlb_api/all#mlb_all_star_final_vote) | [`mlb_all_star_final_vote`](https://billpetti.github.io/baseballr/reference/mlb_all_star_final_vote.html) |
| [`mlb_all_star_write_ins`](reference/mlb_api/all#mlb_all_star_write_ins) | [`mlb_all_star_write_ins`](https://billpetti.github.io/baseballr/reference/mlb_all_star_write_ins.html) |
| [`mlb_attendance`](reference/additional/mlb-stats-api#mlb_attendance) | [`mlb_attendance`](https://billpetti.github.io/baseballr/reference/mlb_attendance.html) |
| [`mlb_award_recipients`](reference/mlb_api/other-2#mlb_award_recipients) | [`mlb_awards_recipient`](https://billpetti.github.io/baseballr/reference/mlb_awards_recipient.html) |
| [`mlb_awards`](reference/mlb_api/other-2#mlb_awards) | [`mlb_awards`](https://billpetti.github.io/baseballr/reference/mlb_awards.html) |
| [`mlb_batting_orders`](reference/additional/mlb-stats-api#mlb_batting_orders) | [`mlb_batting_orders`](https://billpetti.github.io/baseballr/reference/mlb_batting_orders.html) |
| [`mlb_conferences`](reference/mlb_api/other-2#mlb_conferences) | [`mlb_conferences`](https://billpetti.github.io/baseballr/reference/mlb_conferences.html) |
| [`mlb_datacasters`](reference/mlb_api/other-2#mlb_datacasters) | [`mlb_jobs_datacasters`](https://billpetti.github.io/baseballr/reference/mlb_jobs_datacasters.html) |
| [`mlb_divisions`](reference/additional/mlb-stats-api#mlb_divisions) | [`mlb_divisions`](https://billpetti.github.io/baseballr/reference/mlb_divisions.html) |
| [`mlb_draft`](reference/mlb_api/draft#mlb_draft) | [`mlb_draft`](https://billpetti.github.io/baseballr/reference/mlb_draft.html) |
| [`mlb_draft_latest`](reference/mlb_api/draft#mlb_draft_latest) | [`mlb_draft_latest`](https://billpetti.github.io/baseballr/reference/mlb_draft_latest.html) |
| [`mlb_draft_prospects`](reference/additional/mlb-stats-api#mlb_draft_prospects) | [`mlb_draft_prospects`](https://billpetti.github.io/baseballr/reference/mlb_draft_prospects.html) |
| [`mlb_free_agents`](reference/mlb_api/other-2#mlb_free_agents) | [`mlb_people_free_agents`](https://billpetti.github.io/baseballr/reference/mlb_people_free_agents.html) |
| [`mlb_game_changes`](reference/mlb_api/game#mlb_game_changes) | [`mlb_game_changes`](https://billpetti.github.io/baseballr/reference/mlb_game_changes.html) |
| [`mlb_game_content`](reference/mlb_api/game#mlb_game_content) | [`mlb_game_content`](https://billpetti.github.io/baseballr/reference/mlb_game_content.html) |
| [`mlb_game_context_metrics`](reference/mlb_api/game#mlb_game_context_metrics) | [`mlb_game_context_metrics`](https://billpetti.github.io/baseballr/reference/mlb_game_context_metrics.html) |
| [`mlb_game_info`](reference/additional/mlb-stats-api#mlb_game_info) | [`mlb_game_info`](https://billpetti.github.io/baseballr/reference/mlb_game_info.html) |
| [`mlb_game_pace`](reference/mlb_api/game#mlb_game_pace) | [`mlb_game_pace`](https://billpetti.github.io/baseballr/reference/mlb_game_pace.html) |
| [`mlb_game_pks`](reference/additional/mlb-stats-api#mlb_game_pks) | [`mlb_game_pks`](https://billpetti.github.io/baseballr/reference/mlb_game_pks.html) |
| [`mlb_game_story`](reference/additional/analytics#mlb_game_story) | [`mlb_game_story`](https://billpetti.github.io/baseballr/reference/mlb_game_story.html) |
| [`mlb_game_timestamps`](reference/mlb_api/game#mlb_game_timestamps) | [`mlb_game_timecodes`](https://billpetti.github.io/baseballr/reference/mlb_game_timecodes.html) |
| [`mlb_high_low`](reference/mlb_api/other-2#mlb_high_low) | [`mlb_high_low_stats`](https://billpetti.github.io/baseballr/reference/mlb_high_low_stats.html) |
| [`mlb_home_run_derby`](reference/mlb_api/home#mlb_home_run_derby) | [`mlb_homerun_derby`](https://billpetti.github.io/baseballr/reference/mlb_homerun_derby.html) |
| [`mlb_home_run_derby_bracket`](reference/mlb_api/home#mlb_home_run_derby_bracket) | [`mlb_homerun_derby_bracket`](https://billpetti.github.io/baseballr/reference/mlb_homerun_derby_bracket.html) |
| [`mlb_home_run_derby_pool`](reference/mlb_api/home#mlb_home_run_derby_pool) | [`mlb_homerun_derby_players`](https://billpetti.github.io/baseballr/reference/mlb_homerun_derby_players.html) |
| [`mlb_jobs`](reference/mlb_api/other-2#mlb_jobs) | [`mlb_jobs`](https://billpetti.github.io/baseballr/reference/mlb_jobs.html) |
| [`mlb_leagues`](reference/mlb_api/other-2#mlb_leagues) | [`mlb_league`](https://billpetti.github.io/baseballr/reference/mlb_league.html) |
| [`mlb_linescore`](reference/mlb_api/other#mlb_linescore) | [`mlb_game_linescore`](https://billpetti.github.io/baseballr/reference/mlb_game_linescore.html) |
| [`mlb_official_scorers`](reference/mlb_api/other-2#mlb_official_scorers) | [`mlb_jobs_official_scorers`](https://billpetti.github.io/baseballr/reference/mlb_jobs_official_scorers.html) |
| [`mlb_pbp`](reference/mlb_api/other#mlb_pbp) | [`mlb_pbp`](https://billpetti.github.io/baseballr/reference/mlb_pbp.html) |
| [`mlb_pbp_diff`](reference/additional/mlb-stats-api#mlb_pbp_diff) | [`mlb_pbp_diff`](https://billpetti.github.io/baseballr/reference/mlb_pbp_diff.html) |
| [`mlb_people`](reference/mlb_api/other#mlb_people) | [`mlb_people`](https://billpetti.github.io/baseballr/reference/mlb_people.html) |
| [`mlb_person_game_stats`](reference/mlb_api/other#mlb_person_game_stats) | [`mlb_player_game_stats`](https://billpetti.github.io/baseballr/reference/mlb_player_game_stats.html) |
| [`mlb_probables`](reference/additional/mlb-stats-api#mlb_probables) | [`mlb_probables`](https://billpetti.github.io/baseballr/reference/mlb_probables.html) |
| [`mlb_schedule`](reference/additional/mlb-stats-api#mlb_schedule) | [`mlb_schedule`](https://billpetti.github.io/baseballr/reference/mlb_schedule.html) |
| [`mlb_schedule_postseason`](reference/mlb_api/schedule#mlb_schedule_postseason) | [`mlb_schedule_postseason`](https://billpetti.github.io/baseballr/reference/mlb_schedule_postseason.html) |
| [`mlb_schedule_postseason_series`](reference/mlb_api/schedule#mlb_schedule_postseason_series) | [`mlb_schedule_postseason_series`](https://billpetti.github.io/baseballr/reference/mlb_schedule_postseason_series.html) |
| [`mlb_schedule_tied`](reference/mlb_api/schedule#mlb_schedule_tied) | [`mlb_schedule_games_tied`](https://billpetti.github.io/baseballr/reference/mlb_schedule_games_tied.html) |
| [`mlb_seasons`](reference/additional/mlb-stats-api#mlb_seasons) | [`mlb_seasons`](https://billpetti.github.io/baseballr/reference/mlb_seasons.html) |
| [`mlb_seasons_all`](reference/mlb_api/other-2#mlb_seasons_all) | [`mlb_seasons_all`](https://billpetti.github.io/baseballr/reference/mlb_seasons_all.html) |
| [`mlb_sport`](reference/mlb_api/other-2#mlb_sport) | [`mlb_sports_info`](https://billpetti.github.io/baseballr/reference/mlb_sports_info.html) |
| [`mlb_sport_players`](reference/mlb_api/other-2#mlb_sport_players) | [`mlb_sports_players`](https://billpetti.github.io/baseballr/reference/mlb_sports_players.html) |
| [`mlb_sports`](reference/mlb_api/other-2#mlb_sports) | [`mlb_sports`](https://billpetti.github.io/baseballr/reference/mlb_sports.html) |
| [`mlb_standings`](reference/additional/mlb-stats-api#mlb_standings) | [`mlb_standings`](https://billpetti.github.io/baseballr/reference/mlb_standings.html) |
| [`mlb_statcast_leaderboard_arm_strength`](reference/mlb_statcast/leaderboard#mlb_statcast_leaderboard_arm_strength) | [`statcast_leaderboards`](https://billpetti.github.io/baseballr/reference/statcast_leaderboards.html) |
| [`mlb_statcast_leaderboard_catch_probability`](reference/mlb_statcast/leaderboard#mlb_statcast_leaderboard_catch_probability) | [`statcast_leaderboards`](https://billpetti.github.io/baseballr/reference/statcast_leaderboards.html) |
| [`mlb_statcast_leaderboard_exit_velocity_barrels`](reference/mlb_statcast/leaderboard#mlb_statcast_leaderboard_exit_velocity_barrels) | [`statcast_leaderboards`](https://billpetti.github.io/baseballr/reference/statcast_leaderboards.html) |
| [`mlb_statcast_leaderboard_expected_stats`](reference/mlb_statcast/leaderboard#mlb_statcast_leaderboard_expected_stats) | [`statcast_leaderboards`](https://billpetti.github.io/baseballr/reference/statcast_leaderboards.html) |
| [`mlb_statcast_leaderboard_outfield_directional_oaa`](reference/mlb_statcast/leaderboard#mlb_statcast_leaderboard_outfield_directional_oaa) | [`statcast_leaderboards`](https://billpetti.github.io/baseballr/reference/statcast_leaderboards.html) |
| [`mlb_statcast_leaderboard_outs_above_average`](reference/mlb_statcast/leaderboard#mlb_statcast_leaderboard_outs_above_average) | [`statcast_leaderboards`](https://billpetti.github.io/baseballr/reference/statcast_leaderboards.html) |
| [`mlb_statcast_leaderboard_pitch_arsenals`](reference/mlb_statcast/leaderboard#mlb_statcast_leaderboard_pitch_arsenals) | [`statcast_leaderboards`](https://billpetti.github.io/baseballr/reference/statcast_leaderboards.html) |
| [`mlb_statcast_leaderboard_poptime`](reference/mlb_statcast/leaderboard#mlb_statcast_leaderboard_poptime) | [`statcast_leaderboards`](https://billpetti.github.io/baseballr/reference/statcast_leaderboards.html) |
| [`mlb_statcast_leaderboard_running_splits`](reference/mlb_statcast/leaderboard#mlb_statcast_leaderboard_running_splits) | [`statcast_leaderboards`](https://billpetti.github.io/baseballr/reference/statcast_leaderboards.html) |
| [`mlb_statcast_leaderboard_sprint_speed`](reference/mlb_statcast/leaderboard#mlb_statcast_leaderboard_sprint_speed) | [`statcast_leaderboards`](https://billpetti.github.io/baseballr/reference/statcast_leaderboards.html) |
| [`mlb_statcast_search`](reference/additional/baseball-savant-statcast#mlb_statcast_search) | [`statcast_search`](https://billpetti.github.io/baseballr/reference/statcast_search.html) |
| [`mlb_statcast_search_minors`](reference/additional/baseball-savant-statcast#mlb_statcast_search_minors) | [`statcast_search_minors`](https://billpetti.github.io/baseballr/reference/statcast_search_minors.html) |
| [`mlb_statcast_search_wbc`](reference/additional/baseball-savant-statcast#mlb_statcast_search_wbc) | [`statcast_search_wbc`](https://billpetti.github.io/baseballr/reference/statcast_search_wbc.html) |
| [`mlb_stats`](reference/additional/mlb-stats-api#mlb_stats) | [`mlb_stats`](https://billpetti.github.io/baseballr/reference/mlb_stats.html) |
| [`mlb_stats_leaders`](reference/additional/mlb-stats-api#mlb_stats_leaders) | [`mlb_stats_leaders`](https://billpetti.github.io/baseballr/reference/mlb_stats_leaders.html) |
| [`mlb_team`](reference/mlb_api/team#mlb_team) | [`mlb_team_info`](https://billpetti.github.io/baseballr/reference/mlb_team_info.html) |
| [`mlb_team_affiliates`](reference/mlb_api/team#mlb_team_affiliates) | [`mlb_team_affiliates`](https://billpetti.github.io/baseballr/reference/mlb_team_affiliates.html) |
| [`mlb_team_alumni`](reference/mlb_api/team#mlb_team_alumni) | [`mlb_team_alumni`](https://billpetti.github.io/baseballr/reference/mlb_team_alumni.html) |
| [`mlb_team_coaches`](reference/mlb_api/team#mlb_team_coaches) | [`mlb_team_coaches`](https://billpetti.github.io/baseballr/reference/mlb_team_coaches.html) |
| [`mlb_team_leaders`](reference/additional/mlb-stats-api#mlb_team_leaders) | [`mlb_team_leaders`](https://billpetti.github.io/baseballr/reference/mlb_team_leaders.html) |
| [`mlb_team_personnel`](reference/mlb_api/team#mlb_team_personnel) | [`mlb_team_personnel`](https://billpetti.github.io/baseballr/reference/mlb_team_personnel.html) |
| [`mlb_team_roster`](reference/mlb_api/team#mlb_team_roster) | [`mlb_rosters`](https://billpetti.github.io/baseballr/reference/mlb_rosters.html) |
| [`mlb_team_roster_type`](reference/mlb_api/team#mlb_team_roster_type) | [`mlb_rosters`](https://billpetti.github.io/baseballr/reference/mlb_rosters.html) |
| [`mlb_team_stats`](reference/additional/mlb-stats-api#mlb_team_stats) | [`mlb_team_stats`](https://billpetti.github.io/baseballr/reference/mlb_team_stats.html) |
| [`mlb_teams`](reference/additional/mlb-stats-api#mlb_teams) | [`mlb_teams`](https://billpetti.github.io/baseballr/reference/mlb_teams.html) |
| [`mlb_teams_history`](reference/mlb_api/team#mlb_teams_history) | [`mlb_team_history`](https://billpetti.github.io/baseballr/reference/mlb_team_history.html) |
| [`mlb_teams_stats`](reference/mlb_api/team#mlb_teams_stats) | [`mlb_teams_stats`](https://billpetti.github.io/baseballr/reference/mlb_teams_stats.html) |
| [`mlb_teams_stats_leaders`](reference/mlb_api/team#mlb_teams_stats_leaders) | [`mlb_teams_stats_leaders`](https://billpetti.github.io/baseballr/reference/mlb_teams_stats_leaders.html) |
| [`mlb_umpires`](reference/mlb_api/other-2#mlb_umpires) | [`mlb_jobs_umpires`](https://billpetti.github.io/baseballr/reference/mlb_jobs_umpires.html) |
| [`mlb_venues`](reference/mlb_api/other-2#mlb_venues) | [`mlb_venues`](https://billpetti.github.io/baseballr/reference/mlb_venues.html) |
| [`mlb_win_probability`](reference/mlb_api/other#mlb_win_probability) | [`mlb_game_wp`](https://billpetti.github.io/baseballr/reference/mlb_game_wp.html) |
| [`most_recent_mlb_season`](reference/additional/dates-and-seasons#most_recent_mlb_season) | [`most_recent_mlb_season`](https://billpetti.github.io/baseballr/reference/most_recent_mlb_season.html) |
