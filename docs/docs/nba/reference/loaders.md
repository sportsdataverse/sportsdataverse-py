---
title: NBA dataset loaders
sidebar_label: Loaders
description: "NBA dataset loaders in sdv-py: the load_* functions that read the SportsDataverse release assets."
sidebar_position: 1
toc_max_heading_level: 2
---
# NBA dataset loaders

Pipeline: scrape / raw → enrich → release asset → `load_*()`

## Automation status

| Dataset | Release tag | Pipeline |
|---|---|---|
| `load_nba_pbp` | [espn_nba_pbp](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_pbp) | — |
| `load_nba_percentiles` | [espn_nba_percentiles](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_percentiles) | — |
| `load_nba_player_boxscore` | [espn_nba_player_boxscores](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_player_boxscores) | — |
| `load_nba_schedule` | [espn_nba_schedules](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_schedules) | — |
| `load_nba_team_boxscore` | [espn_nba_team_boxscores](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_team_boxscores) | — |
| `load_nba_game_rosters` | [espn_nba_game_rosters](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_game_rosters) | — |
| `load_nba_officials` | [espn_nba_officials](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_officials) | — |
| `load_nba_shots` | [espn_nba_shots](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_shots) | — |
| `load_nba_standings` | [espn_nba_standings](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_standings) | — |
| `load_nba_player_season_stats` | [espn_nba_player_season_stats](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_player_season_stats) | — |
| `load_nba_team_season_stats` | [espn_nba_team_season_stats](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_team_season_stats) | — |
| `load_nba_draft` | [espn_nba_draft](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_draft) | — |
| `load_nba_rosters` | [espn_nba_rosters](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_rosters) | — |
| `load_nba_depth_charts` | [espn_nba_depthcharts](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_depthcharts) | — |
| `load_nba_stats_schedules` | [nba_stats_schedules](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_schedules) | — |
| `load_nba_stats_coaches` | [nba_stats_coaches](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_coaches) | — |
| `load_nba_stats_draft` | [nba_stats_draft](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_draft) | — |
| `load_nba_stats_game_rosters` | [nba_stats_game_rosters](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_game_rosters) | — |
| `load_nba_stats_lineups` | [nba_stats_lineups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_lineups) | — |
| `load_nba_stats_lineups_v3` | [nba_stats_game_lineups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_game_lineups) | — |
| `load_nba_stats_metric_curves` | [nba_stats_metric_curves](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_metric_curves) | — |
| `load_nba_stats_officials` | [nba_stats_officials](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_officials) | — |
| `load_nba_stats_pbp` | [nba_stats_pbp](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_pbp) | — |
| `load_nba_stats_possessions` | [nba_stats_possessions](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_possessions) | — |
| `load_nba_stats_game_lineups` | [nba_stats_game_lineups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_game_lineups) | — |
| `load_nba_stats_game_matchups` | [nba_stats_game_matchups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_game_matchups) | — |
| `load_nba_stats_injury_report` | [nba_stats_injury_report](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_injury_report) | — |
| `load_nba_stats_pbp_v3` | [nba_stats_pbp](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_pbp) | — |
| `load_nba_stats_player_boxscores` | [nba_stats_player_boxscores](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_player_boxscores) | — |
| `load_nba_stats_player_game_logs` | [nba_stats_player_game_logs](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_player_game_logs) | — |
| `load_nba_stats_team_game_logs` | [nba_stats_team_game_logs](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_team_game_logs) | — |
| `load_nba_stats_player_season_stats` | [nba_stats_player_season_stats](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_player_season_stats) | — |
| `load_nba_stats_possessions_v3` | [nba_stats_possessions](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_possessions) | — |
| `load_nba_stats_rolling_windows` | [nba_stats_rolling_windows](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_rolling_windows) | — |
| `load_nba_stats_rosters` | [nba_stats_rosters](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_rosters) | — |
| `load_nba_stats_shots` | [nba_stats_shots](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_shots) | — |
| `load_nba_stats_standings` | [nba_stats_standings](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_standings) | — |
| `load_nba_stats_team_boxscores` | [nba_stats_team_boxscores](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_team_boxscores) | — |
| `load_nba_stats_team_season_stats` | [nba_stats_team_season_stats](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_team_season_stats) | — |
| `load_nba_player_crosswalk` | [nba_crosswalk](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_crosswalk) | — |
| `load_nba_schedule_crosswalk` | [nba_crosswalk](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_crosswalk) | — |
| `load_nba_team_crosswalk` | [nba_crosswalk](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_crosswalk) | — |
| `load_nba_player_core` | [espn_nba_player_core](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_player_core) | — |
| `load_nba_player_impact` | [nba_player_impact](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_player_impact) | — |
| `load_nba_best_stretches` | [nba_best_stretches](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_best_stretches) | — |
| `load_nba_players_from_college` | [nba_college_to_pro](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_college_to_pro) | — |
| `load_nba_college_seasons` | [nba_college_to_pro](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_college_to_pro) | — |
| `load_nba_current_impact` | [nba_current_impact](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_current_impact) | — |
| `load_nba_shot_value` | [nba_shot_value](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_shot_value) | — |
| `load_nba_shot_xfg` | [nba_shot_value](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_shot_value) | — |
| `load_nba_team_power_index` | [espn_nba_team_power_index](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_team_power_index) | — |
| `load_nba_tracking_value` | [nba_tracking_value](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_tracking_value) | — |
| `load_nba_playtype` | [nba_playtype](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_playtype) | — |
| `load_nba_play_context_team` | [nba_play_context](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_play_context) | — |
| `load_nba_play_context_lineup` | [nba_play_context](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_play_context) | — |
| `load_nba_play_context_player` | [nba_play_context](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_play_context) | — |
| `load_nba_play_context_shots` | [nba_play_context](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_play_context) | — |
| `load_nba_groups` | [nba_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_groups) | — |
| `load_nba_group_seasons` | [nba_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_groups) | — |
| `load_nba_group_aliases` | [nba_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_groups) | — |
| `load_nba_team_group_seasons` | [nba_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_groups) | — |
| `load_nba_team_aliases` | [nba_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_groups) | — |
| `load_nba_player_aliases` | [nba_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_groups) | — |
| `load_nba_stats_dunk_scores` | [nba_stats_dunk_scores](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_dunk_scores) | — |
| `load_nba_stats_game_report_moments` | [nba_stats_game_report_moments](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_game_report_moments) | — |
| `load_nba_stats_game_report_shots` | [nba_stats_game_report_shots](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_game_report_shots) | — |
| `load_nba_stats_game_report_spotlights` | [nba_stats_game_report_spotlights](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_game_report_spotlights) | — |
| `load_nba_stats_handle_scores` | [nba_stats_handle_scores](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_handle_scores) | — |
| `load_nba_stats_shot_quality` | [nba_stats_shot_quality](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_shot_quality) | — |
| `load_nba_stats_team_strength` | [nba_stats_team_strength](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_team_strength) | — |
| `load_nba_stats_zone_defense` | [nba_stats_zone_defense](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_zone_defense) | — |
| `load_nba_odds` | [yahoo_nba_odds](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/yahoo_nba_odds) | — |
| `load_nba_stats_gravity` | [nba_stats_gravity](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_gravity) | — |
| `load_nba_stats_leverage` | [nba_stats_leverage](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_leverage) | — |
| `load_nba_official_seasons` | [espn_nba_official_seasons](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_official_seasons) | — |
| `load_nba_game_team_splits` | [espn_nba_game_team_splits](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_game_team_splits) | — |
| `load_nba_game_player_splits` | [espn_nba_game_player_splits](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_game_player_splits) | — |
| `load_nba_shot_lineups` | [nba_shot_lineups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_shot_lineups) | — |
| `load_nba_coaches` | [espn_nba_coaches](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_coaches) | — |
| `load_nba_futures` | [espn_nba_futures](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_futures) | — |
| `load_nba_event_odds` | [espn_nba_event_odds](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_event_odds) | — |
| `load_nba_injuries` | [espn_nba_injuries](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_injuries) | — |
| `load_nba_transactions` | [espn_nba_transactions](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_transactions) | — |
| `load_nba_stats_game_rotations` | [nba_stats_game_rotations](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_game_rotations) | — |
| `load_nba_stats_game_hustle` | [nba_stats_game_hustle](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_game_hustle) | — |
| `load_nba_stats_l2m` | [nba_stats_l2m](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_l2m) | — |
| `load_nba_stats_referee_assignments` | [nba_stats_referee_assignments](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_referee_assignments) | — |
| `load_nba_timeout_habits_team` | [nba_timeout_habits](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_timeout_habits) | — |
| `load_nba_timeout_habits_coach` | [nba_timeout_habits](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_timeout_habits) | — |
| `load_nba_game_stints` | [nba_game_stints](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_game_stints) | — |
| `load_nba_game_units` | [nba_game_units](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_game_units) | — |
| `load_nba_game_on_off` | [nba_game_on_off](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_game_on_off) | — |
| `load_nba_stats_transactions` | [nba_stats_transactions](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_transactions) | — |

## Game

| Function | Summary |
|---|---|
| [load_nba_game_rosters](loaders/game.md#load_nba_game_rosters) | Release: espn_nba_game_rosters · asset … |
| [load_nba_game_team_splits](loaders/game.md#load_nba_game_team_splits) | Release: espn_nba_game_team_splits · asset … |
| [load_nba_game_player_splits](loaders/game.md#load_nba_game_player_splits) | Release: espn_nba_game_player_splits · asset … |
| [load_nba_game_stints](loaders/game.md#load_nba_game_stints) | Release: nba_game_stints · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_game_stints/nba_game_stints_{season}.parquet` |
| [load_nba_game_units](loaders/game.md#load_nba_game_units) | Release: nba_game_units · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_game_units/nba_game_units_{season}.parquet` |
| [load_nba_game_on_off](loaders/game.md#load_nba_game_on_off) | Release: nba_game_on_off · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_game_on_off/nba_game_on_off_{season}.parquet` |

## Play

| Function | Summary |
|---|---|
| [load_nba_play_context_team](loaders/play.md#load_nba_play_context_team) | Release: nba_play_context · asset … |
| [load_nba_play_context_lineup](loaders/play.md#load_nba_play_context_lineup) | Release: nba_play_context · asset … |
| [load_nba_play_context_player](loaders/play.md#load_nba_play_context_player) | Release: nba_play_context · asset … |
| [load_nba_play_context_shots](loaders/play.md#load_nba_play_context_shots) | Release: nba_play_context · asset … |

## Player

| Function | Summary |
|---|---|
| [load_nba_player_boxscore](loaders/player.md#load_nba_player_boxscore) | Release: espn_nba_player_boxscores · asset … |
| [load_nba_player_season_stats](loaders/player.md#load_nba_player_season_stats) | Release: espn_nba_player_season_stats · asset … |
| [load_nba_player_crosswalk](loaders/player.md#load_nba_player_crosswalk) | Release: nba_crosswalk · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_crosswalk/nba_player_crosswalk_{season}.parquet` … |
| [load_nba_player_core](loaders/player.md#load_nba_player_core) | Release: espn_nba_player_core · asset … |
| [load_nba_player_impact](loaders/player.md#load_nba_player_impact) | Release: nba_player_impact · asset … |
| [load_nba_players_from_college](loaders/player.md#load_nba_players_from_college) | Release: nba_college_to_pro · asset … |
| [load_nba_player_aliases](loaders/player.md#load_nba_player_aliases) | Release: nba_groups · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_groups/nba_player_aliases.parquet` |

## Schedule

| Function | Summary |
|---|---|
| [load_nba_schedule](loaders/schedule.md#load_nba_schedule) | Release: espn_nba_schedules · asset … |
| [load_nba_schedule_crosswalk](loaders/schedule.md#load_nba_schedule_crosswalk) | Release: nba_crosswalk · asset … |

## Shot

| Function | Summary |
|---|---|
| [load_nba_shots](loaders/shot.md#load_nba_shots) | Release: espn_nba_shots · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nba_shots/shots_{season}.parquet` · dataset page |
| [load_nba_shot_value](loaders/shot.md#load_nba_shot_value) | Release: nba_shot_value · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_shot_value/nba_shot_value_{season}.parquet` |
| [load_nba_shot_xfg](loaders/shot.md#load_nba_shot_xfg) | Release: nba_shot_value · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_shot_value/nba_shot_xfg_{season}.parquet` |
| [load_nba_shot_lineups](loaders/shot.md#load_nba_shot_lineups) | Release: nba_shot_lineups · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_shot_lineups/shot_lineups_{season}.parquet` |

## Stats

| Function | Summary |
|---|---|
| [load_nba_stats_schedules](loaders/stats.md#load_nba_stats_schedules) | Release: nba_stats_schedules · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_schedules/nba_schedule_{season + …` |
| [load_nba_stats_coaches](loaders/stats.md#load_nba_stats_coaches) | Release: nba_stats_coaches · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_coaches/coaches_{season + 1}.parquet` |
| [load_nba_stats_draft](loaders/stats.md#load_nba_stats_draft) | Release: nba_stats_draft · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_draft/draft_{season + 1}.parquet` |
| [load_nba_stats_game_rosters](loaders/stats.md#load_nba_stats_game_rosters) | Release: nba_stats_game_rosters · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_game_rosters/game_rosters_{season …` |
| [load_nba_stats_lineups](loaders/stats.md#load_nba_stats_lineups) | Release: nba_stats_lineups · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_lineups/lineups_{season + 1}.parquet` |
| [load_nba_stats_lineups_v3](loaders/stats.md#load_nba_stats_lineups_v3) | Release: nba_stats_game_lineups · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_game_lineups/nba_lineups_{season + …` |
| [load_nba_stats_metric_curves](loaders/stats.md#load_nba_stats_metric_curves) | Release: nba_stats_metric_curves · asset … |
| [load_nba_stats_officials](loaders/stats.md#load_nba_stats_officials) | Release: nba_stats_officials · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_officials/officials_{season + …` |
| [load_nba_stats_pbp](loaders/stats.md#load_nba_stats_pbp) | Release: nba_stats_pbp · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_pbp/nba_play_by_play_{season + 1}.parquet` |
| [load_nba_stats_possessions](loaders/stats.md#load_nba_stats_possessions) | Release: nba_stats_possessions · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_possessions/nba_possessions_{season …` |
| [load_nba_stats_game_lineups](loaders/stats.md#load_nba_stats_game_lineups) | Release: nba_stats_game_lineups · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_game_lineups/nba_lineups_{season + …` |
| [load_nba_stats_game_matchups](loaders/stats.md#load_nba_stats_game_matchups) | Release: nba_stats_game_matchups · asset … |
| [load_nba_stats_injury_report](loaders/stats.md#load_nba_stats_injury_report) | Release: nba_stats_injury_report · asset … |
| [load_nba_stats_pbp_v3](loaders/stats-2.md#load_nba_stats_pbp_v3) | Release: nba_stats_pbp · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_pbp/nba_play_by_play_{season + 1}.parquet` |
| [load_nba_stats_player_boxscores](loaders/stats-2.md#load_nba_stats_player_boxscores) | Release: nba_stats_player_boxscores · asset … |
| [load_nba_stats_player_game_logs](loaders/stats-2.md#load_nba_stats_player_game_logs) | Release: nba_stats_player_game_logs · asset … |
| [load_nba_stats_team_game_logs](loaders/stats-2.md#load_nba_stats_team_game_logs) | Release: nba_stats_team_game_logs · asset … |
| [load_nba_stats_player_season_stats](loaders/stats-2.md#load_nba_stats_player_season_stats) | Release: nba_stats_player_season_stats · asset … |
| [load_nba_stats_possessions_v3](loaders/stats-2.md#load_nba_stats_possessions_v3) | Release: nba_stats_possessions · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_possessions/nba_possessions_{season …` |
| [load_nba_stats_rolling_windows](loaders/stats-2.md#load_nba_stats_rolling_windows) | Release: nba_stats_rolling_windows · asset … |
| [load_nba_stats_rosters](loaders/stats-2.md#load_nba_stats_rosters) | Release: nba_stats_rosters · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_rosters/rosters_{season + 1}.parquet` |
| [load_nba_stats_shots](loaders/stats-2.md#load_nba_stats_shots) | Release: nba_stats_shots · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_shots/shots_{season + 1}.parquet` |
| [load_nba_stats_standings](loaders/stats-2.md#load_nba_stats_standings) | Release: nba_stats_standings · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_standings/standings_{season + …` |
| [load_nba_stats_team_boxscores](loaders/stats-3.md#load_nba_stats_team_boxscores) | Release: nba_stats_team_boxscores · asset … |
| [load_nba_stats_team_season_stats](loaders/stats-3.md#load_nba_stats_team_season_stats) | Release: nba_stats_team_season_stats · asset … |
| [load_nba_stats_dunk_scores](loaders/stats-3.md#load_nba_stats_dunk_scores) | Release: nba_stats_dunk_scores · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_dunk_scores/dunk_scores_{season + …` |
| [load_nba_stats_game_report_moments](loaders/stats-3.md#load_nba_stats_game_report_moments) | Release: nba_stats_game_report_moments · asset … |
| [load_nba_stats_game_report_shots](loaders/stats-3.md#load_nba_stats_game_report_shots) | Release: nba_stats_game_report_shots · asset … |
| [load_nba_stats_game_report_spotlights](loaders/stats-3.md#load_nba_stats_game_report_spotlights) | Release: nba_stats_game_report_spotlights · asset … |
| [load_nba_stats_handle_scores](loaders/stats-3.md#load_nba_stats_handle_scores) | Release: nba_stats_handle_scores · asset … |
| [load_nba_stats_shot_quality](loaders/stats-3.md#load_nba_stats_shot_quality) | Release: nba_stats_shot_quality · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_shot_quality/shot_quality_{season …` |
| [load_nba_stats_team_strength](loaders/stats-4.md#load_nba_stats_team_strength) | Release: nba_stats_team_strength · asset … |
| [load_nba_stats_zone_defense](loaders/stats-4.md#load_nba_stats_zone_defense) | Release: nba_stats_zone_defense · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_zone_defense/zone_defense_{season …` |
| [load_nba_stats_gravity](loaders/stats-4.md#load_nba_stats_gravity) | Release: nba_stats_gravity · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_gravity/gravity_{season + 1}.parquet` |
| [load_nba_stats_leverage](loaders/stats-4.md#load_nba_stats_leverage) | Release: nba_stats_leverage · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_leverage/leverage_{season + 1}.parquet` |
| [load_nba_stats_game_rotations](loaders/stats-4.md#load_nba_stats_game_rotations) | Release: nba_stats_game_rotations · asset … |
| [load_nba_stats_game_hustle](loaders/stats-4.md#load_nba_stats_game_hustle) | Release: nba_stats_game_hustle · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_game_hustle/game_hustle_{season + …` |
| [load_nba_stats_l2m](loaders/stats-4.md#load_nba_stats_l2m) | Release: nba_stats_l2m · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_l2m/l2m_{season + 1}.parquet` |
| [load_nba_stats_referee_assignments](loaders/stats-4.md#load_nba_stats_referee_assignments) | Release: nba_stats_referee_assignments · asset … |
| [load_nba_stats_transactions](loaders/stats-4.md#load_nba_stats_transactions) | Release: nba_stats_transactions · asset … |

## Team

| Function | Summary |
|---|---|
| [load_nba_team_boxscore](loaders/team.md#load_nba_team_boxscore) | Release: espn_nba_team_boxscores · asset … |
| [load_nba_team_season_stats](loaders/team.md#load_nba_team_season_stats) | Release: espn_nba_team_season_stats · asset … |
| [load_nba_team_crosswalk](loaders/team.md#load_nba_team_crosswalk) | Release: nba_crosswalk · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_crosswalk/nba_team_crosswalk_{season}.parquet` · … |
| [load_nba_team_power_index](loaders/team.md#load_nba_team_power_index) | Release: espn_nba_team_power_index · asset … |
| [load_nba_team_group_seasons](loaders/team.md#load_nba_team_group_seasons) | Release: nba_groups · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_groups/nba_team_group_seasons_{season}.parquet` |
| [load_nba_team_aliases](loaders/team.md#load_nba_team_aliases) | Release: nba_groups · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_groups/nba_team_aliases.parquet` |

## Other

| Function | Summary |
|---|---|
| [load_nba_pbp](loaders/other.md#load_nba_pbp) | Release: espn_nba_pbp · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nba_pbp/play_by_play_{season}.parquet` · dataset … |
| [load_nba_percentiles](loaders/other.md#load_nba_percentiles) | Release: espn_nba_percentiles · asset … |
| [load_nba_officials](loaders/other.md#load_nba_officials) | Release: espn_nba_officials · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nba_officials/officials_{season}.parquet` · … |
| [load_nba_standings](loaders/other.md#load_nba_standings) | Release: espn_nba_standings · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nba_standings/standings_{season}.parquet` · … |
| [load_nba_draft](loaders/other.md#load_nba_draft) | Release: espn_nba_draft · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nba_draft/draft_{season}.parquet` · dataset page |
| [load_nba_rosters](loaders/other.md#load_nba_rosters) | Release: espn_nba_rosters · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nba_rosters/rosters_{season}.parquet` · … |
| [load_nba_depth_charts](loaders/other.md#load_nba_depth_charts) | Release: espn_nba_depthcharts · asset … |
| [load_nba_best_stretches](loaders/other.md#load_nba_best_stretches) | Release: nba_best_stretches · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_best_stretches/nba_best_stretches.parquet` |
| [load_nba_college_seasons](loaders/other.md#load_nba_college_seasons) | Release: nba_college_to_pro · asset … |
| [load_nba_current_impact](loaders/other.md#load_nba_current_impact) | Release: nba_current_impact · asset … |
| [load_nba_tracking_value](loaders/other.md#load_nba_tracking_value) | Release: nba_tracking_value · asset … |
| [load_nba_playtype](loaders/other-2.md#load_nba_playtype) | Release: nba_playtype · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_playtype/nba_playtype_{season}.parquet` |
| [load_nba_groups](loaders/other-2.md#load_nba_groups) | Release: nba_groups · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_groups/nba_groups.parquet` |
| [load_nba_group_seasons](loaders/other-2.md#load_nba_group_seasons) | Release: nba_groups · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_groups/nba_group_seasons.parquet` |
| [load_nba_group_aliases](loaders/other-2.md#load_nba_group_aliases) | Release: nba_groups · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_groups/nba_group_aliases.parquet` |
| [load_nba_odds](loaders/other-2.md#load_nba_odds) | Release: yahoo_nba_odds · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/yahoo_nba_odds/odds_{season + 1}.parquet` |
| [load_nba_official_seasons](loaders/other-2.md#load_nba_official_seasons) | Release: espn_nba_official_seasons · asset … |
| [load_nba_coaches](loaders/other-2.md#load_nba_coaches) | Release: espn_nba_coaches · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nba_coaches/coaches_{season}.parquet` |
| [load_nba_futures](loaders/other-2.md#load_nba_futures) | Release: espn_nba_futures · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nba_futures/futures_{season}.parquet` |
| [load_nba_event_odds](loaders/other-2.md#load_nba_event_odds) | Release: espn_nba_event_odds · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nba_event_odds/event_odds_{season}.parquet` |
| [load_nba_injuries](loaders/other-2.md#load_nba_injuries) | Release: espn_nba_injuries · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nba_injuries/injuries_{season}.parquet` |
| [load_nba_transactions](loaders/other-2.md#load_nba_transactions) | Release: espn_nba_transactions · asset … |
| [load_nba_timeout_habits_team](loaders/other-2.md#load_nba_timeout_habits_team) | Release: nba_timeout_habits · asset … |
| [load_nba_timeout_habits_coach](loaders/other-2.md#load_nba_timeout_habits_coach) | Release: nba_timeout_habits · asset … |
