---
title: WNBA dataset loaders
sidebar_label: Loaders
description: "WNBA dataset loaders in sdv-py: the load_* functions that read the SportsDataverse release assets."
sidebar_position: 1
toc_max_heading_level: 2
---
# WNBA dataset loaders

Pipeline: scrape / raw → enrich → release asset → `load_*()`

## Automation status

| Dataset | Release tag | Pipeline |
|---|---|---|
| `load_wnba_pbp` | [espn_wnba_pbp](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_pbp) | — |
| `load_wnba_percentiles` | [espn_wnba_percentiles](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_percentiles) | — |
| `load_wnba_player_boxscore` | [espn_wnba_player_boxscores](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_player_boxscores) | — |
| `load_wnba_schedule` | [espn_wnba_schedules](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_schedules) | — |
| `load_wnba_team_boxscore` | [espn_wnba_team_boxscores](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_team_boxscores) | — |
| `load_wnba_draft` | [espn_wnba_draft](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_draft) | — |
| `load_wnba_game_rosters` | [espn_wnba_game_rosters](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_game_rosters) | — |
| `load_wnba_officials` | [espn_wnba_officials](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_officials) | — |
| `load_wnba_player_season_stats` | [espn_wnba_player_season_stats](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_player_season_stats) | — |
| `load_wnba_rosters` | [espn_wnba_rosters](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_rosters) | — |
| `load_wnba_shots` | [espn_wnba_shots](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_shots) | — |
| `load_wnba_standings` | [espn_wnba_standings](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_standings) | — |
| `load_wnba_team_season_stats` | [espn_wnba_team_season_stats](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_team_season_stats) | — |
| `load_wnba_player_crosswalk` | [wnba_crosswalk](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_crosswalk) | — |
| `load_wnba_schedule_crosswalk` | [wnba_crosswalk](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_crosswalk) | — |
| `load_wnba_team_power_index` | [espn_wnba_team_power_index](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_team_power_index) | — |
| `load_wnba_team_crosswalk` | [wnba_crosswalk](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_crosswalk) | — |
| `load_wnba_player_core` | [espn_wnba_player_core](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_player_core) | — |
| `load_wnba_player_impact` | [wnba_player_impact](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_player_impact) | — |
| `load_wnba_current_impact` | [wnba_current_impact](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_current_impact) | — |
| `load_wnba_shot_value_players` | [wnba_shot_value](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_shot_value) | — |
| `load_wnba_shot_value_teams` | [wnba_shot_value](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_shot_value) | — |
| `load_wnba_playtype_impact` | [wnba_playtype_impact](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_playtype_impact) | — |
| `load_wnba_stats_coaches` | [wnba_stats_coaches](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_coaches) | — |
| `load_wnba_stats_draft` | [wnba_stats_draft](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_draft) | — |
| `load_wnba_stats_game_rosters` | [wnba_stats_game_rosters](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_game_rosters) | — |
| `load_wnba_stats_metric_curves` | [wnba_stats_metric_curves](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_metric_curves) | — |
| `load_wnba_stats_officials` | [wnba_stats_officials](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_officials) | — |
| `load_wnba_stats_pbp` | [wnba_stats_pbp](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_pbp) | — |
| `load_wnba_stats_possessions` | [wnba_stats_possessions](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_possessions) | — |
| `load_wnba_stats_game_lineups` | [wnba_stats_game_lineups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_game_lineups) | — |
| `load_wnba_stats_player_boxscores` | [wnba_stats_player_boxscores](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_player_boxscores) | — |
| `load_wnba_stats_player_game_logs` | [wnba_stats_player_game_logs](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_player_game_logs) | — |
| `load_wnba_stats_rolling_windows` | [wnba_stats_rolling_windows](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_rolling_windows) | — |
| `load_wnba_stats_rosters` | [wnba_stats_rosters](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_rosters) | — |
| `load_wnba_stats_schedules` | [wnba_stats_schedules](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_schedules) | — |
| `load_wnba_stats_shots` | [wnba_stats_shots](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_shots) | — |
| `load_wnba_stats_team_boxscores` | [wnba_stats_team_boxscores](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_team_boxscores) | — |
| `load_wnba_groups` | [wnba_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_groups) | — |
| `load_wnba_group_seasons` | [wnba_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_groups) | — |
| `load_wnba_group_aliases` | [wnba_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_groups) | — |
| `load_wnba_team_group_seasons` | [wnba_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_groups) | — |
| `load_wnba_team_aliases` | [wnba_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_groups) | — |
| `load_wnba_player_aliases` | [wnba_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_groups) | — |
| `load_wnba_stats_shot_quality` | [wnba_stats_shot_quality](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_shot_quality) | — |
| `load_wnba_stats_team_strength` | [wnba_stats_team_strength](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_team_strength) | — |
| `load_wnba_stats_gravity` | [wnba_stats_gravity](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_gravity) | — |
| `load_wnba_official_seasons` | [espn_wnba_official_seasons](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_official_seasons) | — |
| `load_wnba_game_team_splits` | [espn_wnba_game_team_splits](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_game_team_splits) | — |
| `load_wnba_game_player_splits` | [espn_wnba_game_player_splits](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_game_player_splits) | — |
| `load_wnba_shot_lineups` | [wnba_shot_lineups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_shot_lineups) | — |
| `load_wnba_coaches` | [espn_wnba_coaches](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_coaches) | — |
| `load_wnba_futures` | [espn_wnba_futures](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_futures) | — |
| `load_wnba_injuries` | [espn_wnba_injuries](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_injuries) | — |
| `load_wnba_transactions` | [espn_wnba_transactions](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_transactions) | — |
| `load_wnba_game_stints` | [wnba_game_stints](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_game_stints) | — |
| `load_wnba_game_units` | [wnba_game_units](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_game_units) | — |
| `load_wnba_game_on_off` | [wnba_game_on_off](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_game_on_off) | — |
| `load_wnba_stats_transactions` | [wnba_stats_transactions](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_transactions) | — |
| `load_wnba_stats_referee_assignments` | [wnba_stats_referee_assignments](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_referee_assignments) | — |
| `load_wnba_stats_injury_report` | [wnba_stats_injury_report](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_injury_report) | — |

## Game

| Function | Summary |
|---|---|
| [load_wnba_game_rosters](loaders/game.md#load_wnba_game_rosters) | Release: espn_wnba_game_rosters · asset … |
| [load_wnba_game_team_splits](loaders/game.md#load_wnba_game_team_splits) | Release: espn_wnba_game_team_splits · asset … |
| [load_wnba_game_player_splits](loaders/game.md#load_wnba_game_player_splits) | Release: espn_wnba_game_player_splits · asset … |
| [load_wnba_game_stints](loaders/game.md#load_wnba_game_stints) | Release: wnba_game_stints · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_game_stints/wnba_game_stints_{season}.parquet` |
| [load_wnba_game_units](loaders/game.md#load_wnba_game_units) | Release: wnba_game_units · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_game_units/wnba_game_units_{season}.parquet` |
| [load_wnba_game_on_off](loaders/game.md#load_wnba_game_on_off) | Release: wnba_game_on_off · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_game_on_off/wnba_game_on_off_{season}.parquet` |

## Player

| Function | Summary |
|---|---|
| [load_wnba_player_boxscore](loaders/player.md#load_wnba_player_boxscore) | Release: espn_wnba_player_boxscores · asset … |
| [load_wnba_player_season_stats](loaders/player.md#load_wnba_player_season_stats) | Release: espn_wnba_player_season_stats · asset … |
| [load_wnba_player_crosswalk](loaders/player.md#load_wnba_player_crosswalk) | Release: wnba_crosswalk · asset … |
| [load_wnba_player_core](loaders/player.md#load_wnba_player_core) | Release: espn_wnba_player_core · asset … |
| [load_wnba_player_impact](loaders/player.md#load_wnba_player_impact) | Release: wnba_player_impact · asset … |
| [load_wnba_player_aliases](loaders/player.md#load_wnba_player_aliases) | Release: wnba_groups · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_groups/wnba_player_aliases.parquet` |

## Schedule

| Function | Summary |
|---|---|
| [load_wnba_schedule](loaders/schedule.md#load_wnba_schedule) | Release: espn_wnba_schedules · asset … |
| [load_wnba_schedule_crosswalk](loaders/schedule.md#load_wnba_schedule_crosswalk) | Release: wnba_crosswalk · asset … |

## Stats

| Function | Summary |
|---|---|
| [load_wnba_stats_coaches](loaders/stats.md#load_wnba_stats_coaches) | Release: wnba_stats_coaches · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_stats_coaches/coaches_{season}.parquet` |
| [load_wnba_stats_draft](loaders/stats.md#load_wnba_stats_draft) | Release: wnba_stats_draft · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_stats_draft/draft_{season}.parquet` |
| [load_wnba_stats_game_rosters](loaders/stats.md#load_wnba_stats_game_rosters) | Release: wnba_stats_game_rosters · asset … |
| [load_wnba_stats_metric_curves](loaders/stats.md#load_wnba_stats_metric_curves) | Release: wnba_stats_metric_curves · asset … |
| [load_wnba_stats_officials](loaders/stats.md#load_wnba_stats_officials) | Release: wnba_stats_officials · asset … |
| [load_wnba_stats_pbp](loaders/stats.md#load_wnba_stats_pbp) | Release: wnba_stats_pbp · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_stats_pbp/wnba_play_by_play_{season}.parquet` |
| [load_wnba_stats_possessions](loaders/stats.md#load_wnba_stats_possessions) | Release: wnba_stats_possessions · asset … |
| [load_wnba_stats_game_lineups](loaders/stats.md#load_wnba_stats_game_lineups) | Release: wnba_stats_game_lineups · asset … |
| [load_wnba_stats_player_boxscores](loaders/stats.md#load_wnba_stats_player_boxscores) | Release: wnba_stats_player_boxscores · asset … |
| [load_wnba_stats_player_game_logs](loaders/stats.md#load_wnba_stats_player_game_logs) | Release: wnba_stats_player_game_logs · asset … |
| [load_wnba_stats_rolling_windows](loaders/stats.md#load_wnba_stats_rolling_windows) | Release: wnba_stats_rolling_windows · asset … |
| [load_wnba_stats_rosters](loaders/stats.md#load_wnba_stats_rosters) | Release: wnba_stats_rosters · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_stats_rosters/rosters_{season}.parquet` |
| [load_wnba_stats_schedules](loaders/stats.md#load_wnba_stats_schedules) | Release: wnba_stats_schedules · asset … |
| [load_wnba_stats_shots](loaders/stats.md#load_wnba_stats_shots) | Release: wnba_stats_shots · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_stats_shots/shots_{season}.parquet` |
| [load_wnba_stats_team_boxscores](loaders/stats.md#load_wnba_stats_team_boxscores) | Release: wnba_stats_team_boxscores · asset … |
| [load_wnba_stats_shot_quality](loaders/stats.md#load_wnba_stats_shot_quality) | Release: wnba_stats_shot_quality · asset … |
| [load_wnba_stats_team_strength](loaders/stats-2.md#load_wnba_stats_team_strength) | Release: wnba_stats_team_strength · asset … |
| [load_wnba_stats_gravity](loaders/stats-2.md#load_wnba_stats_gravity) | Release: wnba_stats_gravity · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_stats_gravity/gravity_{season}.parquet` |
| [load_wnba_stats_transactions](loaders/stats-2.md#load_wnba_stats_transactions) | Release: wnba_stats_transactions · asset … |
| [load_wnba_stats_referee_assignments](loaders/stats-2.md#load_wnba_stats_referee_assignments) | Release: wnba_stats_referee_assignments · asset … |
| [load_wnba_stats_injury_report](loaders/stats-2.md#load_wnba_stats_injury_report) | Release: wnba_stats_injury_report · asset … |

## Team

| Function | Summary |
|---|---|
| [load_wnba_team_boxscore](loaders/team.md#load_wnba_team_boxscore) | Release: espn_wnba_team_boxscores · asset … |
| [load_wnba_team_season_stats](loaders/team.md#load_wnba_team_season_stats) | Release: espn_wnba_team_season_stats · asset … |
| [load_wnba_team_power_index](loaders/team.md#load_wnba_team_power_index) | Release: espn_wnba_team_power_index · asset … |
| [load_wnba_team_crosswalk](loaders/team.md#load_wnba_team_crosswalk) | Release: wnba_crosswalk · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_crosswalk/wnba_team_crosswalk_{season}.parquet` … |
| [load_wnba_team_group_seasons](loaders/team.md#load_wnba_team_group_seasons) | Release: wnba_groups · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_groups/wnba_team_group_seasons_{season}.parquet` |
| [load_wnba_team_aliases](loaders/team.md#load_wnba_team_aliases) | Release: wnba_groups · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_groups/wnba_team_aliases.parquet` |

## Other

| Function | Summary |
|---|---|
| [load_wnba_pbp](loaders/other.md#load_wnba_pbp) | Release: espn_wnba_pbp · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_wnba_pbp/play_by_play_{season}.parquet` · … |
| [load_wnba_percentiles](loaders/other.md#load_wnba_percentiles) | Release: espn_wnba_percentiles · asset … |
| [load_wnba_draft](loaders/other.md#load_wnba_draft) | Release: espn_wnba_draft · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_wnba_draft/draft_{season}.parquet` · dataset … |
| [load_wnba_officials](loaders/other.md#load_wnba_officials) | Release: espn_wnba_officials · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_wnba_officials/officials_{season}.parquet` … |
| [load_wnba_rosters](loaders/other.md#load_wnba_rosters) | Release: espn_wnba_rosters · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_wnba_rosters/rosters_{season}.parquet` · … |
| [load_wnba_shots](loaders/other.md#load_wnba_shots) | Release: espn_wnba_shots · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_wnba_shots/shots_{season}.parquet` · dataset … |
| [load_wnba_standings](loaders/other.md#load_wnba_standings) | Release: espn_wnba_standings · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_wnba_standings/standings_{season}.parquet` … |
| [load_wnba_current_impact](loaders/other.md#load_wnba_current_impact) | Release: wnba_current_impact · asset … |
| [load_wnba_shot_value_players](loaders/other.md#load_wnba_shot_value_players) | Release: wnba_shot_value · asset … |
| [load_wnba_shot_value_teams](loaders/other.md#load_wnba_shot_value_teams) | Release: wnba_shot_value · asset … |
| [load_wnba_playtype_impact](loaders/other.md#load_wnba_playtype_impact) | Release: wnba_playtype_impact · asset … |
| [load_wnba_groups](loaders/other.md#load_wnba_groups) | Release: wnba_groups · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_groups/wnba_groups.parquet` |
| [load_wnba_group_seasons](loaders/other.md#load_wnba_group_seasons) | Release: wnba_groups · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_groups/wnba_group_seasons.parquet` |
| [load_wnba_group_aliases](loaders/other.md#load_wnba_group_aliases) | Release: wnba_groups · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_groups/wnba_group_aliases.parquet` |
| [load_wnba_official_seasons](loaders/other.md#load_wnba_official_seasons) | Release: espn_wnba_official_seasons · asset … |
| [load_wnba_shot_lineups](loaders/other-2.md#load_wnba_shot_lineups) | Release: wnba_shot_lineups · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_shot_lineups/shot_lineups_{season}.parquet` |
| [load_wnba_coaches](loaders/other-2.md#load_wnba_coaches) | Release: espn_wnba_coaches · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_wnba_coaches/coaches_{season}.parquet` |
| [load_wnba_futures](loaders/other-2.md#load_wnba_futures) | Release: espn_wnba_futures · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_wnba_futures/futures_{season}.parquet` |
| [load_wnba_injuries](loaders/other-2.md#load_wnba_injuries) | Release: espn_wnba_injuries · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_wnba_injuries/injuries_{season}.parquet` |
| [load_wnba_transactions](loaders/other-2.md#load_wnba_transactions) | Release: espn_wnba_transactions · asset … |
