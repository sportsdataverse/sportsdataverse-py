---
title: MLB dataset loaders
sidebar_label: Loaders
description: "MLB dataset loaders in sdv-py: the load_* functions that read the SportsDataverse release assets."
sidebar_position: 1
toc_max_heading_level: 2
---
# MLB dataset loaders

Pipeline: scrape / raw → enrich → release asset → `load_*()`

## Automation status

| Dataset | Release tag | Pipeline |
|---|---|---|
| `load_mlb_re24_matrix` | [mlb_game_state](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_game_state) | — |
| `load_mlb_we_table` | [mlb_game_state](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_game_state) | — |
| `load_mlb_wpa` | [mlb_game_state](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_game_state) | — |
| `load_mlb_leverage_index` | [mlb_game_state](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_game_state) | — |
| `load_mlb_pbp` | [mlb_pbp](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_pbp) | — |
| `load_mlb_pitches` | [mlb_pitches](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_pitches) | — |
| `load_mlb_officials` | [mlb_officials](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_officials) | — |
| `load_mlb_runners` | [mlb_runners](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_runners) | — |
| `load_mlb_statcast` | [mlb_statcast](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_statcast) | — |
| `load_mlb_schedule` | [mlb_schedules](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_schedules) | — |
| `load_mlb_expected_stats` | [mlb_hitting_models](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_hitting_models) | — |
| `load_mlb_expected_hr` | [mlb_hitting_models](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_hitting_models) | — |
| `load_mlb_batter_projection` | [mlb_hitting_models](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_hitting_models) | — |
| `load_mlb_oaa` | [mlb_fielding_models](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_fielding_models) | — |
| `load_mlb_oaa_direction` | [mlb_fielding_models](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_fielding_models) | — |
| `load_mlb_catcher_framing` | [mlb_fielding_models](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_fielding_models) | — |
| `load_mlb_xera` | [mlb_pitching_models](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_pitching_models) | — |
| `load_mlb_stuff_plus` | [mlb_pitching_models](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_pitching_models) | — |
| `load_mlb_command_plus` | [mlb_pitching_models](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_pitching_models) | — |
| `load_ncaa_baseball_pbp` | [ncaa_baseball_pbp](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_pbp) | — |
| `load_ncaa_baseball_schedule` | [ncaa_baseball_schedules](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_schedules) | — |
| `load_ncaa_baseball_teams` | [ncaa_baseball_teams](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_teams) | — |
| `load_ncaa_baseball_rosters` | [ncaa_baseball_rosters](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_rosters) | — |
| `load_ncaa_baseball_linescore` | [ncaa_baseball_linescore](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_linescore) | — |
| `load_ncaa_baseball_team_stats` | [ncaa_baseball_team_stats](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_team_stats) | — |
| `load_ncaa_baseball_player_stats` | [ncaa_baseball_player_stats](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_player_stats) | — |
| `load_ncaa_baseball_player_batting_from_pbp` | [ncaa_baseball_player_batting_from_pbp](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_player_batting_from_pbp) | — |
| `load_ncaa_baseball_player_pitching_from_pbp` | [ncaa_baseball_player_pitching_from_pbp](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_player_pitching_from_pbp) | — |
| `load_ncaa_baseball_situational_stats` | [ncaa_baseball_situational_stats](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_situational_stats) | — |
| `load_ncaa_baseball_games` | [ncaa_baseball_games](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_games) | — |
| `load_mlb_groups` | [mlb_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_groups) | — |
| `load_mlb_group_seasons` | [mlb_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_groups) | — |
| `load_mlb_group_aliases` | [mlb_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_groups) | — |
| `load_mlb_team_group_seasons` | [mlb_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_groups) | — |
| `load_ncaa_baseball_groups` | [ncaa_baseball_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_groups) | — |
| `load_ncaa_baseball_group_seasons` | [ncaa_baseball_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_groups) | — |
| `load_ncaa_baseball_group_aliases` | [ncaa_baseball_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_groups) | — |
| `load_ncaa_baseball_team_group_seasons` | [ncaa_baseball_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_groups) | — |
| `load_mlb_team_aliases` | [mlb_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_groups) | — |
| `load_mlb_park_dimensions` | [mlb_parks](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_parks) | — |
| `load_mlb_park_outlines` | [mlb_parks](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_parks) | — |
| `load_mlb_depth_charts` | [espn_mlb_depthcharts](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mlb_depthcharts) | — |
| `load_ncaa_softball_espn_team_crosswalk` | [ncaa_softball_crosswalk](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_softball_crosswalk) | — |
| `load_ncaa_softball_espn_schools` | [ncaa_softball_crosswalk](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_softball_crosswalk) | — |
| `load_mlb_lahman_people` | [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) | — |
| `load_mlb_lahman_teams` | [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) | — |
| `load_mlb_lahman_teams_franchises` | [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) | — |
| `load_mlb_lahman_teams_half` | [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) | — |
| `load_mlb_lahman_parks` | [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) | — |
| `load_mlb_lahman_home_games` | [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) | — |
| `load_mlb_lahman_batting` | [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) | — |
| `load_mlb_lahman_pitching` | [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) | — |
| `load_mlb_lahman_fielding` | [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) | — |
| `load_mlb_lahman_fielding_of` | [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) | — |
| `load_mlb_lahman_fielding_of_split` | [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) | — |
| `load_mlb_lahman_appearances` | [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) | — |
| `load_mlb_lahman_managers` | [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) | — |
| `load_mlb_lahman_managers_half` | [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) | — |
| `load_mlb_lahman_batting_post` | [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) | — |
| `load_mlb_lahman_pitching_post` | [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) | — |
| `load_mlb_lahman_fielding_post` | [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) | — |
| `load_mlb_lahman_series_post` | [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) | — |
| `load_mlb_lahman_all_star` | [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) | — |
| `load_mlb_lahman_awards_players` | [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) | — |
| `load_mlb_lahman_awards_managers` | [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) | — |
| `load_mlb_lahman_awards_share_players` | [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) | — |
| `load_mlb_lahman_awards_share_managers` | [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) | — |
| `load_mlb_lahman_hall_of_fame` | [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) | — |
| `load_mlb_lahman_college_playing` | [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) | — |
| `load_mlb_lahman_schools` | [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) | — |
| `load_mlb_lahman_salaries` | [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) | — |
| `load_ncaa_softball_groups` | [ncaa_softball_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_softball_groups) | — |
| `load_ncaa_softball_group_seasons` | [ncaa_softball_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_softball_groups) | — |
| `load_ncaa_softball_group_aliases` | [ncaa_softball_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_softball_groups) | — |
| `load_ncaa_softball_team_group_seasons` | [ncaa_softball_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_softball_groups) | — |
| `load_mlb_coaches` | [espn_mlb_coaches](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mlb_coaches) | — |
| `load_mlb_futures` | [espn_mlb_futures](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mlb_futures) | — |
| `load_mlb_injuries` | [espn_mlb_injuries](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mlb_injuries) | — |
| `load_mlb_transactions` | [espn_mlb_transactions](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mlb_transactions) | — |
| `load_ncaa_baseball_espn_team_crosswalk` | [ncaa_baseball_crosswalk](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_crosswalk) | — |
| `load_ncaa_baseball_espn_schools` | [ncaa_baseball_crosswalk](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_crosswalk) | — |
| `load_mlb_statsapi_transactions` | [mlb_transactions](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_transactions) | — |

## Lahman

| Function | Summary |
|---|---|
| [load_mlb_lahman_people](loaders/lahman.md#load_mlb_lahman_people) | Release: mlb_lahman · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/people.parquet` |
| [load_mlb_lahman_teams](loaders/lahman.md#load_mlb_lahman_teams) | Release: mlb_lahman · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/teams.parquet` |
| [load_mlb_lahman_teams_franchises](loaders/lahman.md#load_mlb_lahman_teams_franchises) | Release: mlb_lahman · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/teams_franchises.parquet` |
| [load_mlb_lahman_teams_half](loaders/lahman.md#load_mlb_lahman_teams_half) | Release: mlb_lahman · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/teams_half.parquet` |
| [load_mlb_lahman_parks](loaders/lahman.md#load_mlb_lahman_parks) | Release: mlb_lahman · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/parks.parquet` |
| [load_mlb_lahman_home_games](loaders/lahman.md#load_mlb_lahman_home_games) | Release: mlb_lahman · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/home_games.parquet` |
| [load_mlb_lahman_batting](loaders/lahman.md#load_mlb_lahman_batting) | Release: mlb_lahman · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/batting.parquet` |
| [load_mlb_lahman_pitching](loaders/lahman.md#load_mlb_lahman_pitching) | Release: mlb_lahman · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/pitching.parquet` |
| [load_mlb_lahman_fielding](loaders/lahman.md#load_mlb_lahman_fielding) | Release: mlb_lahman · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/fielding.parquet` |
| [load_mlb_lahman_fielding_of](loaders/lahman.md#load_mlb_lahman_fielding_of) | Release: mlb_lahman · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/fielding_of.parquet` |
| [load_mlb_lahman_fielding_of_split](loaders/lahman.md#load_mlb_lahman_fielding_of_split) | Release: mlb_lahman · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/fielding_of_split.parquet` |
| [load_mlb_lahman_appearances](loaders/lahman.md#load_mlb_lahman_appearances) | Release: mlb_lahman · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/appearances.parquet` |
| [load_mlb_lahman_managers](loaders/lahman.md#load_mlb_lahman_managers) | Release: mlb_lahman · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/managers.parquet` |
| [load_mlb_lahman_managers_half](loaders/lahman.md#load_mlb_lahman_managers_half) | Release: mlb_lahman · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/managers_half.parquet` |
| [load_mlb_lahman_batting_post](loaders/lahman.md#load_mlb_lahman_batting_post) | Release: mlb_lahman · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/batting_post.parquet` |
| [load_mlb_lahman_pitching_post](loaders/lahman.md#load_mlb_lahman_pitching_post) | Release: mlb_lahman · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/pitching_post.parquet` |
| [load_mlb_lahman_fielding_post](loaders/lahman.md#load_mlb_lahman_fielding_post) | Release: mlb_lahman · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/fielding_post.parquet` |
| [load_mlb_lahman_series_post](loaders/lahman.md#load_mlb_lahman_series_post) | Release: mlb_lahman · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/series_post.parquet` |
| [load_mlb_lahman_all_star](loaders/lahman.md#load_mlb_lahman_all_star) | Release: mlb_lahman · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/all_star.parquet` |
| [load_mlb_lahman_awards_players](loaders/lahman.md#load_mlb_lahman_awards_players) | Release: mlb_lahman · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/awards_players.parquet` |
| [load_mlb_lahman_awards_managers](loaders/lahman.md#load_mlb_lahman_awards_managers) | Release: mlb_lahman · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/awards_managers.parquet` |
| [load_mlb_lahman_awards_share_players](loaders/lahman.md#load_mlb_lahman_awards_share_players) | Release: mlb_lahman · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/awards_share_players.parquet` |
| [load_mlb_lahman_awards_share_managers](loaders/lahman.md#load_mlb_lahman_awards_share_managers) | Release: mlb_lahman · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/awards_share_managers.parquet` |
| [load_mlb_lahman_hall_of_fame](loaders/lahman.md#load_mlb_lahman_hall_of_fame) | Release: mlb_lahman · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/hall_of_fame.parquet` |
| [load_mlb_lahman_college_playing](loaders/lahman.md#load_mlb_lahman_college_playing) | Release: mlb_lahman · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/college_playing.parquet` |
| [load_mlb_lahman_schools](loaders/lahman.md#load_mlb_lahman_schools) | Release: mlb_lahman · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/schools.parquet` |
| [load_mlb_lahman_salaries](loaders/lahman.md#load_mlb_lahman_salaries) | Release: mlb_lahman · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/salaries.parquet` |

## NCAA (stats.ncaa.org)

| Function | Summary |
|---|---|
| [load_ncaa_baseball_pbp](loaders/ncaa.md#load_ncaa_baseball_pbp) | Release: ncaa_baseball_pbp · asset … |
| [load_ncaa_baseball_schedule](loaders/ncaa.md#load_ncaa_baseball_schedule) | Release: ncaa_baseball_schedules · asset … |
| [load_ncaa_baseball_teams](loaders/ncaa.md#load_ncaa_baseball_teams) | Release: ncaa_baseball_teams · asset … |
| [load_ncaa_baseball_rosters](loaders/ncaa.md#load_ncaa_baseball_rosters) | Release: ncaa_baseball_rosters · asset … |
| [load_ncaa_baseball_linescore](loaders/ncaa.md#load_ncaa_baseball_linescore) | Release: ncaa_baseball_linescore · asset … |
| [load_ncaa_baseball_team_stats](loaders/ncaa.md#load_ncaa_baseball_team_stats) | Release: ncaa_baseball_team_stats · asset … |
| [load_ncaa_baseball_player_stats](loaders/ncaa.md#load_ncaa_baseball_player_stats) | Release: ncaa_baseball_player_stats · asset … |
| [load_ncaa_baseball_player_batting_from_pbp](loaders/ncaa.md#load_ncaa_baseball_player_batting_from_pbp) | Release: ncaa_baseball_player_batting_from_pbp · asset … |
| [load_ncaa_baseball_player_pitching_from_pbp](loaders/ncaa.md#load_ncaa_baseball_player_pitching_from_pbp) | Release: ncaa_baseball_player_pitching_from_pbp · asset … |
| [load_ncaa_baseball_situational_stats](loaders/ncaa.md#load_ncaa_baseball_situational_stats) | Release: ncaa_baseball_situational_stats · asset … |
| [load_ncaa_baseball_games](loaders/ncaa.md#load_ncaa_baseball_games) | Release: ncaa_baseball_games · asset … |
| [load_ncaa_baseball_groups](loaders/ncaa.md#load_ncaa_baseball_groups) | Release: ncaa_baseball_groups · asset … |
| [load_ncaa_baseball_group_seasons](loaders/ncaa.md#load_ncaa_baseball_group_seasons) | Release: ncaa_baseball_groups · asset … |
| [load_ncaa_baseball_group_aliases](loaders/ncaa.md#load_ncaa_baseball_group_aliases) | Release: ncaa_baseball_groups · asset … |
| [load_ncaa_baseball_team_group_seasons](loaders/ncaa.md#load_ncaa_baseball_team_group_seasons) | Release: ncaa_baseball_groups · asset … |
| [load_ncaa_softball_espn_team_crosswalk](loaders/ncaa.md#load_ncaa_softball_espn_team_crosswalk) | Release: ncaa_softball_crosswalk · asset … |
| [load_ncaa_softball_espn_schools](loaders/ncaa.md#load_ncaa_softball_espn_schools) | Release: ncaa_softball_crosswalk · asset … |
| [load_ncaa_softball_groups](loaders/ncaa.md#load_ncaa_softball_groups) | Release: ncaa_softball_groups · asset … |
| [load_ncaa_softball_group_seasons](loaders/ncaa.md#load_ncaa_softball_group_seasons) | Release: ncaa_softball_groups · asset … |
| [load_ncaa_softball_group_aliases](loaders/ncaa.md#load_ncaa_softball_group_aliases) | Release: ncaa_softball_groups · asset … |
| [load_ncaa_softball_team_group_seasons](loaders/ncaa.md#load_ncaa_softball_team_group_seasons) | Release: ncaa_softball_groups · asset … |
| [load_ncaa_baseball_espn_team_crosswalk](loaders/ncaa.md#load_ncaa_baseball_espn_team_crosswalk) | Release: ncaa_baseball_crosswalk · asset … |
| [load_ncaa_baseball_espn_schools](loaders/ncaa.md#load_ncaa_baseball_espn_schools) | Release: ncaa_baseball_crosswalk · asset … |

## Other

| Function | Summary |
|---|---|
| [load_mlb_re24_matrix](loaders/other.md#load_mlb_re24_matrix) | Release: mlb_game_state · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_game_state/mlb_re24_matrix_{season}.parquet` |
| [load_mlb_we_table](loaders/other.md#load_mlb_we_table) | Release: mlb_game_state · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_game_state/mlb_we_table_{season}.parquet` |
| [load_mlb_wpa](loaders/other.md#load_mlb_wpa) | Release: mlb_game_state · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_game_state/mlb_wpa_{season}.parquet` |
| [load_mlb_leverage_index](loaders/other.md#load_mlb_leverage_index) | Release: mlb_game_state · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_game_state/mlb_leverage_index_{season}.parquet` |
| [load_mlb_pbp](loaders/other.md#load_mlb_pbp) | Release: mlb_pbp · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_pbp/mlb_pbp_{season}.parquet` |
| [load_mlb_pitches](loaders/other.md#load_mlb_pitches) | Release: mlb_pitches · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_pitches/mlb_pitches_{season}.parquet` |
| [load_mlb_officials](loaders/other.md#load_mlb_officials) | Release: mlb_officials · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_officials/mlb_officials_{season}.parquet` |
| [load_mlb_runners](loaders/other.md#load_mlb_runners) | Release: mlb_runners · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_runners/mlb_runners_{season}.parquet` |
| [load_mlb_statcast](loaders/other.md#load_mlb_statcast) | Release: mlb_statcast · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_statcast/mlb_statcast_{season}.parquet` |
| [load_mlb_schedule](loaders/other.md#load_mlb_schedule) | Release: mlb_schedules · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_schedules/mlb_schedule_{season}.parquet` |
| [load_mlb_expected_stats](loaders/other.md#load_mlb_expected_stats) | Release: mlb_hitting_models · asset … |
| [load_mlb_expected_hr](loaders/other.md#load_mlb_expected_hr) | Release: mlb_hitting_models · asset … |
| [load_mlb_batter_projection](loaders/other.md#load_mlb_batter_projection) | Release: mlb_hitting_models · asset … |
| [load_mlb_oaa](loaders/other.md#load_mlb_oaa) | Release: mlb_fielding_models · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_fielding_models/mlb_oaa_{season}.parquet` |
| [load_mlb_oaa_direction](loaders/other.md#load_mlb_oaa_direction) | Release: mlb_fielding_models · asset … |
| [load_mlb_catcher_framing](loaders/other.md#load_mlb_catcher_framing) | Release: mlb_fielding_models · asset … |
| [load_mlb_xera](loaders/other.md#load_mlb_xera) | Release: mlb_pitching_models · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_pitching_models/mlb_xera_{season}.parquet` |
| [load_mlb_stuff_plus](loaders/other.md#load_mlb_stuff_plus) | Release: mlb_pitching_models · asset … |
| [load_mlb_command_plus](loaders/other.md#load_mlb_command_plus) | Release: mlb_pitching_models · asset … |
| [load_mlb_groups](loaders/other.md#load_mlb_groups) | Release: mlb_groups · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_groups/mlb_groups.parquet` |
| [load_mlb_group_seasons](loaders/other.md#load_mlb_group_seasons) | Release: mlb_groups · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_groups/mlb_group_seasons.parquet` |
| [load_mlb_group_aliases](loaders/other.md#load_mlb_group_aliases) | Release: mlb_groups · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_groups/mlb_group_aliases.parquet` |
| [load_mlb_team_group_seasons](loaders/other.md#load_mlb_team_group_seasons) | Release: mlb_groups · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_groups/mlb_team_group_seasons_{season}.parquet` |
| [load_mlb_team_aliases](loaders/other.md#load_mlb_team_aliases) | Release: mlb_groups · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_groups/mlb_team_aliases.parquet` |
| [load_mlb_park_dimensions](loaders/other.md#load_mlb_park_dimensions) | Release: mlb_parks · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_parks/mlb_park_dimensions.parquet` |
| [load_mlb_park_outlines](loaders/other.md#load_mlb_park_outlines) | Release: mlb_parks · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_parks/mlb_park_outlines.parquet` |
| [load_mlb_depth_charts](loaders/other.md#load_mlb_depth_charts) | Release: espn_mlb_depthcharts · asset … |
| [load_mlb_coaches](loaders/other.md#load_mlb_coaches) | Release: espn_mlb_coaches · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_mlb_coaches/coaches_{season}.parquet` |
| [load_mlb_futures](loaders/other.md#load_mlb_futures) | Release: espn_mlb_futures · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_mlb_futures/futures_{season}.parquet` |
| [load_mlb_injuries](loaders/other-2.md#load_mlb_injuries) | Release: espn_mlb_injuries · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_mlb_injuries/injuries_{season}.parquet` |
| [load_mlb_transactions](loaders/other-2.md#load_mlb_transactions) | Release: espn_mlb_transactions · asset … |
| [load_mlb_statsapi_transactions](loaders/other-2.md#load_mlb_statsapi_transactions) | Release: mlb_transactions · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_transactions/mlb_transactions_{season}.parquet` |
