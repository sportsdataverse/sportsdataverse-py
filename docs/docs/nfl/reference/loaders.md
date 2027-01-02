---
title: NFL dataset loaders
sidebar_label: Loaders
description: "NFL dataset loaders in sdv-py: the load_* functions that read the SportsDataverse release assets."
sidebar_position: 1
toc_max_heading_level: 2
---
# NFL dataset loaders

Pipeline: scrape / raw → enrich → release asset → `load_*()`

## Automation status

| Dataset | Release tag | Pipeline |
|---|---|---|
| `load_nfl_pbp` | [pbp](https://github.com/nflverse/nflverse-data/releases/tag/pbp) | — |
| `load_nfl_model_pbp` | [nfl_model_pbp](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_model_pbp) | — |
| `load_nfl_ratings_weekly` | [nfl_ratings_weekly](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_ratings_weekly) | — |
| `load_nfl_percentiles` | [nfl_percentiles](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_percentiles) | — |
| `load_nfl_ngs` | [nfl_ngs_passing](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_ngs_passing) | — |
| `load_nfl_rosters` | [rosters](https://github.com/nflverse/nflverse-data/releases/tag/rosters) | — |
| `load_nfl_weekly_rosters` | [weekly_rosters](https://github.com/nflverse/nflverse-data/releases/tag/weekly_rosters) | — |
| `load_nfl_depth_charts` | [depth_charts](https://github.com/nflverse/nflverse-data/releases/tag/depth_charts) | — |
| `load_nfl_injuries` | [injuries](https://github.com/nflverse/nflverse-data/releases/tag/injuries) | — |
| `load_nfl_snap_counts` | [snap_counts](https://github.com/nflverse/nflverse-data/releases/tag/snap_counts) | — |
| `load_nfl_pbp_participation` | [pbp_participation](https://github.com/nflverse/nflverse-data/releases/tag/pbp_participation) | — |
| `load_nfl_ftn_charting` | [ftn_charting](https://github.com/nflverse/nflverse-data/releases/tag/ftn_charting) | — |
| `load_nfl_usage_players` | [espn_nfl_usage_players](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_usage_players) | — |
| `load_nfl_usage_position_groups` | [espn_nfl_usage_position_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_usage_position_groups) | — |
| `load_nfl_usage_tackles` | [espn_nfl_usage_tackles](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_usage_tackles) | — |
| `load_nfl_usage_position_group_tackles` | [espn_nfl_usage_position_group_tackles](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_usage_position_group_tackles) | — |
| `load_nfl_usage_teams` | [espn_nfl_usage_teams](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_usage_teams) | — |
| `load_nfl_usage_drive_scripting` | [espn_nfl_usage_drive_scripting](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_usage_drive_scripting) | — |
| `load_nfl_usage_st_kickers` | [espn_nfl_usage_st_kickers](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_usage_st_kickers) | — |
| `load_nfl_usage_st_punters` | [espn_nfl_usage_st_punters](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_usage_st_punters) | — |
| `load_nfl_usage_st_returners` | [espn_nfl_usage_st_returners](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_usage_st_returners) | — |
| `load_nfl_usage_st_blocks` | [espn_nfl_usage_st_blocks](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_usage_st_blocks) | — |
| `load_nfl_usage_st_team` | [espn_nfl_usage_st_team](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_usage_st_team) | — |
| `load_nfl_team_power_index` | [espn_nfl_team_power_index](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_team_power_index) | — |
| `load_nfl_team_tendencies` | [espn_nfl_team_tendencies](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_team_tendencies) | — |
| `load_nfl_coach_tendencies` | [espn_nfl_coach_tendencies](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_coach_tendencies) | — |
| `load_nfl_coach_careers` | [espn_nfl_coach_careers](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_coach_careers) | — |
| `load_nfl_groups` | [nfl_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_groups) | — |
| `load_nfl_group_seasons` | [nfl_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_groups) | — |
| `load_nfl_group_aliases` | [nfl_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_groups) | — |
| `load_nfl_team_group_seasons` | [nfl_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_groups) | — |
| `load_nfl_team_aliases` | [nfl_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_groups) | — |
| `load_nfl_player_aliases` | [nfl_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_groups) | — |
| `load_nfl_adv_defensive` | [espn_nfl_adv_defensive](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_defensive) | — |
| `load_nfl_adv_defensive_players` | [espn_nfl_adv_defensive_players](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_defensive_players) | — |
| `load_nfl_adv_drive_scripting` | [espn_nfl_adv_drive_scripting](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_drive_scripting) | — |
| `load_nfl_adv_drives` | [espn_nfl_adv_drives](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_drives) | — |
| `load_nfl_adv_passing` | [espn_nfl_adv_passing](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_passing) | — |
| `load_nfl_adv_player_usage` | [espn_nfl_adv_player_usage](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_player_usage) | — |
| `load_nfl_adv_position_group_tackles` | [espn_nfl_adv_position_group_tackles](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_position_group_tackles) | — |
| `load_nfl_adv_position_group_usage` | [espn_nfl_adv_position_group_usage](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_position_group_usage) | — |
| `load_nfl_adv_receiving` | [espn_nfl_adv_receiving](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_receiving) | — |
| `load_nfl_adv_rushing` | [espn_nfl_adv_rushing](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_rushing) | — |
| `load_nfl_adv_situational` | [espn_nfl_adv_situational](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_situational) | — |
| `load_nfl_adv_specialists` | [espn_nfl_adv_specialists](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_specialists) | — |
| `load_nfl_adv_st_blocks` | [espn_nfl_adv_st_blocks](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_st_blocks) | — |
| `load_nfl_adv_st_kickers` | [espn_nfl_adv_st_kickers](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_st_kickers) | — |
| `load_nfl_adv_st_punters` | [espn_nfl_adv_st_punters](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_st_punters) | — |
| `load_nfl_adv_st_returners` | [espn_nfl_adv_st_returners](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_st_returners) | — |
| `load_nfl_adv_st_team` | [espn_nfl_adv_st_team](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_st_team) | — |
| `load_nfl_adv_tackles` | [espn_nfl_adv_tackles](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_tackles) | — |
| `load_nfl_adv_team_usage` | [espn_nfl_adv_team_usage](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_team_usage) | — |
| `load_nfl_adv_turnover` | [espn_nfl_adv_turnover](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_turnover) | — |
| `load_nfl_drives` | [espn_nfl_drives](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_drives) | — |
| `load_nfl_player_box` | [espn_nfl_player_box](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_player_box) | — |
| `load_nfl_espn_depth_charts` | [espn_nfl_depthcharts](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_depthcharts) | — |
| `load_nfl_espn_pbp` | [espn_nfl_pbp](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_pbp) | — |
| `load_nfl_defense_vs_position` | [nfl_defense_vs_position](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_defense_vs_position) | — |
| `load_nfl_league_averages` | [nfl_league_averages](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_league_averages) | — |
| `load_nfl_metric_curves` | [nfl_metric_curves](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_metric_curves) | — |
| `load_nfl_player_percentiles` | [nfl_player_percentiles](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_player_percentiles) | — |
| `load_nfl_receiving` | [nfl_receiving](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_receiving) | — |
| `load_nfl_rolling_windows` | [nfl_rolling_windows](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_rolling_windows) | — |
| `load_nfl_rushing` | [nfl_rushing](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_rushing) | — |
| `load_nfl_team_adjustment_ledger` | [nfl_team_adjustment_ledger](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_team_adjustment_ledger) | — |
| `load_nfl_team_opponent_splits` | [nfl_team_opponent_splits](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_team_opponent_splits) | — |
| `load_nfl_futures` | [espn_nfl_futures](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_futures) | — |
| `load_nfl_coaches` | [espn_nfl_coaches](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_coaches) | — |
| `load_nfl_odds` | [yahoo_nfl_odds](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/yahoo_nfl_odds) | — |
| `load_nfl_yahoo_injuries` | [yahoo_nfl_injuries](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/yahoo_nfl_injuries) | — |
| `load_nfl_transactions` | [yahoo_nfl_transactions](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/yahoo_nfl_transactions) | — |
| `load_nfl_paper_index_games` | [nfl_paper_index_games](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_paper_index_games) | — |
| `load_nfl_adv_team` | [espn_nfl_adv_team](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_team) | — |
| `load_nfl_team_box` | [espn_nfl_team_box](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_team_box) | — |
| `load_nfl_event_odds` | [espn_nfl_event_odds](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_event_odds) | — |
| `load_nfl_espn_injuries` | [espn_nfl_injuries](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_injuries) | — |
| `load_nfl_espn_transactions` | [espn_nfl_transactions](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_transactions) | — |
| `load_nfl_player_war` | [nfl_player_war](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_player_war) | — |
| `load_nfl_adjusted_breakdowns` | [nfl_adjusted_breakdowns](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_adjusted_breakdowns) | — |
| `load_nfl_special_teams_phase` | [nfl_special_teams_phase](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_special_teams_phase) | — |
| `load_nfl_team_week_profile` | [nfl_team_week_profile](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_team_week_profile) | — |
| `load_nfl_team_summaries` | [nfl_team_summaries](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_team_summaries) | — |
| `load_nfl_passing` | [nfl_passing](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_passing) | — |
| `load_nfl_play_participants` | [espn_nfl_play_participants](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_play_participants) | — |
| `load_nfl_injury_report` | [nfl_injuries](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_injuries) | — |
| `load_nfl_game_officials` | [nfl_officials](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_officials) | — |

## Advanced stats

| Function | Summary |
|---|---|
| [load_nfl_adv_defensive](loaders/adv.md#load_nfl_adv_defensive) | Release: espn_nfl_adv_defensive · asset … |
| [load_nfl_adv_defensive_players](loaders/adv.md#load_nfl_adv_defensive_players) | Release: espn_nfl_adv_defensive_players · asset … |
| [load_nfl_adv_drive_scripting](loaders/adv.md#load_nfl_adv_drive_scripting) | Release: espn_nfl_adv_drive_scripting · asset … |
| [load_nfl_adv_drives](loaders/adv.md#load_nfl_adv_drives) | Release: espn_nfl_adv_drives · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nfl_adv_drives/adv_drives_{season}.parquet` |
| [load_nfl_adv_passing](loaders/adv.md#load_nfl_adv_passing) | Release: espn_nfl_adv_passing · asset … |
| [load_nfl_adv_player_usage](loaders/adv.md#load_nfl_adv_player_usage) | Release: espn_nfl_adv_player_usage · asset … |
| [load_nfl_adv_position_group_tackles](loaders/adv.md#load_nfl_adv_position_group_tackles) | Release: espn_nfl_adv_position_group_tackles · asset … |
| [load_nfl_adv_position_group_usage](loaders/adv.md#load_nfl_adv_position_group_usage) | Release: espn_nfl_adv_position_group_usage · asset … |
| [load_nfl_adv_receiving](loaders/adv.md#load_nfl_adv_receiving) | Release: espn_nfl_adv_receiving · asset … |
| [load_nfl_adv_rushing](loaders/adv.md#load_nfl_adv_rushing) | Release: espn_nfl_adv_rushing · asset … |
| [load_nfl_adv_situational](loaders/adv.md#load_nfl_adv_situational) | Release: espn_nfl_adv_situational · asset … |
| [load_nfl_adv_specialists](loaders/adv.md#load_nfl_adv_specialists) | Release: espn_nfl_adv_specialists · asset … |
| [load_nfl_adv_st_blocks](loaders/adv-2.md#load_nfl_adv_st_blocks) | Release: espn_nfl_adv_st_blocks · asset … |
| [load_nfl_adv_st_kickers](loaders/adv-2.md#load_nfl_adv_st_kickers) | Release: espn_nfl_adv_st_kickers · asset … |
| [load_nfl_adv_st_punters](loaders/adv-2.md#load_nfl_adv_st_punters) | Release: espn_nfl_adv_st_punters · asset … |
| [load_nfl_adv_st_returners](loaders/adv-2.md#load_nfl_adv_st_returners) | Release: espn_nfl_adv_st_returners · asset … |
| [load_nfl_adv_st_team](loaders/adv-2.md#load_nfl_adv_st_team) | Release: espn_nfl_adv_st_team · asset … |
| [load_nfl_adv_tackles](loaders/adv-2.md#load_nfl_adv_tackles) | Release: espn_nfl_adv_tackles · asset … |
| [load_nfl_adv_team_usage](loaders/adv-2.md#load_nfl_adv_team_usage) | Release: espn_nfl_adv_team_usage · asset … |
| [load_nfl_adv_turnover](loaders/adv-2.md#load_nfl_adv_turnover) | Release: espn_nfl_adv_turnover · asset … |
| [load_nfl_adv_team](loaders/adv-2.md#load_nfl_adv_team) | Release: espn_nfl_adv_team · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nfl_adv_team/adv_team_{season}.parquet` |

## Coach

| Function | Summary |
|---|---|
| [load_nfl_coach_tendencies](loaders/coach.md#load_nfl_coach_tendencies) | Release: espn_nfl_coach_tendencies · asset … |
| [load_nfl_coach_careers](loaders/coach-2.md#load_nfl_coach_careers) | Release: espn_nfl_coach_careers · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nfl_coach_careers/coach_careers.parquet` |

## Espn

| Function | Summary |
|---|---|
| [load_nfl_espn_depth_charts](loaders/espn.md#load_nfl_espn_depth_charts) | Release: espn_nfl_depthcharts · asset … |
| [load_nfl_espn_pbp](loaders/espn-2.md#load_nfl_espn_pbp) | Release: espn_nfl_pbp · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nfl_pbp/play_by_play_{season}.parquet` |
| [load_nfl_espn_injuries](loaders/espn-3.md#load_nfl_espn_injuries) | Release: espn_nfl_injuries · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nfl_injuries/injuries_{season}.parquet` |
| [load_nfl_espn_transactions](loaders/espn-3.md#load_nfl_espn_transactions) | Release: espn_nfl_transactions · asset … |

## Play-by-play

| Function | Summary |
|---|---|
| [load_nfl_pbp](loaders/pbp.md#load_nfl_pbp) | Release: pbp · asset `https://github.com/nflverse/nflverse-data/releases/download/pbp/play_by_play_{season}.parquet` |
| [load_nfl_pbp_participation](loaders/pbp.md#load_nfl_pbp_participation) | Release: pbp_participation · asset `https://github.com/nflverse/nflverse-data/releases/download/pbp_participation/pbp_participation_{season}.parquet` |

## Player

| Function | Summary |
|---|---|
| [load_nfl_player_aliases](loaders/player.md#load_nfl_player_aliases) | Release: nfl_groups · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nfl_groups/nfl_player_aliases.parquet` |
| [load_nfl_player_box](loaders/player.md#load_nfl_player_box) | Release: espn_nfl_player_box · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nfl_player_box/player_box_{season}.parquet` |
| [load_nfl_player_percentiles](loaders/player.md#load_nfl_player_percentiles) | Release: nfl_player_percentiles · asset … |
| [load_nfl_player_war](loaders/player.md#load_nfl_player_war) | Release: nfl_player_war · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nfl_player_war/nfl_player_war_{season}.parquet` |

## Team

| Function | Summary |
|---|---|
| [load_nfl_team_power_index](loaders/team.md#load_nfl_team_power_index) | Release: espn_nfl_team_power_index · asset … |
| [load_nfl_team_tendencies](loaders/team-2.md#load_nfl_team_tendencies) | Release: espn_nfl_team_tendencies · asset … |
| [load_nfl_team_group_seasons](loaders/team-3.md#load_nfl_team_group_seasons) | Release: nfl_groups · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nfl_groups/nfl_team_group_seasons_{season}.parquet` |
| [load_nfl_team_aliases](loaders/team-3.md#load_nfl_team_aliases) | Release: nfl_groups · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nfl_groups/nfl_team_aliases.parquet` |
| [load_nfl_team_adjustment_ledger](loaders/team-3.md#load_nfl_team_adjustment_ledger) | Release: nfl_team_adjustment_ledger · asset … |
| [load_nfl_team_opponent_splits](loaders/team-3.md#load_nfl_team_opponent_splits) | Release: nfl_team_opponent_splits · asset … |
| [load_nfl_team_box](loaders/team-3.md#load_nfl_team_box) | Release: espn_nfl_team_box · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nfl_team_box/team_box_{season}.parquet` |
| [load_nfl_team_week_profile](loaders/team-3.md#load_nfl_team_week_profile) | Release: nfl_team_week_profile · asset … |
| [load_nfl_team_summaries](loaders/team-4.md#load_nfl_team_summaries) | Release: nfl_team_summaries · asset … |

## Usage

| Function | Summary |
|---|---|
| [load_nfl_usage_players](loaders/usage.md#load_nfl_usage_players) | Release: espn_nfl_usage_players · asset … |
| [load_nfl_usage_position_groups](loaders/usage.md#load_nfl_usage_position_groups) | Release: espn_nfl_usage_position_groups · asset … |
| [load_nfl_usage_tackles](loaders/usage.md#load_nfl_usage_tackles) | Release: espn_nfl_usage_tackles · asset … |
| [load_nfl_usage_position_group_tackles](loaders/usage.md#load_nfl_usage_position_group_tackles) | Release: espn_nfl_usage_position_group_tackles · asset … |
| [load_nfl_usage_teams](loaders/usage.md#load_nfl_usage_teams) | Release: espn_nfl_usage_teams · asset … |
| [load_nfl_usage_drive_scripting](loaders/usage.md#load_nfl_usage_drive_scripting) | Release: espn_nfl_usage_drive_scripting · asset … |
| [load_nfl_usage_st_kickers](loaders/usage.md#load_nfl_usage_st_kickers) | Release: espn_nfl_usage_st_kickers · asset … |
| [load_nfl_usage_st_punters](loaders/usage.md#load_nfl_usage_st_punters) | Release: espn_nfl_usage_st_punters · asset … |
| [load_nfl_usage_st_returners](loaders/usage.md#load_nfl_usage_st_returners) | Release: espn_nfl_usage_st_returners · asset … |
| [load_nfl_usage_st_blocks](loaders/usage.md#load_nfl_usage_st_blocks) | Release: espn_nfl_usage_st_blocks · asset … |
| [load_nfl_usage_st_team](loaders/usage.md#load_nfl_usage_st_team) | Release: espn_nfl_usage_st_team · asset … |

## Other

| Function | Summary |
|---|---|
| [load_nfl_model_pbp](loaders/other.md#load_nfl_model_pbp) | Release: nfl_model_pbp · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nfl_model_pbp/model_pbp_{season}.parquet` |
| [load_nfl_ratings_weekly](loaders/other.md#load_nfl_ratings_weekly) | Release: nfl_ratings_weekly · asset … |
| [load_nfl_percentiles](loaders/other.md#load_nfl_percentiles) | Release: nfl_percentiles · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nfl_percentiles/percentiles_{season}.parquet` |
| [load_nfl_ngs](loaders/other-2.md#load_nfl_ngs) | Release: nfl_ngs_passing · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nfl_ngs_passing/ngs_passing_{season}.parquet` |
| [load_nfl_rosters](loaders/other-2.md#load_nfl_rosters) | Release: rosters · asset `https://github.com/nflverse/nflverse-data/releases/download/rosters/roster_{season}.parquet` |
| [load_nfl_weekly_rosters](loaders/other-2.md#load_nfl_weekly_rosters) | Release: weekly_rosters · asset `https://github.com/nflverse/nflverse-data/releases/download/weekly_rosters/roster_weekly_{season}.parquet` |
| [load_nfl_depth_charts](loaders/other-2.md#load_nfl_depth_charts) | Release: depth_charts · asset `https://github.com/nflverse/nflverse-data/releases/download/depth_charts/depth_charts_{season}.parquet` |
| [load_nfl_injuries](loaders/other-2.md#load_nfl_injuries) | Release: injuries · asset `https://github.com/nflverse/nflverse-data/releases/download/injuries/injuries_{season}.parquet` |
| [load_nfl_snap_counts](loaders/other-2.md#load_nfl_snap_counts) | Release: snap_counts · asset `https://github.com/nflverse/nflverse-data/releases/download/snap_counts/snap_counts_{season}.parquet` |
| [load_nfl_ftn_charting](loaders/other-2.md#load_nfl_ftn_charting) | Release: ftn_charting · asset `https://github.com/nflverse/nflverse-data/releases/download/ftn_charting/ftn_charting_{season}.parquet` |
| [load_nfl_groups](loaders/other-2.md#load_nfl_groups) | Release: nfl_groups · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nfl_groups/nfl_groups.parquet` |
| [load_nfl_group_seasons](loaders/other-2.md#load_nfl_group_seasons) | Release: nfl_groups · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nfl_groups/nfl_group_seasons.parquet` |
| [load_nfl_group_aliases](loaders/other-2.md#load_nfl_group_aliases) | Release: nfl_groups · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nfl_groups/nfl_group_aliases.parquet` |
| [load_nfl_drives](loaders/other-2.md#load_nfl_drives) | Release: espn_nfl_drives · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nfl_drives/drives_{season}.parquet` |
| [load_nfl_defense_vs_position](loaders/other-2.md#load_nfl_defense_vs_position) | Release: nfl_defense_vs_position · asset … |
| [load_nfl_league_averages](loaders/other-2.md#load_nfl_league_averages) | Release: nfl_league_averages · asset … |
| [load_nfl_metric_curves](loaders/other-2.md#load_nfl_metric_curves) | Release: nfl_metric_curves · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nfl_metric_curves/metric_curves_{season}.parquet` |
| [load_nfl_receiving](loaders/other-2.md#load_nfl_receiving) | Release: nfl_receiving · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nfl_receiving/receiving_{season}.parquet` |
| [load_nfl_rolling_windows](loaders/other-2.md#load_nfl_rolling_windows) | Release: nfl_rolling_windows · asset … |
| [load_nfl_rushing](loaders/other-3.md#load_nfl_rushing) | Release: nfl_rushing · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nfl_rushing/rushing_{season}.parquet` |
| [load_nfl_futures](loaders/other-3.md#load_nfl_futures) | Release: espn_nfl_futures · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nfl_futures/futures_{season}.parquet` |
| [load_nfl_coaches](loaders/other-3.md#load_nfl_coaches) | Release: espn_nfl_coaches · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nfl_coaches/coaches_{season}.parquet` |
| [load_nfl_odds](loaders/other-3.md#load_nfl_odds) | Release: yahoo_nfl_odds · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/yahoo_nfl_odds/odds_{season}.parquet` |
| [load_nfl_yahoo_injuries](loaders/other-3.md#load_nfl_yahoo_injuries) | Release: yahoo_nfl_injuries · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/yahoo_nfl_injuries/injuries_{season}.parquet` |
| [load_nfl_transactions](loaders/other-3.md#load_nfl_transactions) | Release: yahoo_nfl_transactions · asset … |
| [load_nfl_paper_index_games](loaders/other-3.md#load_nfl_paper_index_games) | Release: nfl_paper_index_games · asset … |
| [load_nfl_event_odds](loaders/other-3.md#load_nfl_event_odds) | Release: espn_nfl_event_odds · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nfl_event_odds/event_odds_{season}.parquet` |
| [load_nfl_adjusted_breakdowns](loaders/other-3.md#load_nfl_adjusted_breakdowns) | Release: nfl_adjusted_breakdowns · asset … |
| [load_nfl_special_teams_phase](loaders/other-3.md#load_nfl_special_teams_phase) | Release: nfl_special_teams_phase · asset … |
| [load_nfl_passing](loaders/other-4.md#load_nfl_passing) | Release: nfl_passing · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nfl_passing/passing_{season}.parquet` |
| [load_nfl_play_participants](loaders/other-4.md#load_nfl_play_participants) | Release: espn_nfl_play_participants · asset … |
| [load_nfl_injury_report](loaders/other-4.md#load_nfl_injury_report) | Release: nfl_injuries · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nfl_injuries/injuries_{season}.parquet` |
| [load_nfl_game_officials](loaders/other-4.md#load_nfl_game_officials) | Release: nfl_officials · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nfl_officials/officials_{season}.parquet` |
