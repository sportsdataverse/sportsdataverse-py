---
title: College baseball — additional Python functions
sidebar_label: Additional functions
description: "College baseball — additional Python functions — additional functions in sdv-py, the SportsDataverse Python package."
sidebar_position: 50
---
# College baseball — additional Python functions

Hand-written wrappers, loaders, and helpers in `sportsdataverse.baseball.college_baseball` that are not
generated API-endpoint wrappers (those have their own reference pages).

## ESPN

| Function | Summary |
|---|---|
| [espn_college_baseball_game_all](additional/espn.md#espn_college_baseball_game_all) | Pull one college baseball game's play-by-play, team box and player box from one ESPN request. |
| [espn_college_baseball_game_player_box](additional/espn.md#espn_college_baseball_game_player_box) | Pull every stat ESPN keeps for one player in one college baseball game, one row per stat. |
| [espn_college_baseball_game_team_records](additional/espn.md#espn_college_baseball_game_team_records) | Pull the win-loss records ESPN attaches to one team in one college baseball game. |
| [espn_college_baseball_game_team_roster_entry](additional/espn.md#espn_college_baseball_game_team_roster_entry) | Pull one player's roster entry for one college baseball game: starter, active, period entered. |
| [espn_college_baseball_game_team_score](additional/espn.md#espn_college_baseball_game_team_score) | Pull one team's score in one college baseball game. |
| [espn_college_baseball_pbp](additional/espn.md#espn_college_baseball_pbp) | Pull one college baseball game's play-by-play from ESPN's `summary` endpoint. |
| [espn_college_baseball_player_box](additional/espn.md#espn_college_baseball_player_box) | Pull one college baseball game's player box score from ESPN's `summary` endpoint. |
| [espn_college_baseball_season_ranking](additional/espn.md#espn_college_baseball_season_ranking) | List the weekly editions of one college baseball ranking. |
| [espn_college_baseball_season_rankings](additional/espn.md#espn_college_baseball_season_rankings) | List the college baseball rankings ESPN keeps for one season. |
| [espn_college_baseball_team_box](additional/espn.md#espn_college_baseball_team_box) | Pull one college baseball game's team box score from ESPN's `summary` endpoint. |
| [espn_college_baseball_team_record_detail](additional/espn.md#espn_college_baseball_team_record_detail) | Pull every statistic of one college baseball team's record for one season. |
| [espn_college_baseball_team_season_profile](additional/espn.md#espn_college_baseball_team_season_profile) | Pull one college baseball team as ESPN describes it for one season. |
| [espn_college_baseball_team_season_roster](additional/espn.md#espn_college_baseball_team_season_roster) | List the athletes ESPN keeps for one college baseball team in one season. |
| [espn_college_baseball_team_season_statistics](additional/espn.md#espn_college_baseball_team_season_statistics) | Pull one college baseball team's season statistics, one row per statistic. |
| [espn_college_baseball_teams](additional/espn.md#espn_college_baseball_teams) | List every college baseball team in ESPN's directory. |
| [espn_college_baseball_week_ranking](additional/espn.md#espn_college_baseball_week_ranking) | Pull one weekly edition of one college baseball ranking: the teams in order. |
| [espn_college_baseball_week_rankings](additional/espn.md#espn_college_baseball_week_rankings) | List the college baseball rankings ESPN keeps for one week. |

## stats.ncaa.org

| Function | Summary |
|---|---|
| [college_baseball_re24](additional/stats-ncaa-org.md#college_baseball_re24) | see the core function's Returns table. |
| [college_baseball_state](additional/stats-ncaa-org.md#college_baseball_state) | see the core function's Returns table. |
| [college_baseball_wpa](additional/stats-ncaa-org.md#college_baseball_wpa) | see the core function's Returns table. |

## Play-by-play processing

| Function | Summary |
|---|---|
| [decompose_college_baseball_plays](additional/play-by-play-processing.md#decompose_college_baseball_plays) | Decompose pre-extracted play rows into the full `PBP_SCHEMA` frame. |
