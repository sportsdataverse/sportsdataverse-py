---
title: CFL — ESPN core API (v2)
sidebar_label: ESPN core API (v2)
description: "CFL — ESPN core API (v2) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 22
toc_max_heading_level: 2
---
# CFL — ESPN core API (v2)

`sportsdataverse.football.cfl` — 82 endpoints.

## Game

| Function | Summary |
|---|---|
| [espn_cfl_game_competition](core/game.md#espn_cfl_game_competition) | Event competition. |
| [espn_cfl_game_teams](core/game.md#espn_cfl_game_teams) | Event competitors. |
| [espn_cfl_game_team](core/game.md#espn_cfl_game_team) | Event competitor. |
| [espn_cfl_game_team_roster](core/game.md#espn_cfl_game_team_roster) | Event competitor roster. |
| [espn_cfl_game_team_linescores](core/game.md#espn_cfl_game_team_linescores) | Event competitor linescores. |
| [espn_cfl_game_team_statistics](core/game.md#espn_cfl_game_team_statistics) | Event competitor statistics. |
| [espn_cfl_game_team_record](core/game.md#espn_cfl_game_team_record) | Event competitor record. |
| [espn_cfl_game_team_leaders](core/game.md#espn_cfl_game_team_leaders) | Event competitor leaders. |
| [espn_cfl_game_odds](core/game.md#espn_cfl_game_odds) | Event odds. |
| [espn_cfl_game_probabilities](core/game.md#espn_cfl_game_probabilities) | Event probabilities. |
| [espn_cfl_game_plays](core/game.md#espn_cfl_game_plays) | Event plays. |
| [espn_cfl_game_play](core/game.md#espn_cfl_game_play) | Event play. |
| [espn_cfl_game_play_personnel](core/game.md#espn_cfl_game_play_personnel) | Event play personnel. |
| [espn_cfl_game_situation](core/game.md#espn_cfl_game_situation) | Event situation. |
| [espn_cfl_game_status](core/game.md#espn_cfl_game_status) | Event status. |
| [espn_cfl_game_officials](core/game.md#espn_cfl_game_officials) | Event officials. |
| [espn_cfl_game_broadcasts](core/game.md#espn_cfl_game_broadcasts) | Event broadcasts. |
| [espn_cfl_game_predictor](core/game.md#espn_cfl_game_predictor) | Event predictor. |
| [espn_cfl_game_powerindex](core/game.md#espn_cfl_game_powerindex) | Event power index. |
| [espn_cfl_game_propbets](core/game.md#espn_cfl_game_propbets) | Event prop bets. |
| [espn_cfl_game_leaders](core/game.md#espn_cfl_game_leaders) | Event leaders. |
| [espn_cfl_game_scoringplays](core/game.md#espn_cfl_game_scoringplays) | Event scoring plays. |
| [espn_cfl_game_official_detail](core/game.md#espn_cfl_game_official_detail) | Event official detail. |

## Player

| Function | Summary |
|---|---|
| [espn_cfl_players_index](core/player.md#espn_cfl_players_index) | Athletes index. |
| [espn_cfl_player_core](core/player.md#espn_cfl_player_core) | Athlete core. |
| [espn_cfl_player_career_stats](core/player.md#espn_cfl_player_career_stats) | Athlete career stats. |
| [espn_cfl_player_statisticslog](core/player.md#espn_cfl_player_statisticslog) | Athlete statistics log. |
| [espn_cfl_player_eventlog](core/player.md#espn_cfl_player_eventlog) | Athlete eventlog. |
| [espn_cfl_player_contracts](core/player.md#espn_cfl_player_contracts) | Athlete contracts. |
| [espn_cfl_player_awards](core/player.md#espn_cfl_player_awards) | Athlete awards. |
| [espn_cfl_player_seasons](core/player.md#espn_cfl_player_seasons) | Athlete seasons. |
| [espn_cfl_player_records](core/player.md#espn_cfl_player_records) | Athlete records. |
| [espn_cfl_player_injuries](core/player.md#espn_cfl_player_injuries) | The injury reports ESPN currently lists for an athlete under one season, one row per report. It is not a history: ESPN normally lists only the latest report … |
| [espn_cfl_player_notes](core/player.md#espn_cfl_player_notes) | Athlete notes. |
| [espn_cfl_player_vs_player](core/player.md#espn_cfl_player_vs_player) | Athlete vs athlete. |

## Season

| Function | Summary |
|---|---|
| [espn_cfl_season_pointer](core/season.md#espn_cfl_season_pointer) | Season pointer. |
| [espn_cfl_season_info](core/season.md#espn_cfl_season_info) | Season info. |
| [espn_cfl_season_types](core/season.md#espn_cfl_season_types) | Season types. |
| [espn_cfl_season_type](core/season.md#espn_cfl_season_type) | Season type. |
| [espn_cfl_season_group](core/season.md#espn_cfl_season_group) | Season group. |
| [espn_cfl_season_groups](core/season.md#espn_cfl_season_groups) | Season groups. |
| [espn_cfl_season_group_teams](core/season.md#espn_cfl_season_group_teams) | Season group teams. |
| [espn_cfl_season_group_children](core/season.md#espn_cfl_season_group_children) | Season group children. |
| [espn_cfl_season_type_leaders](core/season.md#espn_cfl_season_type_leaders) | Season type leaders. |
| [espn_cfl_season_type_corrections](core/season.md#espn_cfl_season_type_corrections) | Season type corrections. |
| [espn_cfl_season_weeks](core/season.md#espn_cfl_season_weeks) | Season weeks. |
| [espn_cfl_season_week](core/season.md#espn_cfl_season_week) | Season week. |
| [espn_cfl_season_week_powerindex](core/season.md#espn_cfl_season_week_powerindex) | Season week power index. |
| [espn_cfl_season_week_games](core/season.md#espn_cfl_season_week_games) | Season week events. |
| [espn_cfl_season_teams](core/season.md#espn_cfl_season_teams) | Season teams. |
| [espn_cfl_season_team](core/season.md#espn_cfl_season_team) | Season team. |
| [espn_cfl_season_players](core/season.md#espn_cfl_season_players) | Season athletes. |
| [espn_cfl_season_coaches](core/season.md#espn_cfl_season_coaches) | Season coaches. |
| [espn_cfl_season_draft](core/season.md#espn_cfl_season_draft) | Season draft. |
| [espn_cfl_season_draft_round_picks](core/season.md#espn_cfl_season_draft_round_picks) | Season draft round picks. |
| [espn_cfl_season_futures](core/season.md#espn_cfl_season_futures) | Season futures. |
| [espn_cfl_season_freeagents](core/season.md#espn_cfl_season_freeagents) | Season free agents. |
| [espn_cfl_season_powerindex](core/season.md#espn_cfl_season_powerindex) | Season power index. |
| [espn_cfl_season_powerindex_leaders](core/season.md#espn_cfl_season_powerindex_leaders) | Season power index leaders. |
| [espn_cfl_season_awards](core/season.md#espn_cfl_season_awards) | Season awards. |

## Other

| Function | Summary |
|---|---|
| [espn_cfl_league_root](core/other.md#espn_cfl_league_root) | League root. |
| [espn_cfl_seasons](core/other.md#espn_cfl_seasons) | Seasons. |
| [espn_cfl_games](core/other.md#espn_cfl_games) | Events. |
| [espn_cfl_game](core/other.md#espn_cfl_game) | Event. |
| [espn_cfl_teams_core](core/other.md#espn_cfl_teams_core) | Teams core. |
| [espn_cfl_team_core](core/other.md#espn_cfl_team_core) | Team core. |
| [espn_cfl_venues](core/other.md#espn_cfl_venues) | Venues. |
| [espn_cfl_venue](core/other.md#espn_cfl_venue) | Venue. |
| [espn_cfl_franchises](core/other.md#espn_cfl_franchises) | Franchises. |
| [espn_cfl_franchise](core/other.md#espn_cfl_franchise) | Franchise. |
| [espn_cfl_coach](core/other.md#espn_cfl_coach) | Coach. |
| [espn_cfl_coach_record](core/other.md#espn_cfl_coach_record) | Coach record. |
| [espn_cfl_coach_season](core/other.md#espn_cfl_coach_season) | Coach season. |
| [espn_cfl_positions](core/other.md#espn_cfl_positions) | Positions. |
| [espn_cfl_position](core/other.md#espn_cfl_position) | Position. |
| [espn_cfl_tournaments](core/other.md#espn_cfl_tournaments) | Tournaments. |
| [espn_cfl_awards](core/other.md#espn_cfl_awards) | Awards. |
| [espn_cfl_award](core/other.md#espn_cfl_award) | Award. |
| [espn_cfl_standings_core](core/other.md#espn_cfl_standings_core) | Standings core. |
| [espn_cfl_leaders_core](core/other.md#espn_cfl_leaders_core) | All-time league leaders. ESPN ignores `season` here (nba with and without `season=2015` returned the same career totals, 2026-11-17). |
| [espn_cfl_league_notes](core/other.md#espn_cfl_league_notes) | League notes. |
| [espn_cfl_talentpicks](core/other.md#espn_cfl_talentpicks) | Talentpicks. |
