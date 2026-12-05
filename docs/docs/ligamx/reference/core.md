---
title: Liga MX — ESPN core API (v2)
sidebar_label: ESPN core API (v2)
description: "Liga MX — ESPN core API (v2) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 22
toc_max_heading_level: 2
---
# Liga MX — ESPN core API (v2)

`sportsdataverse.soccer.ligamx` — 82 endpoints.

## Game

| Function | Summary |
|---|---|
| [espn_ligamx_game_competition](core/game.md#espn_ligamx_game_competition) | Event competition. |
| [espn_ligamx_game_teams](core/game.md#espn_ligamx_game_teams) | Event competitors. |
| [espn_ligamx_game_team](core/game.md#espn_ligamx_game_team) | Event competitor. |
| [espn_ligamx_game_team_roster](core/game.md#espn_ligamx_game_team_roster) | Event competitor roster. |
| [espn_ligamx_game_team_linescores](core/game.md#espn_ligamx_game_team_linescores) | Event competitor linescores. |
| [espn_ligamx_game_team_statistics](core/game.md#espn_ligamx_game_team_statistics) | Event competitor statistics. |
| [espn_ligamx_game_team_record](core/game.md#espn_ligamx_game_team_record) | Event competitor record. |
| [espn_ligamx_game_team_leaders](core/game.md#espn_ligamx_game_team_leaders) | Event competitor leaders. |
| [espn_ligamx_game_odds](core/game.md#espn_ligamx_game_odds) | Event odds. |
| [espn_ligamx_game_probabilities](core/game.md#espn_ligamx_game_probabilities) | Event probabilities. |
| [espn_ligamx_game_plays](core/game.md#espn_ligamx_game_plays) | Event plays. |
| [espn_ligamx_game_play](core/game.md#espn_ligamx_game_play) | Event play. |
| [espn_ligamx_game_play_personnel](core/game.md#espn_ligamx_game_play_personnel) | Event play personnel. |
| [espn_ligamx_game_situation](core/game.md#espn_ligamx_game_situation) | Event situation. |
| [espn_ligamx_game_status](core/game.md#espn_ligamx_game_status) | Event status. |
| [espn_ligamx_game_officials](core/game.md#espn_ligamx_game_officials) | Event officials. |
| [espn_ligamx_game_broadcasts](core/game.md#espn_ligamx_game_broadcasts) | Event broadcasts. |
| [espn_ligamx_game_predictor](core/game.md#espn_ligamx_game_predictor) | Event predictor. |
| [espn_ligamx_game_powerindex](core/game.md#espn_ligamx_game_powerindex) | Event power index. |
| [espn_ligamx_game_propbets](core/game.md#espn_ligamx_game_propbets) | Event prop bets. |
| [espn_ligamx_game_leaders](core/game.md#espn_ligamx_game_leaders) | Event leaders. |
| [espn_ligamx_game_scoringplays](core/game.md#espn_ligamx_game_scoringplays) | Event scoring plays. |
| [espn_ligamx_game_official_detail](core/game.md#espn_ligamx_game_official_detail) | Event official detail. |

## Player

| Function | Summary |
|---|---|
| [espn_ligamx_players_index](core/player.md#espn_ligamx_players_index) | Athletes index. |
| [espn_ligamx_player_core](core/player.md#espn_ligamx_player_core) | Athlete core. |
| [espn_ligamx_player_career_stats](core/player.md#espn_ligamx_player_career_stats) | Athlete career stats. |
| [espn_ligamx_player_statisticslog](core/player.md#espn_ligamx_player_statisticslog) | Athlete statistics log. |
| [espn_ligamx_player_eventlog](core/player.md#espn_ligamx_player_eventlog) | Athlete eventlog. |
| [espn_ligamx_player_contracts](core/player.md#espn_ligamx_player_contracts) | Athlete contracts. |
| [espn_ligamx_player_awards](core/player.md#espn_ligamx_player_awards) | Athlete awards. |
| [espn_ligamx_player_seasons](core/player.md#espn_ligamx_player_seasons) | Athlete seasons. |
| [espn_ligamx_player_records](core/player.md#espn_ligamx_player_records) | Athlete records. |
| [espn_ligamx_player_injuries](core/player.md#espn_ligamx_player_injuries) | The injury reports ESPN currently lists for an athlete under one season, one row per report. It is not a history: ESPN normally lists only the latest report … |
| [espn_ligamx_player_notes](core/player.md#espn_ligamx_player_notes) | Athlete notes. |
| [espn_ligamx_player_vs_player](core/player.md#espn_ligamx_player_vs_player) | Athlete vs athlete. |

## Season

| Function | Summary |
|---|---|
| [espn_ligamx_season_pointer](core/season.md#espn_ligamx_season_pointer) | Season pointer. |
| [espn_ligamx_season_info](core/season.md#espn_ligamx_season_info) | Season info. |
| [espn_ligamx_season_types](core/season.md#espn_ligamx_season_types) | Season types. |
| [espn_ligamx_season_type](core/season.md#espn_ligamx_season_type) | Season type. |
| [espn_ligamx_season_group](core/season.md#espn_ligamx_season_group) | Season group. |
| [espn_ligamx_season_groups](core/season.md#espn_ligamx_season_groups) | Season groups. |
| [espn_ligamx_season_group_teams](core/season.md#espn_ligamx_season_group_teams) | Season group teams. |
| [espn_ligamx_season_group_children](core/season.md#espn_ligamx_season_group_children) | Season group children. |
| [espn_ligamx_season_type_leaders](core/season.md#espn_ligamx_season_type_leaders) | Season type leaders. |
| [espn_ligamx_season_type_corrections](core/season.md#espn_ligamx_season_type_corrections) | Season type corrections. |
| [espn_ligamx_season_weeks](core/season.md#espn_ligamx_season_weeks) | Season weeks. |
| [espn_ligamx_season_week](core/season.md#espn_ligamx_season_week) | Season week. |
| [espn_ligamx_season_week_powerindex](core/season.md#espn_ligamx_season_week_powerindex) | Season week power index. |
| [espn_ligamx_season_week_games](core/season.md#espn_ligamx_season_week_games) | Season week events. |
| [espn_ligamx_season_teams](core/season.md#espn_ligamx_season_teams) | Season teams. |
| [espn_ligamx_season_team](core/season.md#espn_ligamx_season_team) | Season team. |
| [espn_ligamx_season_players](core/season.md#espn_ligamx_season_players) | Season athletes. |
| [espn_ligamx_season_coaches](core/season.md#espn_ligamx_season_coaches) | Season coaches. |
| [espn_ligamx_season_draft](core/season.md#espn_ligamx_season_draft) | Season draft. |
| [espn_ligamx_season_draft_round_picks](core/season.md#espn_ligamx_season_draft_round_picks) | Season draft round picks. |
| [espn_ligamx_season_futures](core/season.md#espn_ligamx_season_futures) | Season futures. |
| [espn_ligamx_season_freeagents](core/season.md#espn_ligamx_season_freeagents) | Season free agents. |
| [espn_ligamx_season_powerindex](core/season.md#espn_ligamx_season_powerindex) | Season power index. |
| [espn_ligamx_season_powerindex_leaders](core/season.md#espn_ligamx_season_powerindex_leaders) | Season power index leaders. |
| [espn_ligamx_season_awards](core/season.md#espn_ligamx_season_awards) | Season awards. |

## Other

| Function | Summary |
|---|---|
| [espn_ligamx_league_root](core/other.md#espn_ligamx_league_root) | League root. |
| [espn_ligamx_seasons](core/other.md#espn_ligamx_seasons) | Seasons. |
| [espn_ligamx_games](core/other.md#espn_ligamx_games) | Events. |
| [espn_ligamx_game](core/other.md#espn_ligamx_game) | Event. |
| [espn_ligamx_teams_core](core/other.md#espn_ligamx_teams_core) | Teams core. |
| [espn_ligamx_team_core](core/other.md#espn_ligamx_team_core) | Team core. |
| [espn_ligamx_venues](core/other.md#espn_ligamx_venues) | Venues. |
| [espn_ligamx_venue](core/other.md#espn_ligamx_venue) | Venue. |
| [espn_ligamx_franchises](core/other.md#espn_ligamx_franchises) | Franchises. |
| [espn_ligamx_franchise](core/other.md#espn_ligamx_franchise) | Franchise. |
| [espn_ligamx_coach](core/other.md#espn_ligamx_coach) | Coach. |
| [espn_ligamx_coach_record](core/other.md#espn_ligamx_coach_record) | Coach record. |
| [espn_ligamx_coach_season](core/other.md#espn_ligamx_coach_season) | Coach season. |
| [espn_ligamx_positions](core/other.md#espn_ligamx_positions) | Positions. |
| [espn_ligamx_position](core/other.md#espn_ligamx_position) | Position. |
| [espn_ligamx_tournaments](core/other.md#espn_ligamx_tournaments) | Tournaments. |
| [espn_ligamx_awards](core/other.md#espn_ligamx_awards) | Awards. |
| [espn_ligamx_award](core/other.md#espn_ligamx_award) | Award. |
| [espn_ligamx_standings_core](core/other.md#espn_ligamx_standings_core) | Standings core. |
| [espn_ligamx_leaders_core](core/other.md#espn_ligamx_leaders_core) | All-time league leaders. ESPN ignores `season` here (nba with and without `season=2015` returned the same career totals, 2026-11-17). |
| [espn_ligamx_league_notes](core/other.md#espn_ligamx_league_notes) | League notes. |
| [espn_ligamx_talentpicks](core/other.md#espn_ligamx_talentpicks) | Talentpicks. |
