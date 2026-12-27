---
title: Bundesliga — ESPN core API (v2)
sidebar_label: ESPN core API (v2)
description: "Bundesliga — ESPN core API (v2) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 22
toc_max_heading_level: 2
---
# Bundesliga — ESPN core API (v2)

`sportsdataverse.soccer.bundesliga` — 84 endpoints.

## Game

| Function | Summary |
|---|---|
| [espn_bundesliga_game_competition](core/game.md#espn_bundesliga_game_competition) | Event competition. |
| [espn_bundesliga_game_teams](core/game.md#espn_bundesliga_game_teams) | Event competitors. |
| [espn_bundesliga_game_team](core/game.md#espn_bundesliga_game_team) | Event competitor. |
| [espn_bundesliga_game_team_roster](core/game.md#espn_bundesliga_game_team_roster) | Event competitor roster. |
| [espn_bundesliga_game_team_linescores](core/game.md#espn_bundesliga_game_team_linescores) | Event competitor linescores. |
| [espn_bundesliga_game_team_statistics](core/game.md#espn_bundesliga_game_team_statistics) | Event competitor statistics. |
| [espn_bundesliga_game_team_record](core/game.md#espn_bundesliga_game_team_record) | A team's records going into one game (overall, home, road, ...): one row per record. |
| [espn_bundesliga_game_team_leaders](core/game.md#espn_bundesliga_game_team_leaders) | Event competitor leaders. |
| [espn_bundesliga_game_odds](core/game.md#espn_bundesliga_game_odds) | Event odds. |
| [espn_bundesliga_game_probabilities](core/game.md#espn_bundesliga_game_probabilities) | Event probabilities. |
| [espn_bundesliga_game_plays](core/game.md#espn_bundesliga_game_plays) | Event plays. |
| [espn_bundesliga_game_play](core/game.md#espn_bundesliga_game_play) | Event play. |
| [espn_bundesliga_game_play_personnel](core/game-2.md#espn_bundesliga_game_play_personnel) | Event play personnel. |
| [espn_bundesliga_game_situation](core/game-2.md#espn_bundesliga_game_situation) | Event situation. |
| [espn_bundesliga_game_status](core/game-2.md#espn_bundesliga_game_status) | Event status. |
| [espn_bundesliga_game_officials](core/game-2.md#espn_bundesliga_game_officials) | Event officials. |
| [espn_bundesliga_game_broadcasts](core/game-2.md#espn_bundesliga_game_broadcasts) | Event broadcasts. |
| [espn_bundesliga_game_predictor](core/game-2.md#espn_bundesliga_game_predictor) | Event predictor. |
| [espn_bundesliga_game_powerindex](core/game-2.md#espn_bundesliga_game_powerindex) | Event power index. |
| [espn_bundesliga_game_propbets](core/game-2.md#espn_bundesliga_game_propbets) | One sportsbook's team and game prop bets for one game: one row per prop. |
| [espn_bundesliga_game_leaders](core/game-2.md#espn_bundesliga_game_leaders) | One game's statistical leaders by category (passing, rushing, ...): one row per category and leader. |
| [espn_bundesliga_game_scoringplays](core/game-2.md#espn_bundesliga_game_scoringplays) | Deprecated, removed in 0.4.0; use `espn_bundesliga_summary` instead. ESPN answers this event route with HTTP 404. |
| [espn_bundesliga_game_official_detail](core/game-2.md#espn_bundesliga_game_official_detail) | Event official detail. |

## League

| Function | Summary |
|---|---|
| [espn_bundesliga_league_root](core/league.md#espn_bundesliga_league_root) | League root. |
| [espn_bundesliga_league_calendar](core/league.md#espn_bundesliga_league_calendar) | The league's current-season calendar: the dates ESPN lists (game days by default) and its season types and weeks. |
| [espn_bundesliga_league_notes](core/league.md#espn_bundesliga_league_notes) | Deprecated, removed in 0.4.0. ESPN answers this league route with no notes. |

## Player

| Function | Summary |
|---|---|
| [espn_bundesliga_players_index](core/player.md#espn_bundesliga_players_index) | Athletes index. |
| [espn_bundesliga_player_core](core/player.md#espn_bundesliga_player_core) | Athlete core. |
| [espn_bundesliga_player_career_stats](core/player.md#espn_bundesliga_player_career_stats) | Athlete career stats. |
| [espn_bundesliga_player_statisticslog](core/player.md#espn_bundesliga_player_statisticslog) | Athlete statistics log. |
| [espn_bundesliga_player_eventlog](core/player.md#espn_bundesliga_player_eventlog) | Athlete eventlog. |
| [espn_bundesliga_player_contracts](core/player.md#espn_bundesliga_player_contracts) | Athlete contracts. |
| [espn_bundesliga_player_awards](core/player.md#espn_bundesliga_player_awards) | Athlete awards. |
| [espn_bundesliga_player_seasons](core/player.md#espn_bundesliga_player_seasons) | Athlete seasons. |
| [espn_bundesliga_player_records](core/player.md#espn_bundesliga_player_records) | Deprecated, removed in 0.4.0. ESPN answers this athlete route with no records. |
| [espn_bundesliga_player_injuries](core/player.md#espn_bundesliga_player_injuries) | The injury reports ESPN currently lists for an athlete under one season, one row per report. It is not a history: ESPN normally lists only the latest report … |
| [espn_bundesliga_player_notes](core/player.md#espn_bundesliga_player_notes) | Deprecated, removed in 0.4.0. ESPN answers this athlete route with HTTP 404. |
| [espn_bundesliga_player_vs_player](core/player.md#espn_bundesliga_player_vs_player) | Athlete vs athlete. |

## Season

| Function | Summary |
|---|---|
| [espn_bundesliga_season_pointer](core/season.md#espn_bundesliga_season_pointer) | Season pointer. |
| [espn_bundesliga_season_info](core/season.md#espn_bundesliga_season_info) | Season info. |
| [espn_bundesliga_season_types](core/season.md#espn_bundesliga_season_types) | Season types. |
| [espn_bundesliga_season_type](core/season.md#espn_bundesliga_season_type) | Season type. |
| [espn_bundesliga_season_group](core/season.md#espn_bundesliga_season_group) | Season group. |
| [espn_bundesliga_season_groups](core/season.md#espn_bundesliga_season_groups) | Season groups. |
| [espn_bundesliga_season_group_teams](core/season.md#espn_bundesliga_season_group_teams) | Season group teams. |
| [espn_bundesliga_season_group_children](core/season.md#espn_bundesliga_season_group_children) | Season group children. |
| [espn_bundesliga_season_type_leaders](core/season.md#espn_bundesliga_season_type_leaders) | Season type leaders. |
| [espn_bundesliga_season_type_corrections](core/season.md#espn_bundesliga_season_type_corrections) | Season type corrections. |
| [espn_bundesliga_season_weeks](core/season.md#espn_bundesliga_season_weeks) | Season weeks. |
| [espn_bundesliga_season_week](core/season.md#espn_bundesliga_season_week) | Season week. |
| [espn_bundesliga_season_week_powerindex](core/season.md#espn_bundesliga_season_week_powerindex) | Season week power index. |
| [espn_bundesliga_season_week_games](core/season.md#espn_bundesliga_season_week_games) | Season week events. |
| [espn_bundesliga_season_teams](core/season.md#espn_bundesliga_season_teams) | Season teams. |
| [espn_bundesliga_season_team](core/season.md#espn_bundesliga_season_team) | Season team. |
| [espn_bundesliga_season_players](core/season.md#espn_bundesliga_season_players) | Season athletes. |
| [espn_bundesliga_season_coaches](core/season.md#espn_bundesliga_season_coaches) | Season coaches. |
| [espn_bundesliga_season_draft](core/season.md#espn_bundesliga_season_draft) | Season draft. |
| [espn_bundesliga_season_draft_rounds](core/season.md#espn_bundesliga_season_draft_rounds) | Every pick of one season's draft, round by round: one row per pick. |
| [espn_bundesliga_season_draft_round_picks](core/season.md#espn_bundesliga_season_draft_round_picks) | Deprecated, removed in 0.4.0; use `espn_bundesliga_season_draft_rounds` instead. ESPN answers this draft route with HTTP 404. |
| [espn_bundesliga_season_futures](core/season.md#espn_bundesliga_season_futures) | Season futures. |
| [espn_bundesliga_season_freeagents](core/season.md#espn_bundesliga_season_freeagents) | Deprecated, removed in 0.4.0; use `espn_bundesliga_transactions` instead. ESPN answers this season route with no free agents. |
| [espn_bundesliga_season_powerindex](core/season-2.md#espn_bundesliga_season_powerindex) | Season power index. |
| [espn_bundesliga_season_powerindex_leaders](core/season-2.md#espn_bundesliga_season_powerindex_leaders) | Season power index leaders. |
| [espn_bundesliga_season_awards](core/season-2.md#espn_bundesliga_season_awards) | Season awards. |

## Other

| Function | Summary |
|---|---|
| [espn_bundesliga_seasons](core/other.md#espn_bundesliga_seasons) | Seasons. |
| [espn_bundesliga_games](core/other.md#espn_bundesliga_games) | Events. |
| [espn_bundesliga_game](core/other.md#espn_bundesliga_game) | Event. |
| [espn_bundesliga_teams_core](core/other.md#espn_bundesliga_teams_core) | Teams core. |
| [espn_bundesliga_team_core](core/other.md#espn_bundesliga_team_core) | Team core. |
| [espn_bundesliga_venues](core/other.md#espn_bundesliga_venues) | Venues. |
| [espn_bundesliga_venue](core/other.md#espn_bundesliga_venue) | Venue. |
| [espn_bundesliga_franchises](core/other.md#espn_bundesliga_franchises) | Franchises. |
| [espn_bundesliga_franchise](core/other.md#espn_bundesliga_franchise) | Franchise. |
| [espn_bundesliga_coach](core/other.md#espn_bundesliga_coach) | Coach. |
| [espn_bundesliga_coach_record](core/other.md#espn_bundesliga_coach_record) | Coach record. |
| [espn_bundesliga_coach_season](core/other.md#espn_bundesliga_coach_season) | One coach's season with one team: team, experience and record links, one row. |
| [espn_bundesliga_positions](core/other.md#espn_bundesliga_positions) | Positions. |
| [espn_bundesliga_position](core/other.md#espn_bundesliga_position) | Position. |
| [espn_bundesliga_tournaments](core/other.md#espn_bundesliga_tournaments) | Tournaments. |
| [espn_bundesliga_awards](core/other.md#espn_bundesliga_awards) | Awards. |
| [espn_bundesliga_award](core/other.md#espn_bundesliga_award) | Award. |
| [espn_bundesliga_standings_core](core/other.md#espn_bundesliga_standings_core) | Standings core. |
| [espn_bundesliga_leaders_core](core/other.md#espn_bundesliga_leaders_core) | All-time league leaders. ESPN ignores `season` here (nba with and without `season=2015` returned the same career totals, 2026-11-17). |
| [espn_bundesliga_talentpicks](core/other.md#espn_bundesliga_talentpicks) | Talentpicks. |
