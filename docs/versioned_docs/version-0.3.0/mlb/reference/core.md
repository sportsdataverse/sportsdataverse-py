---
title: MLB — ESPN core API (v2)
sidebar_label: ESPN core API (v2)
description: "MLB — ESPN core API (v2) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 22
toc_max_heading_level: 2
---
# MLB — ESPN core API (v2)

`sportsdataverse.mlb` — 85 endpoints.

## Game

| Function | Summary |
|---|---|
| [espn_mlb_game_competition](core/game.md#espn_mlb_game_competition) | Event competition. |
| [espn_mlb_game_teams](core/game.md#espn_mlb_game_teams) | Event competitors. |
| [espn_mlb_game_team](core/game.md#espn_mlb_game_team) | Event competitor. |
| [espn_mlb_game_team_roster](core/game.md#espn_mlb_game_team_roster) | Event competitor roster. |
| [espn_mlb_game_team_linescores](core/game.md#espn_mlb_game_team_linescores) | Event competitor linescores. |
| [espn_mlb_game_team_statistics](core/game.md#espn_mlb_game_team_statistics) | Event competitor statistics. |
| [espn_mlb_game_team_record](core/game.md#espn_mlb_game_team_record) | A team's records going into one game (overall, home, road, ...): one row per record. |
| [espn_mlb_game_team_leaders](core/game.md#espn_mlb_game_team_leaders) | Event competitor leaders. |
| [espn_mlb_game_odds](core/game.md#espn_mlb_game_odds) | Event odds. |
| [espn_mlb_game_probabilities](core/game.md#espn_mlb_game_probabilities) | Event probabilities. |
| [espn_mlb_game_plays](core/game.md#espn_mlb_game_plays) | Event plays. |
| [espn_mlb_game_play](core/game.md#espn_mlb_game_play) | Event play. |
| [espn_mlb_game_play_personnel](core/game-2.md#espn_mlb_game_play_personnel) | Event play personnel. |
| [espn_mlb_game_situation](core/game-2.md#espn_mlb_game_situation) | Event situation. |
| [espn_mlb_game_status](core/game-2.md#espn_mlb_game_status) | Event status. |
| [espn_mlb_game_officials](core/game-2.md#espn_mlb_game_officials) | Event officials. |
| [espn_mlb_game_broadcasts](core/game-2.md#espn_mlb_game_broadcasts) | Event broadcasts. |
| [espn_mlb_game_predictor](core/game-2.md#espn_mlb_game_predictor) | Event predictor. |
| [espn_mlb_game_powerindex](core/game-2.md#espn_mlb_game_powerindex) | Event power index. |
| [espn_mlb_game_propbets](core/game-2.md#espn_mlb_game_propbets) | One sportsbook's team and game prop bets for one game: one row per prop. |
| [espn_mlb_game_leaders](core/game-2.md#espn_mlb_game_leaders) | One game's statistical leaders by category (passing, rushing, ...): one row per category and leader. |
| [espn_mlb_game_scoringplays](core/game-2.md#espn_mlb_game_scoringplays) | Deprecated, removed in 0.4.0; use `espn_mlb_summary` instead. ESPN answers this event route with HTTP 404. |
| [espn_mlb_game_official_detail](core/game-2.md#espn_mlb_game_official_detail) | Event official detail. |

## League

| Function | Summary |
|---|---|
| [espn_mlb_league_root](core/league.md#espn_mlb_league_root) | League root. |
| [espn_mlb_league_calendar](core/league.md#espn_mlb_league_calendar) | The league's current-season calendar: the dates ESPN lists (game days by default) and its season types and weeks. |
| [espn_mlb_league_notes](core/league.md#espn_mlb_league_notes) | Deprecated, removed in 0.4.0. ESPN answers this league route with no notes. |

## Player

| Function | Summary |
|---|---|
| [espn_mlb_players_index](core/player.md#espn_mlb_players_index) | Athletes index. |
| [espn_mlb_player_core](core/player.md#espn_mlb_player_core) | Athlete core. |
| [espn_mlb_player_career_stats](core/player.md#espn_mlb_player_career_stats) | Athlete career stats. |
| [espn_mlb_player_statisticslog](core/player.md#espn_mlb_player_statisticslog) | Athlete statistics log. |
| [espn_mlb_player_eventlog](core/player.md#espn_mlb_player_eventlog) | Athlete eventlog. |
| [espn_mlb_player_contracts](core/player.md#espn_mlb_player_contracts) | Athlete contracts. |
| [espn_mlb_player_awards](core/player.md#espn_mlb_player_awards) | Athlete awards. |
| [espn_mlb_player_seasons](core/player.md#espn_mlb_player_seasons) | Athlete seasons. |
| [espn_mlb_player_records](core/player.md#espn_mlb_player_records) | Deprecated, removed in 0.4.0. ESPN answers this athlete route with no records. |
| [espn_mlb_player_injuries](core/player.md#espn_mlb_player_injuries) | The injury reports ESPN currently lists for an athlete under one season, one row per report. It is not a history: ESPN normally lists only the latest report … |
| [espn_mlb_player_notes](core/player.md#espn_mlb_player_notes) | Deprecated, removed in 0.4.0. ESPN answers this athlete route with HTTP 404. |
| [espn_mlb_player_vs_player](core/player.md#espn_mlb_player_vs_player) | Athlete vs athlete. |
| [espn_mlb_player_hotzones](core/player.md#espn_mlb_player_hotzones) | Athlete hot zones. |

## Season

| Function | Summary |
|---|---|
| [espn_mlb_season_pointer](core/season.md#espn_mlb_season_pointer) | Season pointer. |
| [espn_mlb_season_info](core/season.md#espn_mlb_season_info) | Season info. |
| [espn_mlb_season_types](core/season.md#espn_mlb_season_types) | Season types. |
| [espn_mlb_season_type](core/season.md#espn_mlb_season_type) | Season type. |
| [espn_mlb_season_group](core/season.md#espn_mlb_season_group) | Season group. |
| [espn_mlb_season_groups](core/season.md#espn_mlb_season_groups) | Season groups. |
| [espn_mlb_season_group_teams](core/season.md#espn_mlb_season_group_teams) | Season group teams. |
| [espn_mlb_season_group_children](core/season.md#espn_mlb_season_group_children) | Season group children. |
| [espn_mlb_season_type_leaders](core/season.md#espn_mlb_season_type_leaders) | Season type leaders. |
| [espn_mlb_season_type_corrections](core/season.md#espn_mlb_season_type_corrections) | Season type corrections. |
| [espn_mlb_season_weeks](core/season.md#espn_mlb_season_weeks) | Season weeks. |
| [espn_mlb_season_week](core/season.md#espn_mlb_season_week) | Season week. |
| [espn_mlb_season_week_powerindex](core/season.md#espn_mlb_season_week_powerindex) | Season week power index. |
| [espn_mlb_season_week_games](core/season.md#espn_mlb_season_week_games) | Season week events. |
| [espn_mlb_season_teams](core/season.md#espn_mlb_season_teams) | Season teams. |
| [espn_mlb_season_team](core/season.md#espn_mlb_season_team) | Season team. |
| [espn_mlb_season_players](core/season.md#espn_mlb_season_players) | Season athletes. |
| [espn_mlb_season_coaches](core/season.md#espn_mlb_season_coaches) | Season coaches. |
| [espn_mlb_season_draft](core/season.md#espn_mlb_season_draft) | Season draft. |
| [espn_mlb_season_draft_rounds](core/season.md#espn_mlb_season_draft_rounds) | Every pick of one season's draft, round by round: one row per pick. |
| [espn_mlb_season_draft_round_picks](core/season.md#espn_mlb_season_draft_round_picks) | Deprecated, removed in 0.4.0; use `espn_mlb_season_draft_rounds` instead. ESPN answers this draft route with HTTP 404. |
| [espn_mlb_season_futures](core/season.md#espn_mlb_season_futures) | Season futures. |
| [espn_mlb_season_freeagents](core/season.md#espn_mlb_season_freeagents) | Deprecated, removed in 0.4.0; use `espn_mlb_transactions` instead. ESPN answers this season route with no free agents. |
| [espn_mlb_season_powerindex](core/season-2.md#espn_mlb_season_powerindex) | Season power index. |
| [espn_mlb_season_powerindex_leaders](core/season-2.md#espn_mlb_season_powerindex_leaders) | Season power index leaders. |
| [espn_mlb_season_awards](core/season-2.md#espn_mlb_season_awards) | Season awards. |

## Other

| Function | Summary |
|---|---|
| [espn_mlb_seasons](core/other.md#espn_mlb_seasons) | Seasons. |
| [espn_mlb_games](core/other.md#espn_mlb_games) | Events. |
| [espn_mlb_game](core/other.md#espn_mlb_game) | Event. |
| [espn_mlb_teams_core](core/other.md#espn_mlb_teams_core) | Teams core. |
| [espn_mlb_team_core](core/other.md#espn_mlb_team_core) | Team core. |
| [espn_mlb_venues](core/other.md#espn_mlb_venues) | Venues. |
| [espn_mlb_venue](core/other.md#espn_mlb_venue) | Venue. |
| [espn_mlb_franchises](core/other.md#espn_mlb_franchises) | Franchises. |
| [espn_mlb_franchise](core/other.md#espn_mlb_franchise) | Franchise. |
| [espn_mlb_coach](core/other.md#espn_mlb_coach) | Coach. |
| [espn_mlb_coach_record](core/other.md#espn_mlb_coach_record) | Coach record. |
| [espn_mlb_coach_season](core/other.md#espn_mlb_coach_season) | One coach's season with one team: team, experience and record links, one row. |
| [espn_mlb_positions](core/other.md#espn_mlb_positions) | Positions. |
| [espn_mlb_position](core/other.md#espn_mlb_position) | Position. |
| [espn_mlb_tournaments](core/other.md#espn_mlb_tournaments) | Tournaments. |
| [espn_mlb_awards](core/other.md#espn_mlb_awards) | Awards. |
| [espn_mlb_award](core/other.md#espn_mlb_award) | Award. |
| [espn_mlb_standings_core](core/other.md#espn_mlb_standings_core) | Standings core. |
| [espn_mlb_leaders_core](core/other.md#espn_mlb_leaders_core) | All-time league leaders. ESPN ignores `season` here (nba with and without `season=2015` returned the same career totals, 2026-11-17). |
| [espn_mlb_talentpicks](core/other.md#espn_mlb_talentpicks) | Talentpicks. |
