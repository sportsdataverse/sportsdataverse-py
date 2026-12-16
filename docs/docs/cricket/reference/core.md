---
title: Cricket — ESPN core API (v2)
sidebar_label: ESPN core API (v2)
description: "Cricket — ESPN core API (v2) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 22
toc_max_heading_level: 2
---
# Cricket — ESPN core API (v2)

`sportsdataverse.cricket` — 84 endpoints.

## Game

| Function | Summary |
|---|---|
| [espn_cricket_game_competition](core/game.md#espn_cricket_game_competition) | Deprecated, removed in 0.4.0. Event competition. |
| [espn_cricket_game_teams](core/game.md#espn_cricket_game_teams) | Deprecated, removed in 0.4.0. Event competitors. |
| [espn_cricket_game_team](core/game.md#espn_cricket_game_team) | Deprecated, removed in 0.4.0. Event competitor. |
| [espn_cricket_game_team_roster](core/game.md#espn_cricket_game_team_roster) | Deprecated, removed in 0.4.0. Event competitor roster. |
| [espn_cricket_game_team_linescores](core/game.md#espn_cricket_game_team_linescores) | Deprecated, removed in 0.4.0. Event competitor linescores. |
| [espn_cricket_game_team_statistics](core/game.md#espn_cricket_game_team_statistics) | Deprecated, removed in 0.4.0. Event competitor statistics. |
| [espn_cricket_game_team_record](core/game.md#espn_cricket_game_team_record) | Deprecated, removed in 0.4.0. A team's records going into one game (overall, home, road, ...): one row per record. |
| [espn_cricket_game_team_leaders](core/game.md#espn_cricket_game_team_leaders) | Deprecated, removed in 0.4.0. Event competitor leaders. |
| [espn_cricket_game_odds](core/game.md#espn_cricket_game_odds) | Deprecated, removed in 0.4.0. Event odds. |
| [espn_cricket_game_probabilities](core/game.md#espn_cricket_game_probabilities) | Deprecated, removed in 0.4.0. Event probabilities. |
| [espn_cricket_game_plays](core/game-2.md#espn_cricket_game_plays) | Deprecated, removed in 0.4.0. Event plays. |
| [espn_cricket_game_play](core/game-2.md#espn_cricket_game_play) | Deprecated, removed in 0.4.0. Event play. |
| [espn_cricket_game_play_personnel](core/game-2.md#espn_cricket_game_play_personnel) | Deprecated, removed in 0.4.0. Event play personnel. |
| [espn_cricket_game_situation](core/game-2.md#espn_cricket_game_situation) | Deprecated, removed in 0.4.0. Event situation. |
| [espn_cricket_game_status](core/game-2.md#espn_cricket_game_status) | Deprecated, removed in 0.4.0. Event status. |
| [espn_cricket_game_officials](core/game-2.md#espn_cricket_game_officials) | Deprecated, removed in 0.4.0. Event officials. |
| [espn_cricket_game_broadcasts](core/game-2.md#espn_cricket_game_broadcasts) | Deprecated, removed in 0.4.0. Event broadcasts. |
| [espn_cricket_game_predictor](core/game-2.md#espn_cricket_game_predictor) | Deprecated, removed in 0.4.0. Event predictor. |
| [espn_cricket_game_powerindex](core/game-2.md#espn_cricket_game_powerindex) | Deprecated, removed in 0.4.0. Event power index. |
| [espn_cricket_game_propbets](core/game-2.md#espn_cricket_game_propbets) | Deprecated, removed in 0.4.0. One sportsbook's player and game prop bets for one game: one row per prop. |
| [espn_cricket_game_leaders](core/game-2.md#espn_cricket_game_leaders) | Deprecated, removed in 0.4.0. One game's statistical leaders by category (passing, rushing, ...): one row per category and leader. |
| [espn_cricket_game_scoringplays](core/game-2.md#espn_cricket_game_scoringplays) | Deprecated, removed in 0.4.0; use `espn_cricket_summary` instead. ESPN answers this event route with HTTP 404. |
| [espn_cricket_game_official_detail](core/game-2.md#espn_cricket_game_official_detail) | Deprecated, removed in 0.4.0. Event official detail. |

## League

| Function | Summary |
|---|---|
| [espn_cricket_league_root](core/league.md#espn_cricket_league_root) | Deprecated, removed in 0.4.0. League root. |
| [espn_cricket_league_calendar](core/league.md#espn_cricket_league_calendar) | Deprecated, removed in 0.4.0. The league's current-season calendar: the dates ESPN lists (game days by default) and its season types and weeks. |
| [espn_cricket_league_notes](core/league.md#espn_cricket_league_notes) | Deprecated, removed in 0.4.0. ESPN answers this league route with no notes. |

## Player

| Function | Summary |
|---|---|
| [espn_cricket_players_index](core/player.md#espn_cricket_players_index) | Deprecated, removed in 0.4.0. Athletes index. |
| [espn_cricket_player_core](core/player.md#espn_cricket_player_core) | Deprecated, removed in 0.4.0. Athlete core. |
| [espn_cricket_player_career_stats](core/player.md#espn_cricket_player_career_stats) | Deprecated, removed in 0.4.0. Athlete career stats. |
| [espn_cricket_player_statisticslog](core/player.md#espn_cricket_player_statisticslog) | Deprecated, removed in 0.4.0. Athlete statistics log. |
| [espn_cricket_player_eventlog](core/player.md#espn_cricket_player_eventlog) | Deprecated, removed in 0.4.0. Athlete eventlog. |
| [espn_cricket_player_contracts](core/player.md#espn_cricket_player_contracts) | Deprecated, removed in 0.4.0. Athlete contracts. |
| [espn_cricket_player_awards](core/player.md#espn_cricket_player_awards) | Deprecated, removed in 0.4.0. Athlete awards. |
| [espn_cricket_player_seasons](core/player.md#espn_cricket_player_seasons) | Deprecated, removed in 0.4.0. Athlete seasons. |
| [espn_cricket_player_records](core/player.md#espn_cricket_player_records) | Deprecated, removed in 0.4.0. ESPN answers this athlete route with no records. |
| [espn_cricket_player_injuries](core/player.md#espn_cricket_player_injuries) | Deprecated, removed in 0.4.0. The injury reports ESPN currently lists for an athlete under one season, one row per report. It is not a history: ESPN normally … |
| [espn_cricket_player_notes](core/player.md#espn_cricket_player_notes) | Deprecated, removed in 0.4.0. ESPN answers this athlete route with HTTP 404. |
| [espn_cricket_player_vs_player](core/player.md#espn_cricket_player_vs_player) | Deprecated, removed in 0.4.0. Athlete vs athlete. |

## Season

| Function | Summary |
|---|---|
| [espn_cricket_season_pointer](core/season.md#espn_cricket_season_pointer) | Deprecated, removed in 0.4.0. Season pointer. |
| [espn_cricket_season_info](core/season.md#espn_cricket_season_info) | Deprecated, removed in 0.4.0. Season info. |
| [espn_cricket_season_types](core/season.md#espn_cricket_season_types) | Deprecated, removed in 0.4.0. Season types. |
| [espn_cricket_season_type](core/season.md#espn_cricket_season_type) | Deprecated, removed in 0.4.0. Season type. |
| [espn_cricket_season_group](core/season.md#espn_cricket_season_group) | Deprecated, removed in 0.4.0. Season group. |
| [espn_cricket_season_groups](core/season.md#espn_cricket_season_groups) | Deprecated, removed in 0.4.0. Season groups. |
| [espn_cricket_season_group_teams](core/season.md#espn_cricket_season_group_teams) | Deprecated, removed in 0.4.0. Season group teams. |
| [espn_cricket_season_group_children](core/season.md#espn_cricket_season_group_children) | Deprecated, removed in 0.4.0. Season group children. |
| [espn_cricket_season_type_leaders](core/season.md#espn_cricket_season_type_leaders) | Deprecated, removed in 0.4.0. Season type leaders. |
| [espn_cricket_season_type_corrections](core/season.md#espn_cricket_season_type_corrections) | Deprecated, removed in 0.4.0. Season type corrections. |
| [espn_cricket_season_weeks](core/season.md#espn_cricket_season_weeks) | Deprecated, removed in 0.4.0. Season weeks. |
| [espn_cricket_season_week](core/season.md#espn_cricket_season_week) | Deprecated, removed in 0.4.0. Season week. |
| [espn_cricket_season_week_powerindex](core/season.md#espn_cricket_season_week_powerindex) | Deprecated, removed in 0.4.0. Season week power index. |
| [espn_cricket_season_week_games](core/season.md#espn_cricket_season_week_games) | Deprecated, removed in 0.4.0. Season week events. |
| [espn_cricket_season_teams](core/season.md#espn_cricket_season_teams) | Deprecated, removed in 0.4.0. Season teams. |
| [espn_cricket_season_team](core/season.md#espn_cricket_season_team) | Deprecated, removed in 0.4.0. Season team. |
| [espn_cricket_season_players](core/season.md#espn_cricket_season_players) | Deprecated, removed in 0.4.0. Season athletes. |
| [espn_cricket_season_coaches](core/season-2.md#espn_cricket_season_coaches) | Deprecated, removed in 0.4.0. Season coaches. |
| [espn_cricket_season_draft](core/season-2.md#espn_cricket_season_draft) | Deprecated, removed in 0.4.0. Season draft. |
| [espn_cricket_season_draft_rounds](core/season-2.md#espn_cricket_season_draft_rounds) | Deprecated, removed in 0.4.0. Every pick of one season's draft, round by round: one row per pick. |
| [espn_cricket_season_draft_round_picks](core/season-2.md#espn_cricket_season_draft_round_picks) | Deprecated, removed in 0.4.0. ESPN answers this draft route with HTTP 404. |
| [espn_cricket_season_futures](core/season-2.md#espn_cricket_season_futures) | Deprecated, removed in 0.4.0. Season futures. |
| [espn_cricket_season_freeagents](core/season-2.md#espn_cricket_season_freeagents) | Deprecated, removed in 0.4.0; use `espn_cricket_transactions` instead. ESPN answers this season route with no free agents. |
| [espn_cricket_season_powerindex](core/season-2.md#espn_cricket_season_powerindex) | Deprecated, removed in 0.4.0. Season power index. |
| [espn_cricket_season_powerindex_leaders](core/season-2.md#espn_cricket_season_powerindex_leaders) | Deprecated, removed in 0.4.0. Season power index leaders. |
| [espn_cricket_season_awards](core/season-2.md#espn_cricket_season_awards) | Deprecated, removed in 0.4.0. Season awards. |

## Other

| Function | Summary |
|---|---|
| [espn_cricket_seasons](core/other.md#espn_cricket_seasons) | Deprecated, removed in 0.4.0. Seasons. |
| [espn_cricket_games](core/other.md#espn_cricket_games) | Deprecated, removed in 0.4.0. Events. |
| [espn_cricket_game](core/other.md#espn_cricket_game) | Deprecated, removed in 0.4.0. Event. |
| [espn_cricket_teams_core](core/other.md#espn_cricket_teams_core) | Deprecated, removed in 0.4.0. Teams core. |
| [espn_cricket_team_core](core/other.md#espn_cricket_team_core) | Deprecated, removed in 0.4.0. Team core. |
| [espn_cricket_venues](core/other.md#espn_cricket_venues) | Deprecated, removed in 0.4.0. Venues. |
| [espn_cricket_venue](core/other.md#espn_cricket_venue) | Deprecated, removed in 0.4.0. Venue. |
| [espn_cricket_franchises](core/other.md#espn_cricket_franchises) | Deprecated, removed in 0.4.0. Franchises. |
| [espn_cricket_franchise](core/other.md#espn_cricket_franchise) | Deprecated, removed in 0.4.0. Franchise. |
| [espn_cricket_coach](core/other.md#espn_cricket_coach) | Deprecated, removed in 0.4.0. Coach. |
| [espn_cricket_coach_record](core/other.md#espn_cricket_coach_record) | Deprecated, removed in 0.4.0. Coach record. |
| [espn_cricket_coach_season](core/other.md#espn_cricket_coach_season) | Deprecated, removed in 0.4.0. One coach's season with one team: team, experience and record links, one row. |
| [espn_cricket_positions](core/other.md#espn_cricket_positions) | Deprecated, removed in 0.4.0. Positions. |
| [espn_cricket_position](core/other.md#espn_cricket_position) | Deprecated, removed in 0.4.0. Position. |
| [espn_cricket_tournaments](core/other.md#espn_cricket_tournaments) | Deprecated, removed in 0.4.0. Tournaments. |
| [espn_cricket_awards](core/other.md#espn_cricket_awards) | Deprecated, removed in 0.4.0. Awards. |
| [espn_cricket_award](core/other.md#espn_cricket_award) | Deprecated, removed in 0.4.0. Award. |
| [espn_cricket_standings_core](core/other.md#espn_cricket_standings_core) | Deprecated, removed in 0.4.0. Standings core. |
| [espn_cricket_leaders_core](core/other.md#espn_cricket_leaders_core) | Deprecated, removed in 0.4.0. All-time league leaders. ESPN ignores `season` here (nba with and without `season=2015` returned the same career totals, … |
| [espn_cricket_talentpicks](core/other.md#espn_cricket_talentpicks) | Deprecated, removed in 0.4.0. Talentpicks. |
