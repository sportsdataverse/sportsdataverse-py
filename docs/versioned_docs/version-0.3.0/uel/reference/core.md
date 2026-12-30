---
title: UEFA Europa League — ESPN core API (v2)
sidebar_label: ESPN core API (v2)
description: "UEFA Europa League — ESPN core API (v2) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 22
toc_max_heading_level: 2
---
# UEFA Europa League — ESPN core API (v2)

`sportsdataverse.soccer.uel` — 83 endpoints.

## Game

| Function | Summary |
|---|---|
| [espn_uel_game_competition](core/game.md#espn_uel_game_competition) | Event competition. |
| [espn_uel_game_teams](core/game.md#espn_uel_game_teams) | Event competitors. |
| [espn_uel_game_team](core/game.md#espn_uel_game_team) | Event competitor. |
| [espn_uel_game_team_roster](core/game.md#espn_uel_game_team_roster) | Event competitor roster. |
| [espn_uel_game_team_linescores](core/game.md#espn_uel_game_team_linescores) | Event competitor linescores. |
| [espn_uel_game_team_statistics](core/game.md#espn_uel_game_team_statistics) | Event competitor statistics. |
| [espn_uel_game_team_record](core/game.md#espn_uel_game_team_record) | A team's records going into one game (overall, home, road, ...): one row per record. |
| [espn_uel_game_team_leaders](core/game.md#espn_uel_game_team_leaders) | Event competitor leaders. |
| [espn_uel_game_odds](core/game.md#espn_uel_game_odds) | Event odds. |
| [espn_uel_game_probabilities](core/game.md#espn_uel_game_probabilities) | Event probabilities. |
| [espn_uel_game_plays](core/game.md#espn_uel_game_plays) | Event plays. |
| [espn_uel_game_play](core/game.md#espn_uel_game_play) | Event play. |
| [espn_uel_game_play_personnel](core/game-2.md#espn_uel_game_play_personnel) | Event play personnel. |
| [espn_uel_game_situation](core/game-2.md#espn_uel_game_situation) | Event situation. |
| [espn_uel_game_status](core/game-2.md#espn_uel_game_status) | Event status. |
| [espn_uel_game_officials](core/game-2.md#espn_uel_game_officials) | Event officials. |
| [espn_uel_game_broadcasts](core/game-2.md#espn_uel_game_broadcasts) | Event broadcasts. |
| [espn_uel_game_predictor](core/game-2.md#espn_uel_game_predictor) | Event predictor. |
| [espn_uel_game_powerindex](core/game-2.md#espn_uel_game_powerindex) | Event power index. |
| [espn_uel_game_propbets](core/game-2.md#espn_uel_game_propbets) | One sportsbook's team and game prop bets for one game: one row per prop. |
| [espn_uel_game_leaders](core/game-2.md#espn_uel_game_leaders) | One game's statistical leaders by category (passing, rushing, ...): one row per category and leader. |
| [espn_uel_game_scoringplays](core/game-2.md#espn_uel_game_scoringplays) | Deprecated, removed in 0.4.0; use `espn_uel_summary` instead. ESPN answers this event route with HTTP 404. |
| [espn_uel_game_official_detail](core/game-2.md#espn_uel_game_official_detail) | Event official detail. |

## League

| Function | Summary |
|---|---|
| [espn_uel_league_root](core/league.md#espn_uel_league_root) | League root. |
| [espn_uel_league_calendar](core/league.md#espn_uel_league_calendar) | The league's current-season calendar: the dates ESPN lists (game days by default) and its season types and weeks. |
| [espn_uel_league_notes](core/league.md#espn_uel_league_notes) | Deprecated, removed in 0.4.0. ESPN answers this league route with no notes. |

## Player

| Function | Summary |
|---|---|
| [espn_uel_players_index](core/player.md#espn_uel_players_index) | Athletes index. |
| [espn_uel_player_core](core/player.md#espn_uel_player_core) | Athlete core. |
| [espn_uel_player_career_stats](core/player.md#espn_uel_player_career_stats) | Athlete career stats. |
| [espn_uel_player_statisticslog](core/player.md#espn_uel_player_statisticslog) | Athlete statistics log. |
| [espn_uel_player_eventlog](core/player.md#espn_uel_player_eventlog) | Athlete eventlog. |
| [espn_uel_player_contracts](core/player.md#espn_uel_player_contracts) | Athlete contracts. |
| [espn_uel_player_awards](core/player.md#espn_uel_player_awards) | Athlete awards. |
| [espn_uel_player_seasons](core/player.md#espn_uel_player_seasons) | Athlete seasons. |
| [espn_uel_player_records](core/player.md#espn_uel_player_records) | Deprecated, removed in 0.4.0. ESPN answers this athlete route with no records. |
| [espn_uel_player_notes](core/player.md#espn_uel_player_notes) | Deprecated, removed in 0.4.0. ESPN answers this athlete route with HTTP 404. |
| [espn_uel_player_vs_player](core/player.md#espn_uel_player_vs_player) | Athlete vs athlete. |

## Season

| Function | Summary |
|---|---|
| [espn_uel_season_pointer](core/season.md#espn_uel_season_pointer) | Season pointer. |
| [espn_uel_season_info](core/season.md#espn_uel_season_info) | Season info. |
| [espn_uel_season_types](core/season.md#espn_uel_season_types) | Season types. |
| [espn_uel_season_type](core/season.md#espn_uel_season_type) | Season type. |
| [espn_uel_season_group](core/season.md#espn_uel_season_group) | Season group. |
| [espn_uel_season_groups](core/season.md#espn_uel_season_groups) | Season groups. |
| [espn_uel_season_group_teams](core/season.md#espn_uel_season_group_teams) | Season group teams. |
| [espn_uel_season_group_children](core/season.md#espn_uel_season_group_children) | Season group children. |
| [espn_uel_season_type_leaders](core/season.md#espn_uel_season_type_leaders) | Season type leaders. |
| [espn_uel_season_type_corrections](core/season.md#espn_uel_season_type_corrections) | Season type corrections. |
| [espn_uel_season_weeks](core/season.md#espn_uel_season_weeks) | Season weeks. |
| [espn_uel_season_week](core/season.md#espn_uel_season_week) | Season week. |
| [espn_uel_season_week_powerindex](core/season.md#espn_uel_season_week_powerindex) | Season week power index. |
| [espn_uel_season_week_games](core/season.md#espn_uel_season_week_games) | Season week events. |
| [espn_uel_season_teams](core/season.md#espn_uel_season_teams) | Season teams. |
| [espn_uel_season_team](core/season.md#espn_uel_season_team) | Season team. |
| [espn_uel_season_players](core/season.md#espn_uel_season_players) | Season athletes. |
| [espn_uel_season_coaches](core/season.md#espn_uel_season_coaches) | Season coaches. |
| [espn_uel_season_draft](core/season.md#espn_uel_season_draft) | Season draft. |
| [espn_uel_season_draft_rounds](core/season.md#espn_uel_season_draft_rounds) | Every pick of one season's draft, round by round: one row per pick. |
| [espn_uel_season_draft_round_picks](core/season.md#espn_uel_season_draft_round_picks) | Deprecated, removed in 0.4.0; use `espn_uel_season_draft_rounds` instead. ESPN answers this draft route with HTTP 404. |
| [espn_uel_season_futures](core/season.md#espn_uel_season_futures) | Season futures. |
| [espn_uel_season_freeagents](core/season.md#espn_uel_season_freeagents) | Deprecated, removed in 0.4.0; use `espn_uel_transactions` instead. ESPN answers this season route with no free agents. |
| [espn_uel_season_powerindex](core/season-2.md#espn_uel_season_powerindex) | Season power index. |
| [espn_uel_season_powerindex_leaders](core/season-2.md#espn_uel_season_powerindex_leaders) | Season power index leaders. |
| [espn_uel_season_awards](core/season-2.md#espn_uel_season_awards) | Season awards. |

## Other

| Function | Summary |
|---|---|
| [espn_uel_seasons](core/other.md#espn_uel_seasons) | Seasons. |
| [espn_uel_games](core/other.md#espn_uel_games) | Events. |
| [espn_uel_game](core/other.md#espn_uel_game) | Event. |
| [espn_uel_teams_core](core/other.md#espn_uel_teams_core) | Teams core. |
| [espn_uel_team_core](core/other.md#espn_uel_team_core) | Team core. |
| [espn_uel_venues](core/other.md#espn_uel_venues) | Venues. |
| [espn_uel_venue](core/other.md#espn_uel_venue) | Venue. |
| [espn_uel_franchises](core/other.md#espn_uel_franchises) | Franchises. |
| [espn_uel_franchise](core/other.md#espn_uel_franchise) | Franchise. |
| [espn_uel_coach](core/other.md#espn_uel_coach) | Coach. |
| [espn_uel_coach_record](core/other.md#espn_uel_coach_record) | Coach record. |
| [espn_uel_coach_season](core/other.md#espn_uel_coach_season) | One coach's season with one team: team, experience and record links, one row. |
| [espn_uel_positions](core/other.md#espn_uel_positions) | Positions. |
| [espn_uel_position](core/other.md#espn_uel_position) | Position. |
| [espn_uel_tournaments](core/other.md#espn_uel_tournaments) | Tournaments. |
| [espn_uel_awards](core/other.md#espn_uel_awards) | Awards. |
| [espn_uel_award](core/other.md#espn_uel_award) | Award. |
| [espn_uel_standings_core](core/other.md#espn_uel_standings_core) | Standings core. |
| [espn_uel_leaders_core](core/other.md#espn_uel_leaders_core) | All-time league leaders. ESPN ignores `season` here (nba with and without `season=2015` returned the same career totals, 2026-11-17). |
| [espn_uel_talentpicks](core/other.md#espn_uel_talentpicks) | Talentpicks. |
