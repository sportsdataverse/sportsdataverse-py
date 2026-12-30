---
title: SIHF (Swiss hockey) — SIHF statistics API (data.sihf.ch; National League, Swiss League and every SIHF league)
sidebar_label: SIHF statistics API (data.sihf.ch; National League, Swiss League and every SIHF league)
description: "SIHF (Swiss hockey) — SIHF statistics API (data.sihf.ch; National League, Swiss League and every SIHF league) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 10
toc_max_heading_level: 2
---
# SIHF (Swiss hockey) — SIHF statistics API (data.sihf.ch; National League, Swiss League and every SIHF league)

`sportsdataverse.hockey.sihf` — 33 endpoints.

**See also** (this API family):

- [SIHF](https://www.sihf.ch/) — the Swiss Ice Hockey Federation site whose statistics the API serves

## Game

| Function | Summary |
|---|---|
| [sihf_game_info](sihf_api_web/game.md#sihf_game_info) | Deprecated, removed in 0.4.0. Header of one game: league, phase, teams, final and per-period score and shots, venue, attendance, officials. |
| [sihf_game_player_stats](sihf_api_web/game.md#sihf_game_player_stats) | Deprecated, removed in 0.4.0. Skater box score of one game, both sides, with ice time and faceoffs. |
| [sihf_game_goalie_stats](sihf_api_web/game.md#sihf_game_goalie_stats) | Deprecated, removed in 0.4.0. Goaltender box score of one game, both sides. |
| [sihf_game_team_stats](sihf_api_web/game.md#sihf_game_team_stats) | Deprecated, removed in 0.4.0. Team stats of one game: shots by period, faceoffs by zone, penalty minutes, power play and penalty kill. |
| [sihf_game_lineups](sihf_api_web/game.md#sihf_game_lineups) | Deprecated, removed in 0.4.0. Lineups of one game by unit and slot, plus the absentees. |

## Goalie

| Function | Summary |
|---|---|
| [sihf_goalie_stats](sihf_api_web/goalie.md#sihf_goalie_stats) | Deprecated, removed in 0.4.0. Goaltender season totals: games, starts, goals against, GAA, shots, saves, save percentage, ice time. |
| [sihf_goalie_shots](sihf_api_web/goalie.md#sihf_goalie_shots) | Deprecated, removed in 0.4.0. Goaltender shots against: on goal (total, slot), missed, post, with per-game rates and the slot save percentage. |
| [sihf_goalie_wins](sihf_api_web/goalie.md#sihf_goalie_wins) | Deprecated, removed in 0.4.0. Goaltender decisions: starts, wins and losses in regulation, overtime and shootout, and shutouts. |
| [sihf_goalie_shootouts](sihf_api_web/goalie.md#sihf_goalie_shootouts) | Deprecated, removed in 0.4.0. Goaltender shootouts: attempts faced, goals against, saves and save percentage. |

## Player

| Function | Summary |
|---|---|
| [sihf_player_stats](sihf_api_web/player.md#sihf_player_stats) | Deprecated, removed in 0.4.0. Skater season totals: games, goals, assists, points, penalty minutes, plus-minus. |
| [sihf_player_goals_assists](sihf_api_web/player.md#sihf_player_goals_assists) | Deprecated, removed in 0.4.0. Skater goals and assists by situation: even strength, power play, short-handed, game-winning and overtime goals, hat tricks. |
| [sihf_player_shots](sihf_api_web/player.md#sihf_player_shots) | Deprecated, removed in 0.4.0. Skater shots: on goal (total, slot, shooting percentage), missed, post and blocked, with per-game rates. |
| [sihf_player_penalties](sihf_api_web/player.md#sihf_player_penalties) | Deprecated, removed in 0.4.0. Skater penalties: penalty minutes, 2-, 5- and 10-minute penalties, game misconducts and match penalties. |
| [sihf_player_shootouts](sihf_api_web/player.md#sihf_player_shootouts) | Deprecated, removed in 0.4.0. Skater shootouts: attempts, goals, misses, percentage and shootout-winning goals. |
| [sihf_player_faceoffs](sihf_api_web/player.md#sihf_player_faceoffs) | Deprecated, removed in 0.4.0. Skater faceoffs: taken, won, lost, per game, and win percentage overall and by zone. |
| [sihf_player_faceoffs_by_zone](sihf_api_web/player.md#sihf_player_faceoffs_by_zone) | Deprecated, removed in 0.4.0. Skater faceoffs by zone (offensive, neutral, defensive): taken, won, lost and win percentage. |
| [sihf_player_faceoffs_by_zone_per_game](sihf_api_web/player.md#sihf_player_faceoffs_by_zone_per_game) | Deprecated, removed in 0.4.0. Skater faceoffs by zone (offensive, neutral, defensive) per game: taken, won and lost. |
| [sihf_player_time_on_ice](sihf_api_web/player.md#sihf_player_time_on_ice) | Deprecated, removed in 0.4.0. Skater ice time by situation (even strength, power play, penalty kill), totals and per game, plus shifts. |

## Team

| Function | Summary |
|---|---|
| [sihf_team_goals](sihf_api_web/team.md#sihf_team_goals) | Deprecated, removed in 0.4.0. Team goals for and against per season: totals and per game, even strength, power play and short-handed. |
| [sihf_team_goals_by_position](sihf_api_web/team.md#sihf_team_goals_by_position) | Deprecated, removed in 0.4.0. Team goals by scorer: forwards, defensemen and import players (totals and shares), plus shootout-winning goals for and against. |
| [sihf_team_shots](sihf_api_web/team.md#sihf_team_shots) | Deprecated, removed in 0.4.0. Team shots per season: on goal (total, slot, shooting percentage), missed, post, blocked, and shots against, with per-game rates. |
| [sihf_team_power_play](sihf_api_web/team.md#sihf_team_power_play) | Deprecated, removed in 0.4.0. Team power play per season: opportunities, goals, conversion percentage, power-play time, and short-handed goals against. |
| [sihf_team_penalty_kill](sihf_api_web/team.md#sihf_team_penalty_kill) | Deprecated, removed in 0.4.0. Team penalty kill per season: times short-handed, goals against, kill percentage, penalty-kill time, and short-handed goals for. |
| [sihf_team_penalties](sihf_api_web/team.md#sihf_team_penalties) | Deprecated, removed in 0.4.0. Team penalties per season: 2-, 5- and 10-minute penalties, game misconducts, match penalties and penalty minutes. |
| [sihf_team_shootouts](sihf_api_web/team.md#sihf_team_shootouts) | Deprecated, removed in 0.4.0. Team shootouts per season: shootout wins and losses, attempts, goals and percentage, and attempts, goals against and saves. |
| [sihf_team_faceoffs](sihf_api_web/team.md#sihf_team_faceoffs) | Deprecated, removed in 0.4.0. Team faceoffs per season: taken, won, lost, per game, and win percentage overall and by zone. |
| [sihf_team_faceoffs_by_zone](sihf_api_web/team.md#sihf_team_faceoffs_by_zone) | Deprecated, removed in 0.4.0. Team faceoffs by zone (offensive, neutral, defensive) per season: taken, won, lost and win percentage. |
| [sihf_team_faceoffs_by_zone_per_game](sihf_api_web/team.md#sihf_team_faceoffs_by_zone_per_game) | Deprecated, removed in 0.4.0. Team faceoffs by zone (offensive, neutral, defensive) per game: taken, won and lost. |
| [sihf_team_attendance](sihf_api_web/team.md#sihf_team_attendance) | Deprecated, removed in 0.4.0. Team home attendance per season: home games, total and average spectators, average arena capacity and utilization. |

## Other

| Function | Summary |
|---|---|
| [sihf_results](sihf_api_web/other.md#sihf_results) | Deprecated, removed in 0.4.0. Games of a league season: date, teams, score, per-period score, decision, status and game_id. |
| [sihf_standings](sihf_api_web/other.md#sihf_standings) | Deprecated, removed in 0.4.0. League table of a season (every game, or home / away games only): rank, games, points, regulation / overtime / shootout wins and … |
| [sihf_phases](sihf_api_web/other.md#sihf_phases) | Deprecated, removed in 0.4.0. Phases of a league season (regular season, play-in and playoff rounds, playout): the phase_id values the table wrappers take, … |
| [sihf_pbp](sihf_api_web/other.md#sihf_pbp) | Deprecated, removed in 0.4.0. Event timeline of one game: goals, penalties, goaltender changes, revoked goals and shootout attempts. |
