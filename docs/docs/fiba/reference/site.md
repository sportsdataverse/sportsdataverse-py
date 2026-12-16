---
title: FIBA — ESPN site API (v2)
sidebar_label: ESPN site API (v2)
description: "FIBA — ESPN site API (v2) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 20
toc_max_heading_level: 2
---
# FIBA — ESPN site API (v2)

`sportsdataverse.basketball.fiba` — 23 endpoints.

## Team

| Function | Summary |
|---|---|
| [espn_fiba_teams_site](site/team.md#espn_fiba_teams_site) | Teams site. |
| [espn_fiba_team](site/team.md#espn_fiba_team) | Team. |
| [espn_fiba_team_roster](site/team.md#espn_fiba_team_roster) | Team roster. |
| [espn_fiba_team_schedule](site/team.md#espn_fiba_team_schedule) | Team schedule. |
| [espn_fiba_team_record](site/team.md#espn_fiba_team_record) | Deprecated, removed in 0.4.0; use `espn_fiba_team` instead. ESPN answers this team route with an empty object. |
| [espn_fiba_team_depthcharts](site/team.md#espn_fiba_team_depthcharts) | Team depth charts. |
| [espn_fiba_team_injuries](site/team.md#espn_fiba_team_injuries) | Deprecated, removed in 0.4.0; use `espn_fiba_injuries` instead. ESPN answers this team route with an empty object. |
| [espn_fiba_team_transactions](site/team.md#espn_fiba_team_transactions) | Deprecated, removed in 0.4.0; use `espn_fiba_transactions` instead. ESPN answers this team route with an empty object. |
| [espn_fiba_team_history](site/team.md#espn_fiba_team_history) | Deprecated, removed in 0.4.0. ESPN answers this team route with an empty object. |
| [espn_fiba_team_news](site/team.md#espn_fiba_team_news) | Deprecated, removed in 0.4.0; use `espn_fiba_news` instead. ESPN answers this team route with an empty object. |
| [espn_fiba_team_leaders](site/team.md#espn_fiba_team_leaders) | Deprecated, removed in 0.4.0; use `espn_fiba_season_type_leaders` instead. ESPN answers this team route with an empty object. |

## Other

| Function | Summary |
|---|---|
| [espn_fiba_scoreboard](site/other.md#espn_fiba_scoreboard) | Scoreboard. |
| [espn_fiba_summary](site/other.md#espn_fiba_summary) | Summary. |
| [espn_fiba_calendar](site/other.md#espn_fiba_calendar) | Deprecated, removed in 0.4.0; use `espn_fiba_league_calendar` instead. ESPN answers this league route with HTTP 404. |
| [espn_fiba_news](site/other.md#espn_fiba_news) | News. |
| [espn_fiba_injuries](site/other.md#espn_fiba_injuries) | Injuries. |
| [espn_fiba_transactions](site/other.md#espn_fiba_transactions) | Transactions. |
| [espn_fiba_conferences](site/other.md#espn_fiba_conferences) | Conferences. |
| [espn_fiba_statistics_league](site/other.md#espn_fiba_statistics_league) | Statistics league. |
| [espn_fiba_draft](site/other.md#espn_fiba_draft) | Draft. |
| [espn_fiba_player_info](site/other.md#espn_fiba_player_info) | Deprecated, removed in 0.4.0; use `espn_fiba_player_core` instead. ESPN answers this athlete route with HTTP 404. |
| [espn_fiba_player_news](site/other.md#espn_fiba_player_news) | Deprecated, removed in 0.4.0; use `espn_fiba_player_overview` instead. ESPN answers this athlete route with no news of the athlete. The overview's parsed frame … |
| [espn_fiba_standings](site/other.md#espn_fiba_standings) | Standings. |
