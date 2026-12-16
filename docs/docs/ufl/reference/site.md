---
title: UFL — ESPN site API (v2)
sidebar_label: ESPN site API (v2)
description: "UFL — ESPN site API (v2) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 20
toc_max_heading_level: 2
---
# UFL — ESPN site API (v2)

`sportsdataverse.football.ufl` — 23 endpoints.

## Team

| Function | Summary |
|---|---|
| [espn_ufl_teams_site](site/team.md#espn_ufl_teams_site) | Teams site. |
| [espn_ufl_team](site/team.md#espn_ufl_team) | Team. |
| [espn_ufl_team_roster](site/team.md#espn_ufl_team_roster) | Team roster. |
| [espn_ufl_team_schedule](site/team.md#espn_ufl_team_schedule) | Team schedule. |
| [espn_ufl_team_record](site/team.md#espn_ufl_team_record) | Deprecated, removed in 0.4.0; use `espn_ufl_team` instead. ESPN answers this team route with an empty object. |
| [espn_ufl_team_depthcharts](site/team.md#espn_ufl_team_depthcharts) | Team depth charts. |
| [espn_ufl_team_injuries](site/team.md#espn_ufl_team_injuries) | Deprecated, removed in 0.4.0; use `espn_ufl_injuries` instead. ESPN answers this team route with an empty object. |
| [espn_ufl_team_transactions](site/team.md#espn_ufl_team_transactions) | Deprecated, removed in 0.4.0; use `espn_ufl_transactions` instead. ESPN answers this team route with an empty object. |
| [espn_ufl_team_history](site/team.md#espn_ufl_team_history) | Deprecated, removed in 0.4.0. ESPN answers this team route with an empty object. |
| [espn_ufl_team_news](site/team.md#espn_ufl_team_news) | Deprecated, removed in 0.4.0; use `espn_ufl_news` instead. ESPN answers this team route with an empty object. |
| [espn_ufl_team_leaders](site/team.md#espn_ufl_team_leaders) | Deprecated, removed in 0.4.0; use `espn_ufl_season_type_leaders` instead. ESPN answers this team route with an empty object. |

## Other

| Function | Summary |
|---|---|
| [espn_ufl_scoreboard](site/other.md#espn_ufl_scoreboard) | Scoreboard. |
| [espn_ufl_summary](site/other.md#espn_ufl_summary) | Summary. |
| [espn_ufl_calendar](site/other.md#espn_ufl_calendar) | Deprecated, removed in 0.4.0; use `espn_ufl_league_calendar` instead. ESPN answers this league route with HTTP 404. |
| [espn_ufl_news](site/other.md#espn_ufl_news) | News. |
| [espn_ufl_injuries](site/other.md#espn_ufl_injuries) | Injuries. |
| [espn_ufl_transactions](site/other.md#espn_ufl_transactions) | Transactions. |
| [espn_ufl_conferences](site/other.md#espn_ufl_conferences) | Conferences. |
| [espn_ufl_statistics_league](site/other.md#espn_ufl_statistics_league) | Statistics league. |
| [espn_ufl_draft](site/other.md#espn_ufl_draft) | Draft. |
| [espn_ufl_player_info](site/other.md#espn_ufl_player_info) | Deprecated, removed in 0.4.0; use `espn_ufl_player_core` instead. ESPN answers this athlete route with HTTP 404. |
| [espn_ufl_player_news](site/other.md#espn_ufl_player_news) | Deprecated, removed in 0.4.0; use `espn_ufl_player_overview` instead. ESPN answers this athlete route with no news of the athlete. The overview's parsed frame … |
| [espn_ufl_standings](site/other.md#espn_ufl_standings) | Standings. |
