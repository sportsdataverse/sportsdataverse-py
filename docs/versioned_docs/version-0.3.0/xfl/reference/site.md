---
title: XFL — ESPN site API (v2)
sidebar_label: ESPN site API (v2)
description: "XFL — ESPN site API (v2) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 20
toc_max_heading_level: 2
---
# XFL — ESPN site API (v2)

`sportsdataverse.football.xfl` — 23 endpoints.

## Team

| Function | Summary |
|---|---|
| [espn_xfl_teams_site](site/team.md#espn_xfl_teams_site) | Teams site. |
| [espn_xfl_team](site/team.md#espn_xfl_team) | Team. |
| [espn_xfl_team_roster](site/team.md#espn_xfl_team_roster) | Team roster. |
| [espn_xfl_team_schedule](site/team.md#espn_xfl_team_schedule) | Team schedule. |
| [espn_xfl_team_record](site/team.md#espn_xfl_team_record) | Deprecated, removed in 0.4.0; use `espn_xfl_team` instead. ESPN answers this team route with an empty object. |
| [espn_xfl_team_depthcharts](site/team.md#espn_xfl_team_depthcharts) | Team depth charts. |
| [espn_xfl_team_injuries](site/team.md#espn_xfl_team_injuries) | Deprecated, removed in 0.4.0; use `espn_xfl_injuries` instead. ESPN answers this team route with an empty object. |
| [espn_xfl_team_transactions](site/team.md#espn_xfl_team_transactions) | Deprecated, removed in 0.4.0; use `espn_xfl_transactions` instead. ESPN answers this team route with an empty object. |
| [espn_xfl_team_history](site/team.md#espn_xfl_team_history) | Deprecated, removed in 0.4.0. ESPN answers this team route with an empty object. |
| [espn_xfl_team_news](site/team.md#espn_xfl_team_news) | Deprecated, removed in 0.4.0; use `espn_xfl_news` instead. ESPN answers this team route with an empty object. |
| [espn_xfl_team_leaders](site/team.md#espn_xfl_team_leaders) | Deprecated, removed in 0.4.0; use `espn_xfl_season_type_leaders` instead. ESPN answers this team route with an empty object. |

## Other

| Function | Summary |
|---|---|
| [espn_xfl_scoreboard](site/other.md#espn_xfl_scoreboard) | Scoreboard. |
| [espn_xfl_summary](site/other.md#espn_xfl_summary) | Summary. |
| [espn_xfl_calendar](site/other.md#espn_xfl_calendar) | Deprecated, removed in 0.4.0; use `espn_xfl_league_calendar` instead. ESPN answers this league route with HTTP 404. |
| [espn_xfl_news](site/other.md#espn_xfl_news) | News. |
| [espn_xfl_injuries](site/other.md#espn_xfl_injuries) | Injuries. |
| [espn_xfl_transactions](site/other.md#espn_xfl_transactions) | Transactions. |
| [espn_xfl_conferences](site/other.md#espn_xfl_conferences) | Conferences. |
| [espn_xfl_statistics_league](site/other.md#espn_xfl_statistics_league) | Statistics league. |
| [espn_xfl_draft](site/other.md#espn_xfl_draft) | Draft. |
| [espn_xfl_player_info](site/other.md#espn_xfl_player_info) | Deprecated, removed in 0.4.0; use `espn_xfl_player_core` instead. ESPN answers this athlete route with HTTP 404. |
| [espn_xfl_player_news](site/other.md#espn_xfl_player_news) | Deprecated, removed in 0.4.0; use `espn_xfl_player_overview` instead. ESPN answers this athlete route with no news of the athlete. The overview's parsed frame … |
| [espn_xfl_standings](site/other.md#espn_xfl_standings) | Standings. |
