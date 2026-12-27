---
title: NBA Summer League (Golden State) — ESPN site API (v2)
sidebar_label: ESPN site API (v2)
description: "NBA Summer League (Golden State) — ESPN site API (v2) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 20
toc_max_heading_level: 2
---
# NBA Summer League (Golden State) — ESPN site API (v2)

`sportsdataverse.basketball.nbasl_gs` — 23 endpoints.

## Team

| Function | Summary |
|---|---|
| [espn_nbasl_gs_teams_site](site/team.md#espn_nbasl_gs_teams_site) | Teams site. |
| [espn_nbasl_gs_team](site/team.md#espn_nbasl_gs_team) | Team. |
| [espn_nbasl_gs_team_roster](site/team.md#espn_nbasl_gs_team_roster) | Team roster. |
| [espn_nbasl_gs_team_schedule](site/team.md#espn_nbasl_gs_team_schedule) | Team schedule. |
| [espn_nbasl_gs_team_record](site/team.md#espn_nbasl_gs_team_record) | Deprecated, removed in 0.4.0; use `espn_nbasl_gs_team` instead. ESPN answers this team route with an empty object. |
| [espn_nbasl_gs_team_depthcharts](site/team.md#espn_nbasl_gs_team_depthcharts) | Team depth charts. |
| [espn_nbasl_gs_team_injuries](site/team.md#espn_nbasl_gs_team_injuries) | Deprecated, removed in 0.4.0; use `espn_nbasl_gs_injuries` instead. ESPN answers this team route with an empty object. |
| [espn_nbasl_gs_team_transactions](site/team.md#espn_nbasl_gs_team_transactions) | Deprecated, removed in 0.4.0; use `espn_nbasl_gs_transactions` instead. ESPN answers this team route with an empty object. |
| [espn_nbasl_gs_team_history](site/team.md#espn_nbasl_gs_team_history) | Deprecated, removed in 0.4.0. ESPN answers this team route with an empty object. |
| [espn_nbasl_gs_team_news](site/team.md#espn_nbasl_gs_team_news) | Deprecated, removed in 0.4.0; use `espn_nbasl_gs_news` instead. ESPN answers this team route with an empty object. |
| [espn_nbasl_gs_team_leaders](site/team.md#espn_nbasl_gs_team_leaders) | Deprecated, removed in 0.4.0; use `espn_nbasl_gs_season_type_leaders` instead. ESPN answers this team route with an empty object. |

## Other

| Function | Summary |
|---|---|
| [espn_nbasl_gs_scoreboard](site/other.md#espn_nbasl_gs_scoreboard) | Scoreboard. |
| [espn_nbasl_gs_summary](site/other.md#espn_nbasl_gs_summary) | Summary. |
| [espn_nbasl_gs_calendar](site/other.md#espn_nbasl_gs_calendar) | Deprecated, removed in 0.4.0; use `espn_nbasl_gs_league_calendar` instead. ESPN answers this league route with HTTP 404. |
| [espn_nbasl_gs_news](site/other.md#espn_nbasl_gs_news) | News. |
| [espn_nbasl_gs_injuries](site/other.md#espn_nbasl_gs_injuries) | Injuries. |
| [espn_nbasl_gs_transactions](site/other.md#espn_nbasl_gs_transactions) | Transactions. |
| [espn_nbasl_gs_conferences](site/other.md#espn_nbasl_gs_conferences) | Conferences. |
| [espn_nbasl_gs_statistics_league](site/other.md#espn_nbasl_gs_statistics_league) | Statistics league. |
| [espn_nbasl_gs_draft](site/other.md#espn_nbasl_gs_draft) | Draft. |
| [espn_nbasl_gs_player_info](site/other.md#espn_nbasl_gs_player_info) | Deprecated, removed in 0.4.0; use `espn_nbasl_gs_player_core` instead. ESPN answers this athlete route with HTTP 404. |
| [espn_nbasl_gs_player_news](site/other.md#espn_nbasl_gs_player_news) | Deprecated, removed in 0.4.0; use `espn_nbasl_gs_player_overview` instead. ESPN answers this athlete route with no news of the athlete. The overview's parsed … |
| [espn_nbasl_gs_standings](site/other.md#espn_nbasl_gs_standings) | Standings. |
