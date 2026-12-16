---
title: UEFA Champions League — ESPN site API (v2)
sidebar_label: ESPN site API (v2)
description: "UEFA Champions League — ESPN site API (v2) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 20
toc_max_heading_level: 2
---
# UEFA Champions League — ESPN site API (v2)

`sportsdataverse.soccer.ucl` — 23 endpoints.

## Team

| Function | Summary |
|---|---|
| [espn_ucl_teams_site](site/team.md#espn_ucl_teams_site) | Teams site. |
| [espn_ucl_team](site/team.md#espn_ucl_team) | Team. |
| [espn_ucl_team_roster](site/team.md#espn_ucl_team_roster) | Team roster. |
| [espn_ucl_team_schedule](site/team.md#espn_ucl_team_schedule) | Team schedule. |
| [espn_ucl_team_record](site/team.md#espn_ucl_team_record) | Deprecated, removed in 0.4.0; use `espn_ucl_team` instead. ESPN answers this team route with an empty object. |
| [espn_ucl_team_depthcharts](site/team.md#espn_ucl_team_depthcharts) | Team depth charts. |
| [espn_ucl_team_injuries](site/team.md#espn_ucl_team_injuries) | Deprecated, removed in 0.4.0; use `espn_ucl_injuries` instead. ESPN answers this team route with an empty object. |
| [espn_ucl_team_transactions](site/team.md#espn_ucl_team_transactions) | Deprecated, removed in 0.4.0; use `espn_ucl_transactions` instead. ESPN answers this team route with an empty object. |
| [espn_ucl_team_history](site/team.md#espn_ucl_team_history) | Deprecated, removed in 0.4.0. ESPN answers this team route with an empty object. |
| [espn_ucl_team_news](site/team.md#espn_ucl_team_news) | Deprecated, removed in 0.4.0; use `espn_ucl_news` instead. ESPN answers this team route with an empty object. |
| [espn_ucl_team_leaders](site/team.md#espn_ucl_team_leaders) | Deprecated, removed in 0.4.0; use `espn_ucl_season_type_leaders` instead. ESPN answers this team route with an empty object. |

## Other

| Function | Summary |
|---|---|
| [espn_ucl_scoreboard](site/other.md#espn_ucl_scoreboard) | Scoreboard. |
| [espn_ucl_summary](site/other.md#espn_ucl_summary) | Summary. |
| [espn_ucl_calendar](site/other.md#espn_ucl_calendar) | Deprecated, removed in 0.4.0; use `espn_ucl_league_calendar` instead. ESPN answers this league route with HTTP 404. |
| [espn_ucl_news](site/other.md#espn_ucl_news) | News. |
| [espn_ucl_injuries](site/other.md#espn_ucl_injuries) | Injuries. |
| [espn_ucl_transactions](site/other.md#espn_ucl_transactions) | Transactions. |
| [espn_ucl_conferences](site/other.md#espn_ucl_conferences) | Conferences. |
| [espn_ucl_statistics_league](site/other.md#espn_ucl_statistics_league) | Statistics league. |
| [espn_ucl_draft](site/other.md#espn_ucl_draft) | Draft. |
| [espn_ucl_player_info](site/other.md#espn_ucl_player_info) | Deprecated, removed in 0.4.0; use `espn_ucl_player_core` instead. ESPN answers this athlete route with HTTP 404. |
| [espn_ucl_player_news](site/other.md#espn_ucl_player_news) | Deprecated, removed in 0.4.0; use `espn_ucl_player_overview` instead. ESPN answers this athlete route with no news of the athlete. The overview's parsed frame … |
| [espn_ucl_standings](site/other.md#espn_ucl_standings) | Standings. |
