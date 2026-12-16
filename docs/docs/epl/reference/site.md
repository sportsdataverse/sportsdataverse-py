---
title: EPL — ESPN site API (v2)
sidebar_label: ESPN site API (v2)
description: "EPL — ESPN site API (v2) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 20
toc_max_heading_level: 2
---
# EPL — ESPN site API (v2)

`sportsdataverse.soccer.epl` — 23 endpoints.

## Team

| Function | Summary |
|---|---|
| [espn_epl_teams_site](site/team.md#espn_epl_teams_site) | Teams site. |
| [espn_epl_team](site/team.md#espn_epl_team) | Team. |
| [espn_epl_team_roster](site/team.md#espn_epl_team_roster) | Team roster. |
| [espn_epl_team_schedule](site/team.md#espn_epl_team_schedule) | Team schedule. |
| [espn_epl_team_record](site/team.md#espn_epl_team_record) | Deprecated, removed in 0.4.0; use `espn_epl_team` instead. ESPN answers this team route with an empty object. |
| [espn_epl_team_depthcharts](site/team.md#espn_epl_team_depthcharts) | Team depth charts. |
| [espn_epl_team_injuries](site/team.md#espn_epl_team_injuries) | Deprecated, removed in 0.4.0; use `espn_epl_injuries` instead. ESPN answers this team route with an empty object. |
| [espn_epl_team_transactions](site/team.md#espn_epl_team_transactions) | Deprecated, removed in 0.4.0; use `espn_epl_transactions` instead. ESPN answers this team route with an empty object. |
| [espn_epl_team_history](site/team.md#espn_epl_team_history) | Deprecated, removed in 0.4.0. ESPN answers this team route with an empty object. |
| [espn_epl_team_news](site/team.md#espn_epl_team_news) | Deprecated, removed in 0.4.0; use `espn_epl_news` instead. ESPN answers this team route with an empty object. |
| [espn_epl_team_leaders](site/team.md#espn_epl_team_leaders) | Deprecated, removed in 0.4.0; use `espn_epl_season_type_leaders` instead. ESPN answers this team route with an empty object. |

## Other

| Function | Summary |
|---|---|
| [espn_epl_scoreboard](site/other.md#espn_epl_scoreboard) | Scoreboard. |
| [espn_epl_summary](site/other.md#espn_epl_summary) | Summary. |
| [espn_epl_calendar](site/other.md#espn_epl_calendar) | Deprecated, removed in 0.4.0; use `espn_epl_league_calendar` instead. ESPN answers this league route with HTTP 404. |
| [espn_epl_news](site/other.md#espn_epl_news) | News. |
| [espn_epl_injuries](site/other.md#espn_epl_injuries) | Injuries. |
| [espn_epl_transactions](site/other.md#espn_epl_transactions) | Transactions. |
| [espn_epl_conferences](site/other.md#espn_epl_conferences) | Conferences. |
| [espn_epl_statistics_league](site/other.md#espn_epl_statistics_league) | Statistics league. |
| [espn_epl_draft](site/other.md#espn_epl_draft) | Draft. |
| [espn_epl_player_info](site/other.md#espn_epl_player_info) | Deprecated, removed in 0.4.0; use `espn_epl_player_core` instead. ESPN answers this athlete route with HTTP 404. |
| [espn_epl_player_news](site/other.md#espn_epl_player_news) | Deprecated, removed in 0.4.0; use `espn_epl_player_overview` instead. ESPN answers this athlete route with no news of the athlete. The overview's parsed frame … |
| [espn_epl_standings](site/other.md#espn_epl_standings) | Standings. |
