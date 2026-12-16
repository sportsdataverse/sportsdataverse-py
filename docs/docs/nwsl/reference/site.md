---
title: NWSL — ESPN site API (v2)
sidebar_label: ESPN site API (v2)
description: "NWSL — ESPN site API (v2) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 20
toc_max_heading_level: 2
---
# NWSL — ESPN site API (v2)

`sportsdataverse.soccer.nwsl` — 23 endpoints.

## Team

| Function | Summary |
|---|---|
| [espn_nwsl_teams_site](site/team.md#espn_nwsl_teams_site) | Teams site. |
| [espn_nwsl_team](site/team.md#espn_nwsl_team) | Team. |
| [espn_nwsl_team_roster](site/team.md#espn_nwsl_team_roster) | Team roster. |
| [espn_nwsl_team_schedule](site/team.md#espn_nwsl_team_schedule) | Team schedule. |
| [espn_nwsl_team_record](site/team.md#espn_nwsl_team_record) | Deprecated, removed in 0.4.0; use `espn_nwsl_team` instead. ESPN answers this team route with an empty object. |
| [espn_nwsl_team_depthcharts](site/team.md#espn_nwsl_team_depthcharts) | Team depth charts. |
| [espn_nwsl_team_injuries](site/team.md#espn_nwsl_team_injuries) | Deprecated, removed in 0.4.0; use `espn_nwsl_injuries` instead. ESPN answers this team route with an empty object. |
| [espn_nwsl_team_transactions](site/team.md#espn_nwsl_team_transactions) | Deprecated, removed in 0.4.0; use `espn_nwsl_transactions` instead. ESPN answers this team route with an empty object. |
| [espn_nwsl_team_history](site/team.md#espn_nwsl_team_history) | Deprecated, removed in 0.4.0. ESPN answers this team route with an empty object. |
| [espn_nwsl_team_news](site/team.md#espn_nwsl_team_news) | Deprecated, removed in 0.4.0; use `espn_nwsl_news` instead. ESPN answers this team route with an empty object. |
| [espn_nwsl_team_leaders](site/team.md#espn_nwsl_team_leaders) | Deprecated, removed in 0.4.0; use `espn_nwsl_season_type_leaders` instead. ESPN answers this team route with an empty object. |

## Other

| Function | Summary |
|---|---|
| [espn_nwsl_scoreboard](site/other.md#espn_nwsl_scoreboard) | Scoreboard. |
| [espn_nwsl_summary](site/other.md#espn_nwsl_summary) | Summary. |
| [espn_nwsl_calendar](site/other.md#espn_nwsl_calendar) | Deprecated, removed in 0.4.0; use `espn_nwsl_league_calendar` instead. ESPN answers this league route with HTTP 404. |
| [espn_nwsl_news](site/other.md#espn_nwsl_news) | News. |
| [espn_nwsl_injuries](site/other.md#espn_nwsl_injuries) | Injuries. |
| [espn_nwsl_transactions](site/other.md#espn_nwsl_transactions) | Transactions. |
| [espn_nwsl_conferences](site/other.md#espn_nwsl_conferences) | Conferences. |
| [espn_nwsl_statistics_league](site/other.md#espn_nwsl_statistics_league) | Statistics league. |
| [espn_nwsl_draft](site/other.md#espn_nwsl_draft) | Draft. |
| [espn_nwsl_player_info](site/other.md#espn_nwsl_player_info) | Deprecated, removed in 0.4.0; use `espn_nwsl_player_core` instead. ESPN answers this athlete route with HTTP 404. |
| [espn_nwsl_player_news](site/other.md#espn_nwsl_player_news) | Deprecated, removed in 0.4.0; use `espn_nwsl_player_overview` instead. ESPN answers this athlete route with no news of the athlete. The overview's parsed frame … |
| [espn_nwsl_standings](site/other.md#espn_nwsl_standings) | Standings. |
