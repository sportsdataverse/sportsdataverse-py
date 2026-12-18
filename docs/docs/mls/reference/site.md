---
title: MLS — ESPN site API (v2)
sidebar_label: ESPN site API (v2)
description: "MLS — ESPN site API (v2) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 20
toc_max_heading_level: 2
---
# MLS — ESPN site API (v2)

`sportsdataverse.soccer.mls` — 23 endpoints.

## Team

| Function | Summary |
|---|---|
| [espn_mls_teams_site](site/team.md#espn_mls_teams_site) | Teams site. |
| [espn_mls_team](site/team.md#espn_mls_team) | Team. |
| [espn_mls_team_roster](site/team.md#espn_mls_team_roster) | Team roster. |
| [espn_mls_team_schedule](site/team.md#espn_mls_team_schedule) | Team schedule. |
| [espn_mls_team_record](site/team.md#espn_mls_team_record) | Deprecated, removed in 0.4.0; use `espn_mls_team` instead. ESPN answers this team route with an empty object. |
| [espn_mls_team_depthcharts](site/team.md#espn_mls_team_depthcharts) | Team depth charts. |
| [espn_mls_team_injuries](site/team.md#espn_mls_team_injuries) | Deprecated, removed in 0.4.0; use `espn_mls_injuries` instead. ESPN answers this team route with an empty object. |
| [espn_mls_team_transactions](site/team.md#espn_mls_team_transactions) | Deprecated, removed in 0.4.0; use `espn_mls_transactions` instead. ESPN answers this team route with an empty object. |
| [espn_mls_team_history](site/team.md#espn_mls_team_history) | Deprecated, removed in 0.4.0. ESPN answers this team route with an empty object. |
| [espn_mls_team_news](site/team.md#espn_mls_team_news) | Deprecated, removed in 0.4.0; use `espn_mls_news` instead. ESPN answers this team route with an empty object. |
| [espn_mls_team_leaders](site/team.md#espn_mls_team_leaders) | Deprecated, removed in 0.4.0; use `espn_mls_season_type_leaders` instead. ESPN answers this team route with an empty object. |

## Other

| Function | Summary |
|---|---|
| [espn_mls_scoreboard](site/other.md#espn_mls_scoreboard) | Scoreboard. |
| [espn_mls_summary](site/other.md#espn_mls_summary) | Summary. |
| [espn_mls_calendar](site/other.md#espn_mls_calendar) | Deprecated, removed in 0.4.0; use `espn_mls_league_calendar` instead. ESPN answers this league route with HTTP 404. |
| [espn_mls_news](site/other.md#espn_mls_news) | News. |
| [espn_mls_injuries](site/other.md#espn_mls_injuries) | Injuries. |
| [espn_mls_transactions](site/other.md#espn_mls_transactions) | Transactions. |
| [espn_mls_conferences](site/other.md#espn_mls_conferences) | Conferences. |
| [espn_mls_statistics_league](site/other.md#espn_mls_statistics_league) | Statistics league. |
| [espn_mls_draft](site/other.md#espn_mls_draft) | Draft. |
| [espn_mls_player_info](site/other.md#espn_mls_player_info) | Deprecated, removed in 0.4.0; use `espn_mls_player_core` instead. ESPN answers this athlete route with HTTP 404. |
| [espn_mls_player_news](site/other.md#espn_mls_player_news) | Deprecated, removed in 0.4.0; use `espn_mls_player_overview` instead. ESPN answers this athlete route with no news of the athlete. The overview's parsed frame … |
| [espn_mls_standings](site/other.md#espn_mls_standings) | Standings. |
