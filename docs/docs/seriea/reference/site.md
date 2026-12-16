---
title: Serie A — ESPN site API (v2)
sidebar_label: ESPN site API (v2)
description: "Serie A — ESPN site API (v2) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 20
toc_max_heading_level: 2
---
# Serie A — ESPN site API (v2)

`sportsdataverse.soccer.seriea` — 23 endpoints.

## Team

| Function | Summary |
|---|---|
| [espn_seriea_teams_site](site/team.md#espn_seriea_teams_site) | Teams site. |
| [espn_seriea_team](site/team.md#espn_seriea_team) | Team. |
| [espn_seriea_team_roster](site/team.md#espn_seriea_team_roster) | Team roster. |
| [espn_seriea_team_schedule](site/team.md#espn_seriea_team_schedule) | Team schedule. |
| [espn_seriea_team_record](site/team.md#espn_seriea_team_record) | Deprecated, removed in 0.4.0; use `espn_seriea_team` instead. ESPN answers this team route with an empty object. |
| [espn_seriea_team_depthcharts](site/team.md#espn_seriea_team_depthcharts) | Team depth charts. |
| [espn_seriea_team_injuries](site/team.md#espn_seriea_team_injuries) | Deprecated, removed in 0.4.0; use `espn_seriea_injuries` instead. ESPN answers this team route with an empty object. |
| [espn_seriea_team_transactions](site/team.md#espn_seriea_team_transactions) | Deprecated, removed in 0.4.0; use `espn_seriea_transactions` instead. ESPN answers this team route with an empty object. |
| [espn_seriea_team_history](site/team.md#espn_seriea_team_history) | Deprecated, removed in 0.4.0. ESPN answers this team route with an empty object. |
| [espn_seriea_team_news](site/team.md#espn_seriea_team_news) | Deprecated, removed in 0.4.0; use `espn_seriea_news` instead. ESPN answers this team route with an empty object. |
| [espn_seriea_team_leaders](site/team.md#espn_seriea_team_leaders) | Deprecated, removed in 0.4.0; use `espn_seriea_season_type_leaders` instead. ESPN answers this team route with an empty object. |

## Other

| Function | Summary |
|---|---|
| [espn_seriea_scoreboard](site/other.md#espn_seriea_scoreboard) | Scoreboard. |
| [espn_seriea_summary](site/other.md#espn_seriea_summary) | Summary. |
| [espn_seriea_calendar](site/other.md#espn_seriea_calendar) | Deprecated, removed in 0.4.0; use `espn_seriea_league_calendar` instead. ESPN answers this league route with HTTP 404. |
| [espn_seriea_news](site/other.md#espn_seriea_news) | News. |
| [espn_seriea_injuries](site/other.md#espn_seriea_injuries) | Injuries. |
| [espn_seriea_transactions](site/other.md#espn_seriea_transactions) | Transactions. |
| [espn_seriea_conferences](site/other.md#espn_seriea_conferences) | Conferences. |
| [espn_seriea_statistics_league](site/other.md#espn_seriea_statistics_league) | Statistics league. |
| [espn_seriea_draft](site/other.md#espn_seriea_draft) | Draft. |
| [espn_seriea_player_info](site/other.md#espn_seriea_player_info) | Deprecated, removed in 0.4.0; use `espn_seriea_player_core` instead. ESPN answers this athlete route with HTTP 404. |
| [espn_seriea_player_news](site/other.md#espn_seriea_player_news) | Deprecated, removed in 0.4.0; use `espn_seriea_player_overview` instead. ESPN answers this athlete route with no news of the athlete. The overview's parsed … |
| [espn_seriea_standings](site/other.md#espn_seriea_standings) | Standings. |
