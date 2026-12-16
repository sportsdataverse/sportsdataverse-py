---
title: Liga MX — ESPN site API (v2)
sidebar_label: ESPN site API (v2)
description: "Liga MX — ESPN site API (v2) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 20
toc_max_heading_level: 2
---
# Liga MX — ESPN site API (v2)

`sportsdataverse.soccer.ligamx` — 23 endpoints.

## Team

| Function | Summary |
|---|---|
| [espn_ligamx_teams_site](site/team.md#espn_ligamx_teams_site) | Teams site. |
| [espn_ligamx_team](site/team.md#espn_ligamx_team) | Team. |
| [espn_ligamx_team_roster](site/team.md#espn_ligamx_team_roster) | Team roster. |
| [espn_ligamx_team_schedule](site/team.md#espn_ligamx_team_schedule) | Team schedule. |
| [espn_ligamx_team_record](site/team.md#espn_ligamx_team_record) | Deprecated, removed in 0.4.0; use `espn_ligamx_team` instead. ESPN answers this team route with an empty object. |
| [espn_ligamx_team_depthcharts](site/team.md#espn_ligamx_team_depthcharts) | Team depth charts. |
| [espn_ligamx_team_injuries](site/team.md#espn_ligamx_team_injuries) | Deprecated, removed in 0.4.0; use `espn_ligamx_injuries` instead. ESPN answers this team route with an empty object. |
| [espn_ligamx_team_transactions](site/team.md#espn_ligamx_team_transactions) | Deprecated, removed in 0.4.0; use `espn_ligamx_transactions` instead. ESPN answers this team route with an empty object. |
| [espn_ligamx_team_history](site/team.md#espn_ligamx_team_history) | Deprecated, removed in 0.4.0. ESPN answers this team route with an empty object. |
| [espn_ligamx_team_news](site/team.md#espn_ligamx_team_news) | Deprecated, removed in 0.4.0; use `espn_ligamx_news` instead. ESPN answers this team route with an empty object. |
| [espn_ligamx_team_leaders](site/team.md#espn_ligamx_team_leaders) | Deprecated, removed in 0.4.0; use `espn_ligamx_season_type_leaders` instead. ESPN answers this team route with an empty object. |

## Other

| Function | Summary |
|---|---|
| [espn_ligamx_scoreboard](site/other.md#espn_ligamx_scoreboard) | Scoreboard. |
| [espn_ligamx_summary](site/other.md#espn_ligamx_summary) | Summary. |
| [espn_ligamx_calendar](site/other.md#espn_ligamx_calendar) | Deprecated, removed in 0.4.0; use `espn_ligamx_league_calendar` instead. ESPN answers this league route with HTTP 404. |
| [espn_ligamx_news](site/other.md#espn_ligamx_news) | News. |
| [espn_ligamx_injuries](site/other.md#espn_ligamx_injuries) | Injuries. |
| [espn_ligamx_transactions](site/other.md#espn_ligamx_transactions) | Transactions. |
| [espn_ligamx_conferences](site/other.md#espn_ligamx_conferences) | Conferences. |
| [espn_ligamx_statistics_league](site/other.md#espn_ligamx_statistics_league) | Statistics league. |
| [espn_ligamx_draft](site/other.md#espn_ligamx_draft) | Draft. |
| [espn_ligamx_player_info](site/other.md#espn_ligamx_player_info) | Deprecated, removed in 0.4.0; use `espn_ligamx_player_core` instead. ESPN answers this athlete route with HTTP 404. |
| [espn_ligamx_player_news](site/other.md#espn_ligamx_player_news) | Deprecated, removed in 0.4.0; use `espn_ligamx_player_overview` instead. ESPN answers this athlete route with no news of the athlete. The overview's parsed … |
| [espn_ligamx_standings](site/other.md#espn_ligamx_standings) | Standings. |
