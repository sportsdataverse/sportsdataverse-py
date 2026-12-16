---
title: UEFA Europa League — ESPN site API (v2)
sidebar_label: ESPN site API (v2)
description: "UEFA Europa League — ESPN site API (v2) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 20
toc_max_heading_level: 2
---
# UEFA Europa League — ESPN site API (v2)

`sportsdataverse.soccer.uel` — 23 endpoints.

## Team

| Function | Summary |
|---|---|
| [espn_uel_teams_site](site/team.md#espn_uel_teams_site) | Teams site. |
| [espn_uel_team](site/team.md#espn_uel_team) | Team. |
| [espn_uel_team_roster](site/team.md#espn_uel_team_roster) | Team roster. |
| [espn_uel_team_schedule](site/team.md#espn_uel_team_schedule) | Team schedule. |
| [espn_uel_team_record](site/team.md#espn_uel_team_record) | Deprecated, removed in 0.4.0; use `espn_uel_team` instead. ESPN answers this team route with an empty object. |
| [espn_uel_team_depthcharts](site/team.md#espn_uel_team_depthcharts) | Team depth charts. |
| [espn_uel_team_injuries](site/team.md#espn_uel_team_injuries) | Deprecated, removed in 0.4.0; use `espn_uel_injuries` instead. ESPN answers this team route with an empty object. |
| [espn_uel_team_transactions](site/team.md#espn_uel_team_transactions) | Deprecated, removed in 0.4.0; use `espn_uel_transactions` instead. ESPN answers this team route with an empty object. |
| [espn_uel_team_history](site/team.md#espn_uel_team_history) | Deprecated, removed in 0.4.0. ESPN answers this team route with an empty object. |
| [espn_uel_team_news](site/team.md#espn_uel_team_news) | Deprecated, removed in 0.4.0; use `espn_uel_news` instead. ESPN answers this team route with an empty object. |
| [espn_uel_team_leaders](site/team.md#espn_uel_team_leaders) | Deprecated, removed in 0.4.0; use `espn_uel_season_type_leaders` instead. ESPN answers this team route with an empty object. |

## Other

| Function | Summary |
|---|---|
| [espn_uel_scoreboard](site/other.md#espn_uel_scoreboard) | Scoreboard. |
| [espn_uel_summary](site/other.md#espn_uel_summary) | Summary. |
| [espn_uel_calendar](site/other.md#espn_uel_calendar) | Deprecated, removed in 0.4.0; use `espn_uel_league_calendar` instead. ESPN answers this league route with HTTP 404. |
| [espn_uel_news](site/other.md#espn_uel_news) | News. |
| [espn_uel_injuries](site/other.md#espn_uel_injuries) | Injuries. |
| [espn_uel_transactions](site/other.md#espn_uel_transactions) | Transactions. |
| [espn_uel_conferences](site/other.md#espn_uel_conferences) | Conferences. |
| [espn_uel_statistics_league](site/other.md#espn_uel_statistics_league) | Statistics league. |
| [espn_uel_draft](site/other.md#espn_uel_draft) | Draft. |
| [espn_uel_player_info](site/other.md#espn_uel_player_info) | Deprecated, removed in 0.4.0; use `espn_uel_player_core` instead. ESPN answers this athlete route with HTTP 404. |
| [espn_uel_player_news](site/other.md#espn_uel_player_news) | Deprecated, removed in 0.4.0; use `espn_uel_player_overview` instead. ESPN answers this athlete route with no news of the athlete. The overview's parsed frame … |
| [espn_uel_standings](site/other.md#espn_uel_standings) | Standings. |
