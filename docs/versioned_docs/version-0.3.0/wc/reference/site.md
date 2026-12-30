---
title: FIFA World Cup — ESPN site API (v2)
sidebar_label: ESPN site API (v2)
description: "FIFA World Cup — ESPN site API (v2) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 20
toc_max_heading_level: 2
---
# FIFA World Cup — ESPN site API (v2)

`sportsdataverse.soccer.wc` — 23 endpoints.

## Team

| Function | Summary |
|---|---|
| [espn_wc_teams_site](site/team.md#espn_wc_teams_site) | Teams site. |
| [espn_wc_team](site/team.md#espn_wc_team) | Team. |
| [espn_wc_team_roster](site/team.md#espn_wc_team_roster) | Team roster. |
| [espn_wc_team_schedule](site/team.md#espn_wc_team_schedule) | Team schedule. |
| [espn_wc_team_record](site/team.md#espn_wc_team_record) | Deprecated, removed in 0.4.0; use `espn_wc_team` instead. ESPN answers this team route with an empty object. |
| [espn_wc_team_depthcharts](site/team.md#espn_wc_team_depthcharts) | Team depth charts. |
| [espn_wc_team_injuries](site/team.md#espn_wc_team_injuries) | Deprecated, removed in 0.4.0; use `espn_wc_injuries` instead. ESPN answers this team route with an empty object. |
| [espn_wc_team_transactions](site/team.md#espn_wc_team_transactions) | Deprecated, removed in 0.4.0; use `espn_wc_transactions` instead. ESPN answers this team route with an empty object. |
| [espn_wc_team_history](site/team.md#espn_wc_team_history) | Deprecated, removed in 0.4.0. ESPN answers this team route with an empty object. |
| [espn_wc_team_news](site/team.md#espn_wc_team_news) | Deprecated, removed in 0.4.0; use `espn_wc_news` instead. ESPN answers this team route with an empty object. |
| [espn_wc_team_leaders](site/team.md#espn_wc_team_leaders) | Deprecated, removed in 0.4.0; use `espn_wc_season_type_leaders` instead. ESPN answers this team route with an empty object. |

## Other

| Function | Summary |
|---|---|
| [espn_wc_scoreboard](site/other.md#espn_wc_scoreboard) | Scoreboard. |
| [espn_wc_summary](site/other.md#espn_wc_summary) | Summary. |
| [espn_wc_calendar](site/other.md#espn_wc_calendar) | Deprecated, removed in 0.4.0; use `espn_wc_league_calendar` instead. ESPN answers this league route with HTTP 404. |
| [espn_wc_news](site/other.md#espn_wc_news) | News. |
| [espn_wc_injuries](site/other.md#espn_wc_injuries) | Injuries. |
| [espn_wc_transactions](site/other.md#espn_wc_transactions) | Transactions. |
| [espn_wc_conferences](site/other.md#espn_wc_conferences) | Conferences. |
| [espn_wc_statistics_league](site/other.md#espn_wc_statistics_league) | Statistics league. |
| [espn_wc_draft](site/other.md#espn_wc_draft) | Draft. |
| [espn_wc_player_info](site/other.md#espn_wc_player_info) | Deprecated, removed in 0.4.0; use `espn_wc_player_core` instead. ESPN answers this athlete route with HTTP 404. |
| [espn_wc_player_news](site/other.md#espn_wc_player_news) | Deprecated, removed in 0.4.0; use `espn_wc_player_overview` instead. ESPN answers this athlete route with no news of the athlete. The overview's parsed frame … |
| [espn_wc_standings](site/other.md#espn_wc_standings) | Standings. |
