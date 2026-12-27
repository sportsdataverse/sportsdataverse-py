---
title: Women's college hockey — ESPN site API (v2)
sidebar_label: ESPN site API (v2)
description: "Women's college hockey — ESPN site API (v2) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 20
toc_max_heading_level: 2
---
# Women's college hockey — ESPN site API (v2)

`sportsdataverse.hockey.wch` — 24 endpoints.

## Team

| Function | Summary |
|---|---|
| [espn_wch_teams_site](site/team.md#espn_wch_teams_site) | Teams site. |
| [espn_wch_team](site/team.md#espn_wch_team) | Team. |
| [espn_wch_team_roster](site/team.md#espn_wch_team_roster) | Team roster. |
| [espn_wch_team_schedule](site/team.md#espn_wch_team_schedule) | Team schedule. |
| [espn_wch_team_record](site/team.md#espn_wch_team_record) | Deprecated, removed in 0.4.0; use `espn_wch_team` instead. ESPN answers this team route with an empty object. |
| [espn_wch_team_depthcharts](site/team.md#espn_wch_team_depthcharts) | Team depth charts. |
| [espn_wch_team_injuries](site/team.md#espn_wch_team_injuries) | Deprecated, removed in 0.4.0; use `espn_wch_injuries` instead. ESPN answers this team route with an empty object. |
| [espn_wch_team_transactions](site/team.md#espn_wch_team_transactions) | Deprecated, removed in 0.4.0; use `espn_wch_transactions` instead. ESPN answers this team route with an empty object. |
| [espn_wch_team_history](site/team.md#espn_wch_team_history) | Deprecated, removed in 0.4.0. ESPN answers this team route with an empty object. |
| [espn_wch_team_news](site/team.md#espn_wch_team_news) | Deprecated, removed in 0.4.0; use `espn_wch_news` instead. ESPN answers this team route with an empty object. |
| [espn_wch_team_leaders](site/team.md#espn_wch_team_leaders) | Deprecated, removed in 0.4.0; use `espn_wch_season_type_leaders` instead. ESPN answers this team route with an empty object. |

## Other

| Function | Summary |
|---|---|
| [espn_wch_scoreboard](site/other.md#espn_wch_scoreboard) | Scoreboard. |
| [espn_wch_summary](site/other.md#espn_wch_summary) | Summary. |
| [espn_wch_calendar](site/other.md#espn_wch_calendar) | Deprecated, removed in 0.4.0; use `espn_wch_league_calendar` instead. ESPN answers this league route with HTTP 404. |
| [espn_wch_news](site/other.md#espn_wch_news) | News. |
| [espn_wch_injuries](site/other.md#espn_wch_injuries) | Injuries. |
| [espn_wch_transactions](site/other.md#espn_wch_transactions) | Transactions. |
| [espn_wch_conferences](site/other.md#espn_wch_conferences) | Conferences. |
| [espn_wch_statistics_league](site/other.md#espn_wch_statistics_league) | Statistics league. |
| [espn_wch_draft](site/other.md#espn_wch_draft) | Draft. |
| [espn_wch_player_info](site/other.md#espn_wch_player_info) | Deprecated, removed in 0.4.0; use `espn_wch_player_core` instead. ESPN answers this athlete route with HTTP 404. |
| [espn_wch_player_news](site/other.md#espn_wch_player_news) | Deprecated, removed in 0.4.0; use `espn_wch_player_overview` instead. ESPN answers this athlete route with no news of the athlete. The overview's parsed frame … |
| [espn_wch_standings](site/other.md#espn_wch_standings) | Standings. |
| [espn_wch_rankings](site/other.md#espn_wch_rankings) | Rankings. |
