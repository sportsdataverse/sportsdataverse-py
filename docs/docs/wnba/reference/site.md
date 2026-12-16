---
title: WNBA — ESPN site API (v2)
sidebar_label: ESPN site API (v2)
description: "WNBA — ESPN site API (v2) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 20
toc_max_heading_level: 2
---
# WNBA — ESPN site API (v2)

`sportsdataverse.wnba` — 23 endpoints.

## Team

| Function | Summary |
|---|---|
| [espn_wnba_teams_site](site/team.md#espn_wnba_teams_site) | Teams site. |
| [espn_wnba_team](site/team.md#espn_wnba_team) | Team. |
| [espn_wnba_team_roster_site](site/team.md#espn_wnba_team_roster_site) | Team roster. |
| [espn_wnba_team_schedule](site/team.md#espn_wnba_team_schedule) | Team schedule. |
| [espn_wnba_team_record](site/team.md#espn_wnba_team_record) | Deprecated, removed in 0.4.0; use `espn_wnba_team` instead. ESPN answers this team route with an empty object. |
| [espn_wnba_team_depthcharts](site/team.md#espn_wnba_team_depthcharts) | Team depth charts. |
| [espn_wnba_team_injuries](site/team.md#espn_wnba_team_injuries) | Deprecated, removed in 0.4.0; use `espn_wnba_injuries` instead. ESPN answers this team route with an empty object. |
| [espn_wnba_team_transactions](site/team.md#espn_wnba_team_transactions) | Deprecated, removed in 0.4.0; use `espn_wnba_transactions` instead. ESPN answers this team route with an empty object. |
| [espn_wnba_team_history](site/team.md#espn_wnba_team_history) | Deprecated, removed in 0.4.0. ESPN answers this team route with an empty object. |
| [espn_wnba_team_news](site/team.md#espn_wnba_team_news) | Deprecated, removed in 0.4.0; use `espn_wnba_news` instead. ESPN answers this team route with an empty object. |
| [espn_wnba_team_leaders](site/team.md#espn_wnba_team_leaders) | Deprecated, removed in 0.4.0; use `espn_wnba_season_type_leaders` instead. ESPN answers this team route with an empty object. |

## Other

| Function | Summary |
|---|---|
| [espn_wnba_scoreboard](site/other.md#espn_wnba_scoreboard) | Scoreboard. |
| [espn_wnba_summary](site/other.md#espn_wnba_summary) | Summary. |
| [espn_wnba_calendar_site](site/other.md#espn_wnba_calendar_site) | Deprecated, removed in 0.4.0; use `espn_wnba_league_calendar` instead. ESPN answers this league route with HTTP 404. |
| [espn_wnba_news](site/other.md#espn_wnba_news) | News. |
| [espn_wnba_injuries](site/other.md#espn_wnba_injuries) | Injuries. |
| [espn_wnba_transactions](site/other.md#espn_wnba_transactions) | Transactions. |
| [espn_wnba_conferences](site/other.md#espn_wnba_conferences) | Conferences. |
| [espn_wnba_statistics_league](site/other.md#espn_wnba_statistics_league) | Statistics league. |
| [espn_wnba_draft_site](site/other.md#espn_wnba_draft_site) | Draft. |
| [espn_wnba_player_info](site/other.md#espn_wnba_player_info) | Deprecated, removed in 0.4.0; use `espn_wnba_player_core` instead. ESPN answers this athlete route with HTTP 404. |
| [espn_wnba_player_news](site/other.md#espn_wnba_player_news) | Deprecated, removed in 0.4.0; use `espn_wnba_player_overview` instead. ESPN answers this athlete route with no news of the athlete. The overview's parsed frame … |
| [espn_wnba_standings_site](site/other.md#espn_wnba_standings_site) | Standings. |
