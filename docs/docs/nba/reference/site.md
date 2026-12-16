---
title: NBA — ESPN site API (v2)
sidebar_label: ESPN site API (v2)
description: "NBA — ESPN site API (v2) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 20
toc_max_heading_level: 2
---
# NBA — ESPN site API (v2)

`sportsdataverse.nba` — 23 endpoints.

## Team

| Function | Summary |
|---|---|
| [espn_nba_teams_site](site/team.md#espn_nba_teams_site) | Teams site. |
| [espn_nba_team](site/team.md#espn_nba_team) | Team. |
| [espn_nba_team_roster](site/team.md#espn_nba_team_roster) | Team roster. |
| [espn_nba_team_schedule](site/team.md#espn_nba_team_schedule) | Team schedule. |
| [espn_nba_team_record](site/team.md#espn_nba_team_record) | Deprecated, removed in 0.4.0; use `espn_nba_team` instead. ESPN answers this team route with an empty object. |
| [espn_nba_team_depthcharts](site/team.md#espn_nba_team_depthcharts) | Team depth charts. |
| [espn_nba_team_injuries](site/team.md#espn_nba_team_injuries) | Deprecated, removed in 0.4.0; use `espn_nba_injuries` instead. ESPN answers this team route with an empty object. |
| [espn_nba_team_transactions](site/team.md#espn_nba_team_transactions) | Deprecated, removed in 0.4.0; use `espn_nba_transactions` instead. ESPN answers this team route with an empty object. |
| [espn_nba_team_history](site/team.md#espn_nba_team_history) | Deprecated, removed in 0.4.0. ESPN answers this team route with an empty object. |
| [espn_nba_team_news](site/team.md#espn_nba_team_news) | Deprecated, removed in 0.4.0; use `espn_nba_news` instead. ESPN answers this team route with an empty object. |
| [espn_nba_team_leaders](site/team.md#espn_nba_team_leaders) | Deprecated, removed in 0.4.0; use `espn_nba_season_type_leaders` instead. ESPN answers this team route with an empty object. |

## Other

| Function | Summary |
|---|---|
| [espn_nba_scoreboard](site/other.md#espn_nba_scoreboard) | Scoreboard. |
| [espn_nba_summary](site/other.md#espn_nba_summary) | Summary. |
| [espn_nba_calendar_site](site/other.md#espn_nba_calendar_site) | Deprecated, removed in 0.4.0; use `espn_nba_league_calendar` instead. ESPN answers this league route with HTTP 404. |
| [espn_nba_news](site/other.md#espn_nba_news) | News. |
| [espn_nba_injuries](site/other.md#espn_nba_injuries) | Injuries. |
| [espn_nba_transactions](site/other.md#espn_nba_transactions) | Transactions. |
| [espn_nba_conferences](site/other.md#espn_nba_conferences) | Conferences. |
| [espn_nba_statistics_league](site/other.md#espn_nba_statistics_league) | Statistics league. |
| [espn_nba_draft](site/other.md#espn_nba_draft) | Draft. |
| [espn_nba_player_info](site/other.md#espn_nba_player_info) | Deprecated, removed in 0.4.0; use `espn_nba_player_core` instead. ESPN answers this athlete route with HTTP 404. |
| [espn_nba_player_news](site/other.md#espn_nba_player_news) | Deprecated, removed in 0.4.0; use `espn_nba_player_overview` instead. ESPN answers this athlete route with no news of the athlete. The overview's parsed frame … |
| [espn_nba_standings](site/other.md#espn_nba_standings) | Standings. |
