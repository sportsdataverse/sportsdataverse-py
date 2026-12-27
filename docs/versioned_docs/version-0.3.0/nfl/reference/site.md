---
title: NFL — ESPN site API (v2)
sidebar_label: ESPN site API (v2)
description: "NFL — ESPN site API (v2) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 20
toc_max_heading_level: 2
---
# NFL — ESPN site API (v2)

`sportsdataverse.nfl` — 23 endpoints.

## Team

| Function | Summary |
|---|---|
| [espn_nfl_teams_site](site/team.md#espn_nfl_teams_site) | Teams site. |
| [espn_nfl_team](site/team.md#espn_nfl_team) | Team. |
| [espn_nfl_team_roster](site/team.md#espn_nfl_team_roster) | Team roster. |
| [espn_nfl_team_schedule](site/team.md#espn_nfl_team_schedule) | Team schedule. |
| [espn_nfl_team_record](site/team.md#espn_nfl_team_record) | Deprecated, removed in 0.4.0; use `espn_nfl_team` instead. ESPN answers this team route with an empty object. |
| [espn_nfl_team_depthcharts](site/team.md#espn_nfl_team_depthcharts) | Team depth charts. |
| [espn_nfl_team_injuries](site/team.md#espn_nfl_team_injuries) | Deprecated, removed in 0.4.0; use `espn_nfl_injuries` instead. ESPN answers this team route with an empty object. |
| [espn_nfl_team_transactions](site/team.md#espn_nfl_team_transactions) | Deprecated, removed in 0.4.0; use `espn_nfl_transactions` instead. ESPN answers this team route with an empty object. |
| [espn_nfl_team_history](site/team.md#espn_nfl_team_history) | Deprecated, removed in 0.4.0. ESPN answers this team route with an empty object. |
| [espn_nfl_team_news](site/team.md#espn_nfl_team_news) | Deprecated, removed in 0.4.0; use `espn_nfl_news` instead. ESPN answers this team route with an empty object. |
| [espn_nfl_team_leaders](site/team.md#espn_nfl_team_leaders) | Deprecated, removed in 0.4.0; use `espn_nfl_season_type_leaders` instead. ESPN answers this team route with an empty object. |

## Other

| Function | Summary |
|---|---|
| [espn_nfl_scoreboard](site/other.md#espn_nfl_scoreboard) | Scoreboard. |
| [espn_nfl_summary](site/other.md#espn_nfl_summary) | Summary. |
| [espn_nfl_calendar_site](site/other.md#espn_nfl_calendar_site) | Deprecated, removed in 0.4.0; use `espn_nfl_league_calendar` instead. ESPN answers this league route with HTTP 404. |
| [espn_nfl_news](site/other.md#espn_nfl_news) | News. |
| [espn_nfl_injuries](site/other.md#espn_nfl_injuries) | Injuries. |
| [espn_nfl_transactions](site/other.md#espn_nfl_transactions) | Transactions. |
| [espn_nfl_conferences](site/other.md#espn_nfl_conferences) | Conferences. |
| [espn_nfl_statistics_league](site/other.md#espn_nfl_statistics_league) | Statistics league. |
| [espn_nfl_draft](site/other.md#espn_nfl_draft) | Draft. |
| [espn_nfl_player_info](site/other.md#espn_nfl_player_info) | Deprecated, removed in 0.4.0; use `espn_nfl_player_core` instead. ESPN answers this athlete route with HTTP 404. |
| [espn_nfl_player_news](site/other.md#espn_nfl_player_news) | Deprecated, removed in 0.4.0; use `espn_nfl_player_overview` instead. ESPN answers this athlete route with no news of the athlete. The overview's parsed frame … |
| [espn_nfl_standings](site/other.md#espn_nfl_standings) | Standings. |
