---
title: NBA Summer League (Utah) — ESPN site API (v2)
sidebar_label: ESPN site API (v2)
description: "NBA Summer League (Utah) — ESPN site API (v2) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 20
toc_max_heading_level: 2
---
# NBA Summer League (Utah) — ESPN site API (v2)

`sportsdataverse.basketball.nbasl_ut` — 23 endpoints.

## Team

| Function | Summary |
|---|---|
| [espn_nbasl_ut_teams_site](site/team.md#espn_nbasl_ut_teams_site) | Teams site. |
| [espn_nbasl_ut_team](site/team.md#espn_nbasl_ut_team) | Team. |
| [espn_nbasl_ut_team_roster](site/team.md#espn_nbasl_ut_team_roster) | Team roster. |
| [espn_nbasl_ut_team_schedule](site/team.md#espn_nbasl_ut_team_schedule) | Team schedule. |
| [espn_nbasl_ut_team_record](site/team.md#espn_nbasl_ut_team_record) | Deprecated, removed in 0.4.0; use `espn_nbasl_ut_team` instead. ESPN answers this team route with an empty object. |
| [espn_nbasl_ut_team_depthcharts](site/team.md#espn_nbasl_ut_team_depthcharts) | Team depth charts. |
| [espn_nbasl_ut_team_injuries](site/team.md#espn_nbasl_ut_team_injuries) | Deprecated, removed in 0.4.0; use `espn_nbasl_ut_injuries` instead. ESPN answers this team route with an empty object. |
| [espn_nbasl_ut_team_transactions](site/team.md#espn_nbasl_ut_team_transactions) | Deprecated, removed in 0.4.0; use `espn_nbasl_ut_transactions` instead. ESPN answers this team route with an empty object. |
| [espn_nbasl_ut_team_history](site/team.md#espn_nbasl_ut_team_history) | Deprecated, removed in 0.4.0. ESPN answers this team route with an empty object. |
| [espn_nbasl_ut_team_news](site/team.md#espn_nbasl_ut_team_news) | Deprecated, removed in 0.4.0; use `espn_nbasl_ut_news` instead. ESPN answers this team route with an empty object. |
| [espn_nbasl_ut_team_leaders](site/team.md#espn_nbasl_ut_team_leaders) | Deprecated, removed in 0.4.0; use `espn_nbasl_ut_season_type_leaders` instead. ESPN answers this team route with an empty object. |

## Other

| Function | Summary |
|---|---|
| [espn_nbasl_ut_scoreboard](site/other.md#espn_nbasl_ut_scoreboard) | Scoreboard. |
| [espn_nbasl_ut_summary](site/other.md#espn_nbasl_ut_summary) | Summary. |
| [espn_nbasl_ut_calendar](site/other.md#espn_nbasl_ut_calendar) | Deprecated, removed in 0.4.0; use `espn_nbasl_ut_league_calendar` instead. ESPN answers this league route with HTTP 404. |
| [espn_nbasl_ut_news](site/other.md#espn_nbasl_ut_news) | News. |
| [espn_nbasl_ut_injuries](site/other.md#espn_nbasl_ut_injuries) | Injuries. |
| [espn_nbasl_ut_transactions](site/other.md#espn_nbasl_ut_transactions) | Transactions. |
| [espn_nbasl_ut_conferences](site/other.md#espn_nbasl_ut_conferences) | Conferences. |
| [espn_nbasl_ut_statistics_league](site/other.md#espn_nbasl_ut_statistics_league) | Statistics league. |
| [espn_nbasl_ut_draft](site/other.md#espn_nbasl_ut_draft) | Draft. |
| [espn_nbasl_ut_player_info](site/other.md#espn_nbasl_ut_player_info) | Deprecated, removed in 0.4.0; use `espn_nbasl_ut_player_core` instead. ESPN answers this athlete route with HTTP 404. |
| [espn_nbasl_ut_player_news](site/other.md#espn_nbasl_ut_player_news) | Deprecated, removed in 0.4.0; use `espn_nbasl_ut_player_overview` instead. ESPN answers this athlete route with no news of the athlete. The overview's parsed … |
| [espn_nbasl_ut_standings](site/other.md#espn_nbasl_ut_standings) | Standings. |
