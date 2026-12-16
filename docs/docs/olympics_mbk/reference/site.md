---
title: Olympics men's basketball — ESPN site API (v2)
sidebar_label: ESPN site API (v2)
description: "Olympics men's basketball — ESPN site API (v2) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 20
toc_max_heading_level: 2
---
# Olympics men's basketball — ESPN site API (v2)

`sportsdataverse.basketball.olympics_mbk` — 23 endpoints.

## Team

| Function | Summary |
|---|---|
| [espn_olympics_mbk_teams_site](site/team.md#espn_olympics_mbk_teams_site) | Teams site. |
| [espn_olympics_mbk_team](site/team.md#espn_olympics_mbk_team) | Team. |
| [espn_olympics_mbk_team_roster](site/team.md#espn_olympics_mbk_team_roster) | Team roster. |
| [espn_olympics_mbk_team_schedule](site/team.md#espn_olympics_mbk_team_schedule) | Team schedule. |
| [espn_olympics_mbk_team_record](site/team.md#espn_olympics_mbk_team_record) | Deprecated, removed in 0.4.0; use `espn_olympics_mbk_team` instead. ESPN answers this team route with an empty object. |
| [espn_olympics_mbk_team_depthcharts](site/team.md#espn_olympics_mbk_team_depthcharts) | Team depth charts. |
| [espn_olympics_mbk_team_injuries](site/team.md#espn_olympics_mbk_team_injuries) | Deprecated, removed in 0.4.0; use `espn_olympics_mbk_injuries` instead. ESPN answers this team route with an empty object. |
| [espn_olympics_mbk_team_transactions](site/team.md#espn_olympics_mbk_team_transactions) | Deprecated, removed in 0.4.0; use `espn_olympics_mbk_transactions` instead. ESPN answers this team route with an empty object. |
| [espn_olympics_mbk_team_history](site/team.md#espn_olympics_mbk_team_history) | Deprecated, removed in 0.4.0. ESPN answers this team route with an empty object. |
| [espn_olympics_mbk_team_news](site/team.md#espn_olympics_mbk_team_news) | Deprecated, removed in 0.4.0; use `espn_olympics_mbk_news` instead. ESPN answers this team route with an empty object. |
| [espn_olympics_mbk_team_leaders](site/team.md#espn_olympics_mbk_team_leaders) | Deprecated, removed in 0.4.0; use `espn_olympics_mbk_season_type_leaders` instead. ESPN answers this team route with an empty object. |

## Other

| Function | Summary |
|---|---|
| [espn_olympics_mbk_scoreboard](site/other.md#espn_olympics_mbk_scoreboard) | Scoreboard. |
| [espn_olympics_mbk_summary](site/other.md#espn_olympics_mbk_summary) | Summary. |
| [espn_olympics_mbk_calendar](site/other.md#espn_olympics_mbk_calendar) | Deprecated, removed in 0.4.0; use `espn_olympics_mbk_league_calendar` instead. ESPN answers this league route with HTTP 404. |
| [espn_olympics_mbk_news](site/other.md#espn_olympics_mbk_news) | News. |
| [espn_olympics_mbk_injuries](site/other.md#espn_olympics_mbk_injuries) | Injuries. |
| [espn_olympics_mbk_transactions](site/other.md#espn_olympics_mbk_transactions) | Transactions. |
| [espn_olympics_mbk_conferences](site/other.md#espn_olympics_mbk_conferences) | Conferences. |
| [espn_olympics_mbk_statistics_league](site/other.md#espn_olympics_mbk_statistics_league) | Statistics league. |
| [espn_olympics_mbk_draft](site/other.md#espn_olympics_mbk_draft) | Draft. |
| [espn_olympics_mbk_player_info](site/other.md#espn_olympics_mbk_player_info) | Deprecated, removed in 0.4.0; use `espn_olympics_mbk_player_core` instead. ESPN answers this athlete route with HTTP 404. |
| [espn_olympics_mbk_player_news](site/other.md#espn_olympics_mbk_player_news) | Deprecated, removed in 0.4.0; use `espn_olympics_mbk_player_overview` instead. ESPN answers this athlete route with no news of the athlete. The overview's … |
| [espn_olympics_mbk_standings](site/other.md#espn_olympics_mbk_standings) | Standings. |
