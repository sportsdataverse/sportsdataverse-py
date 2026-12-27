---
title: Women's college basketball — ESPN site API (v2)
sidebar_label: ESPN site API (v2)
description: "Women's college basketball — ESPN site API (v2) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 20
toc_max_heading_level: 2
---
# Women's college basketball — ESPN site API (v2)

`sportsdataverse.wbb` — 24 endpoints.

## Team

| Function | Summary |
|---|---|
| [espn_wbb_teams_site](site/team.md#espn_wbb_teams_site) | Teams site. |
| [espn_wbb_team](site/team.md#espn_wbb_team) | Team. |
| [espn_wbb_team_roster_site](site/team.md#espn_wbb_team_roster_site) | Team roster. |
| [espn_wbb_team_schedule](site/team.md#espn_wbb_team_schedule) | Team schedule. |
| [espn_wbb_team_record](site/team.md#espn_wbb_team_record) | Deprecated, removed in 0.4.0; use `espn_wbb_team` instead. ESPN answers this team route with an empty object. |
| [espn_wbb_team_depthcharts](site/team.md#espn_wbb_team_depthcharts) | Team depth charts. |
| [espn_wbb_team_injuries](site/team.md#espn_wbb_team_injuries) | Deprecated, removed in 0.4.0; use `espn_wbb_injuries` instead. ESPN answers this team route with an empty object. |
| [espn_wbb_team_transactions](site/team.md#espn_wbb_team_transactions) | Deprecated, removed in 0.4.0; use `espn_wbb_transactions` instead. ESPN answers this team route with an empty object. |
| [espn_wbb_team_history](site/team.md#espn_wbb_team_history) | Deprecated, removed in 0.4.0. ESPN answers this team route with an empty object. |
| [espn_wbb_team_news](site/team.md#espn_wbb_team_news) | Deprecated, removed in 0.4.0; use `espn_wbb_news` instead. ESPN answers this team route with an empty object. |
| [espn_wbb_team_leaders](site/team.md#espn_wbb_team_leaders) | Deprecated, removed in 0.4.0; use `espn_wbb_season_type_leaders` instead. ESPN answers this team route with an empty object. |

## Other

| Function | Summary |
|---|---|
| [espn_wbb_scoreboard](site/other.md#espn_wbb_scoreboard) | Scoreboard. |
| [espn_wbb_summary](site/other.md#espn_wbb_summary) | Summary. |
| [espn_wbb_calendar_site](site/other.md#espn_wbb_calendar_site) | Deprecated, removed in 0.4.0; use `espn_wbb_league_calendar` instead. ESPN answers this league route with HTTP 404. |
| [espn_wbb_news](site/other.md#espn_wbb_news) | News. |
| [espn_wbb_injuries](site/other.md#espn_wbb_injuries) | Injuries. |
| [espn_wbb_transactions](site/other.md#espn_wbb_transactions) | Transactions. |
| [espn_wbb_conferences](site/other.md#espn_wbb_conferences) | Conferences. |
| [espn_wbb_statistics_league](site/other.md#espn_wbb_statistics_league) | Statistics league. |
| [espn_wbb_draft](site/other.md#espn_wbb_draft) | Draft. |
| [espn_wbb_player_info](site/other.md#espn_wbb_player_info) | Deprecated, removed in 0.4.0; use `espn_wbb_player_core` instead. ESPN answers this athlete route with HTTP 404. |
| [espn_wbb_player_news](site/other.md#espn_wbb_player_news) | Deprecated, removed in 0.4.0; use `espn_wbb_player_overview` instead. ESPN answers this athlete route with no news of the athlete. The overview's parsed frame … |
| [espn_wbb_standings_site](site/other.md#espn_wbb_standings_site) | Standings. |
| [espn_wbb_rankings](site/other.md#espn_wbb_rankings) | Rankings. |
