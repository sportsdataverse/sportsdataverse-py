---
title: College football — ESPN site API (v2)
sidebar_label: ESPN site API (v2)
description: "College football — ESPN site API (v2) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 20
toc_max_heading_level: 2
---
# College football — ESPN site API (v2)

`sportsdataverse.cfb` — 24 endpoints.

## Team

| Function | Summary |
|---|---|
| [espn_cfb_teams_site](site/team.md#espn_cfb_teams_site) | Teams site. |
| [espn_cfb_team](site/team.md#espn_cfb_team) | Team. |
| [espn_cfb_team_roster](site/team.md#espn_cfb_team_roster) | Team roster. |
| [espn_cfb_team_schedule](site/team.md#espn_cfb_team_schedule) | Team schedule. |
| [espn_cfb_team_record](site/team.md#espn_cfb_team_record) | Deprecated, removed in 0.4.0; use `espn_cfb_team` instead. ESPN answers this team route with an empty object. |
| [espn_cfb_team_depthcharts](site/team.md#espn_cfb_team_depthcharts) | Team depth charts. |
| [espn_cfb_team_injuries](site/team.md#espn_cfb_team_injuries) | Deprecated, removed in 0.4.0; use `espn_cfb_injuries` instead. ESPN answers this team route with an empty object. |
| [espn_cfb_team_transactions](site/team.md#espn_cfb_team_transactions) | Deprecated, removed in 0.4.0; use `espn_cfb_transactions` instead. ESPN answers this team route with an empty object. |
| [espn_cfb_team_history](site/team.md#espn_cfb_team_history) | Deprecated, removed in 0.4.0. ESPN answers this team route with an empty object. |
| [espn_cfb_team_news](site/team.md#espn_cfb_team_news) | Deprecated, removed in 0.4.0; use `espn_cfb_news` instead. ESPN answers this team route with an empty object. |
| [espn_cfb_team_leaders](site/team.md#espn_cfb_team_leaders) | Deprecated, removed in 0.4.0; use `espn_cfb_season_type_leaders` instead. ESPN answers this team route with an empty object. |

## Other

| Function | Summary |
|---|---|
| [espn_cfb_scoreboard](site/other.md#espn_cfb_scoreboard) | Scoreboard. |
| [espn_cfb_summary](site/other.md#espn_cfb_summary) | Summary. |
| [espn_cfb_calendar_site](site/other.md#espn_cfb_calendar_site) | Deprecated, removed in 0.4.0; use `espn_cfb_league_calendar` instead. ESPN answers this league route with HTTP 404. |
| [espn_cfb_news](site/other.md#espn_cfb_news) | News. |
| [espn_cfb_injuries](site/other.md#espn_cfb_injuries) | Injuries. |
| [espn_cfb_transactions](site/other.md#espn_cfb_transactions) | Transactions. |
| [espn_cfb_conferences](site/other.md#espn_cfb_conferences) | Conferences. |
| [espn_cfb_statistics_league](site/other.md#espn_cfb_statistics_league) | Statistics league. |
| [espn_cfb_draft](site/other.md#espn_cfb_draft) | Draft. |
| [espn_cfb_player_info](site/other.md#espn_cfb_player_info) | Deprecated, removed in 0.4.0; use `espn_cfb_player_core` instead. ESPN answers this athlete route with HTTP 404. |
| [espn_cfb_player_news](site/other.md#espn_cfb_player_news) | Deprecated, removed in 0.4.0; use `espn_cfb_player_overview` instead. ESPN answers this athlete route with no news of the athlete. The overview's parsed frame … |
| [espn_cfb_standings](site/other.md#espn_cfb_standings) | Standings. |
| [espn_cfb_rankings](site/other.md#espn_cfb_rankings) | Rankings. |
