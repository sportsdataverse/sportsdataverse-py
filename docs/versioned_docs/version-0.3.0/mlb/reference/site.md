---
title: MLB — ESPN site API (v2)
sidebar_label: ESPN site API (v2)
description: "MLB — ESPN site API (v2) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 20
toc_max_heading_level: 2
---
# MLB — ESPN site API (v2)

`sportsdataverse.mlb` — 23 endpoints.

## Team

| Function | Summary |
|---|---|
| [espn_mlb_teams_site](site/team.md#espn_mlb_teams_site) | Teams site. |
| [espn_mlb_team](site/team.md#espn_mlb_team) | Team. |
| [espn_mlb_team_roster](site/team.md#espn_mlb_team_roster) | Team roster. |
| [espn_mlb_team_schedule](site/team.md#espn_mlb_team_schedule) | Team schedule. |
| [espn_mlb_team_record](site/team.md#espn_mlb_team_record) | Deprecated, removed in 0.4.0; use `espn_mlb_team` instead. ESPN answers this team route with an empty object. |
| [espn_mlb_team_depthcharts](site/team.md#espn_mlb_team_depthcharts) | Team depth charts. |
| [espn_mlb_team_injuries](site/team.md#espn_mlb_team_injuries) | Deprecated, removed in 0.4.0; use `espn_mlb_injuries` instead. ESPN answers this team route with an empty object. |
| [espn_mlb_team_transactions](site/team.md#espn_mlb_team_transactions) | Deprecated, removed in 0.4.0; use `espn_mlb_transactions` instead. ESPN answers this team route with an empty object. |
| [espn_mlb_team_history](site/team.md#espn_mlb_team_history) | Deprecated, removed in 0.4.0. ESPN answers this team route with an empty object. |
| [espn_mlb_team_news](site/team.md#espn_mlb_team_news) | Deprecated, removed in 0.4.0; use `espn_mlb_news` instead. ESPN answers this team route with an empty object. |
| [espn_mlb_team_leaders](site/team.md#espn_mlb_team_leaders) | Deprecated, removed in 0.4.0; use `espn_mlb_season_type_leaders` instead. ESPN answers this team route with an empty object. |

## Other

| Function | Summary |
|---|---|
| [espn_mlb_scoreboard](site/other.md#espn_mlb_scoreboard) | Scoreboard. |
| [espn_mlb_summary](site/other.md#espn_mlb_summary) | Summary. |
| [espn_mlb_calendar_site](site/other.md#espn_mlb_calendar_site) | Deprecated, removed in 0.4.0; use `espn_mlb_league_calendar` instead. ESPN answers this league route with HTTP 404. |
| [espn_mlb_news](site/other.md#espn_mlb_news) | News. |
| [espn_mlb_injuries](site/other.md#espn_mlb_injuries) | Injuries. |
| [espn_mlb_transactions](site/other.md#espn_mlb_transactions) | Transactions. |
| [espn_mlb_conferences](site/other.md#espn_mlb_conferences) | Conferences. |
| [espn_mlb_statistics_league](site/other.md#espn_mlb_statistics_league) | Statistics league. |
| [espn_mlb_draft](site/other.md#espn_mlb_draft) | Draft. |
| [espn_mlb_player_info](site/other.md#espn_mlb_player_info) | Deprecated, removed in 0.4.0; use `espn_mlb_player_core` instead. ESPN answers this athlete route with HTTP 404. |
| [espn_mlb_player_news](site/other.md#espn_mlb_player_news) | Deprecated, removed in 0.4.0; use `espn_mlb_player_overview` instead. ESPN answers this athlete route with no news of the athlete. The overview's parsed frame … |
| [espn_mlb_standings](site/other.md#espn_mlb_standings) | Standings. |
