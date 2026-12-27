---
title: NBA G League — ESPN site API (v2)
sidebar_label: ESPN site API (v2)
description: "NBA G League — ESPN site API (v2) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 20
toc_max_heading_level: 2
---
# NBA G League — ESPN site API (v2)

`sportsdataverse.nbagl` — 23 endpoints.

## Team

| Function | Summary |
|---|---|
| [espn_nbagl_teams_site](site/team.md#espn_nbagl_teams_site) | Teams site. |
| [espn_nbagl_team](site/team.md#espn_nbagl_team) | Team. |
| [espn_nbagl_team_roster](site/team.md#espn_nbagl_team_roster) | Team roster. |
| [espn_nbagl_team_schedule](site/team.md#espn_nbagl_team_schedule) | Team schedule. |
| [espn_nbagl_team_record](site/team.md#espn_nbagl_team_record) | Deprecated, removed in 0.4.0; use `espn_nbagl_team` instead. ESPN answers this team route with an empty object. |
| [espn_nbagl_team_depthcharts](site/team.md#espn_nbagl_team_depthcharts) | Team depth charts. |
| [espn_nbagl_team_injuries](site/team.md#espn_nbagl_team_injuries) | Deprecated, removed in 0.4.0; use `espn_nbagl_injuries` instead. ESPN answers this team route with an empty object. |
| [espn_nbagl_team_transactions](site/team.md#espn_nbagl_team_transactions) | Deprecated, removed in 0.4.0; use `espn_nbagl_transactions` instead. ESPN answers this team route with an empty object. |
| [espn_nbagl_team_history](site/team.md#espn_nbagl_team_history) | Deprecated, removed in 0.4.0. ESPN answers this team route with an empty object. |
| [espn_nbagl_team_news](site/team.md#espn_nbagl_team_news) | Deprecated, removed in 0.4.0; use `espn_nbagl_news` instead. ESPN answers this team route with an empty object. |
| [espn_nbagl_team_leaders](site/team.md#espn_nbagl_team_leaders) | Deprecated, removed in 0.4.0; use `espn_nbagl_season_type_leaders` instead. ESPN answers this team route with an empty object. |

## Other

| Function | Summary |
|---|---|
| [espn_nbagl_scoreboard](site/other.md#espn_nbagl_scoreboard) | Scoreboard. |
| [espn_nbagl_summary](site/other.md#espn_nbagl_summary) | Summary. |
| [espn_nbagl_calendar](site/other.md#espn_nbagl_calendar) | Deprecated, removed in 0.4.0; use `espn_nbagl_league_calendar` instead. ESPN answers this league route with HTTP 404. |
| [espn_nbagl_news](site/other.md#espn_nbagl_news) | News. |
| [espn_nbagl_injuries](site/other.md#espn_nbagl_injuries) | Injuries. |
| [espn_nbagl_transactions](site/other.md#espn_nbagl_transactions) | Transactions. |
| [espn_nbagl_conferences](site/other.md#espn_nbagl_conferences) | Conferences. |
| [espn_nbagl_statistics_league](site/other.md#espn_nbagl_statistics_league) | Statistics league. |
| [espn_nbagl_draft](site/other.md#espn_nbagl_draft) | Draft. |
| [espn_nbagl_player_info](site/other.md#espn_nbagl_player_info) | Deprecated, removed in 0.4.0; use `espn_nbagl_player_core` instead. ESPN answers this athlete route with HTTP 404. |
| [espn_nbagl_player_news](site/other.md#espn_nbagl_player_news) | Deprecated, removed in 0.4.0; use `espn_nbagl_player_overview` instead. ESPN answers this athlete route with no news of the athlete. The overview's parsed … |
| [espn_nbagl_standings](site/other.md#espn_nbagl_standings) | Standings. |
