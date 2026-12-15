---
title: Men's college hockey — ESPN site API (v2)
sidebar_label: ESPN site API (v2)
description: "Men's college hockey — ESPN site API (v2) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 20
toc_max_heading_level: 2
---
# Men's college hockey — ESPN site API (v2)

`sportsdataverse.hockey.mch` — 24 endpoints.

## Team

| Function | Summary |
|---|---|
| [espn_mch_teams_site](site/team.md#espn_mch_teams_site) | Teams site. |
| [espn_mch_team](site/team.md#espn_mch_team) | Team. |
| [espn_mch_team_roster](site/team.md#espn_mch_team_roster) | Team roster. |
| [espn_mch_team_schedule](site/team.md#espn_mch_team_schedule) | Team schedule. |
| [espn_mch_team_record](site/team.md#espn_mch_team_record) | Deprecated, removed in 0.4.0; use `espn_mch_team` instead. ESPN answers this team route with an empty object. |
| [espn_mch_team_depthcharts](site/team.md#espn_mch_team_depthcharts) | Team depth charts. |
| [espn_mch_team_injuries](site/team.md#espn_mch_team_injuries) | Deprecated, removed in 0.4.0; use `espn_mch_injuries` instead. ESPN answers this team route with an empty object. |
| [espn_mch_team_transactions](site/team.md#espn_mch_team_transactions) | Deprecated, removed in 0.4.0; use `espn_mch_transactions` instead. ESPN answers this team route with an empty object. |
| [espn_mch_team_history](site/team.md#espn_mch_team_history) | Deprecated, removed in 0.4.0. ESPN answers this team route with an empty object. |
| [espn_mch_team_news](site/team.md#espn_mch_team_news) | Deprecated, removed in 0.4.0; use `espn_mch_news` instead. ESPN answers this team route with an empty object. |
| [espn_mch_team_leaders](site/team.md#espn_mch_team_leaders) | Deprecated, removed in 0.4.0; use `espn_mch_season_type_leaders` instead. ESPN answers this team route with an empty object. |

## Other

| Function | Summary |
|---|---|
| [espn_mch_scoreboard](site/other.md#espn_mch_scoreboard) | Scoreboard. |
| [espn_mch_summary](site/other.md#espn_mch_summary) | Summary. |
| [espn_mch_calendar](site/other.md#espn_mch_calendar) | Deprecated, removed in 0.4.0; use `espn_mch_league_calendar` instead. ESPN answers this league route with HTTP 404. |
| [espn_mch_news](site/other.md#espn_mch_news) | News. |
| [espn_mch_injuries](site/other.md#espn_mch_injuries) | Injuries. |
| [espn_mch_transactions](site/other.md#espn_mch_transactions) | Transactions. |
| [espn_mch_conferences](site/other.md#espn_mch_conferences) | Conferences. |
| [espn_mch_statistics_league](site/other.md#espn_mch_statistics_league) | Statistics league. |
| [espn_mch_draft](site/other.md#espn_mch_draft) | Draft. |
| [espn_mch_player_info](site/other.md#espn_mch_player_info) | Deprecated, removed in 0.4.0; use `espn_mch_player_core` instead. ESPN answers this athlete route with HTTP 404. |
| [espn_mch_player_news](site/other.md#espn_mch_player_news) | Deprecated, removed in 0.4.0; use `espn_mch_player_overview` instead. ESPN answers this athlete route with no news of the athlete. The overview's parsed frame … |
| [espn_mch_standings](site/other.md#espn_mch_standings) | Standings. |
| [espn_mch_rankings](site/other.md#espn_mch_rankings) | Rankings. |
