---
title: Ligue 1 — ESPN site API (v2)
sidebar_label: ESPN site API (v2)
description: "Ligue 1 — ESPN site API (v2) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 20
toc_max_heading_level: 2
---
# Ligue 1 — ESPN site API (v2)

`sportsdataverse.soccer.ligue1` — 23 endpoints.

## Team

| Function | Summary |
|---|---|
| [espn_ligue1_teams_site](site/team.md#espn_ligue1_teams_site) | Teams site. |
| [espn_ligue1_team](site/team.md#espn_ligue1_team) | Team. |
| [espn_ligue1_team_roster](site/team.md#espn_ligue1_team_roster) | Team roster. |
| [espn_ligue1_team_schedule](site/team.md#espn_ligue1_team_schedule) | Team schedule. |
| [espn_ligue1_team_record](site/team.md#espn_ligue1_team_record) | Deprecated, removed in 0.4.0; use `espn_ligue1_team` instead. ESPN answers this team route with an empty object. |
| [espn_ligue1_team_depthcharts](site/team.md#espn_ligue1_team_depthcharts) | Team depth charts. |
| [espn_ligue1_team_injuries](site/team.md#espn_ligue1_team_injuries) | Deprecated, removed in 0.4.0; use `espn_ligue1_injuries` instead. ESPN answers this team route with an empty object. |
| [espn_ligue1_team_transactions](site/team.md#espn_ligue1_team_transactions) | Deprecated, removed in 0.4.0; use `espn_ligue1_transactions` instead. ESPN answers this team route with an empty object. |
| [espn_ligue1_team_history](site/team.md#espn_ligue1_team_history) | Deprecated, removed in 0.4.0. ESPN answers this team route with an empty object. |
| [espn_ligue1_team_news](site/team.md#espn_ligue1_team_news) | Deprecated, removed in 0.4.0; use `espn_ligue1_news` instead. ESPN answers this team route with an empty object. |
| [espn_ligue1_team_leaders](site/team.md#espn_ligue1_team_leaders) | Deprecated, removed in 0.4.0; use `espn_ligue1_season_type_leaders` instead. ESPN answers this team route with an empty object. |

## Other

| Function | Summary |
|---|---|
| [espn_ligue1_scoreboard](site/other.md#espn_ligue1_scoreboard) | Scoreboard. |
| [espn_ligue1_summary](site/other.md#espn_ligue1_summary) | Summary. |
| [espn_ligue1_calendar](site/other.md#espn_ligue1_calendar) | Deprecated, removed in 0.4.0; use `espn_ligue1_league_calendar` instead. ESPN answers this league route with HTTP 404. |
| [espn_ligue1_news](site/other.md#espn_ligue1_news) | News. |
| [espn_ligue1_injuries](site/other.md#espn_ligue1_injuries) | Injuries. |
| [espn_ligue1_transactions](site/other.md#espn_ligue1_transactions) | Transactions. |
| [espn_ligue1_conferences](site/other.md#espn_ligue1_conferences) | Conferences. |
| [espn_ligue1_statistics_league](site/other.md#espn_ligue1_statistics_league) | Statistics league. |
| [espn_ligue1_draft](site/other.md#espn_ligue1_draft) | Draft. |
| [espn_ligue1_player_info](site/other.md#espn_ligue1_player_info) | Deprecated, removed in 0.4.0; use `espn_ligue1_player_core` instead. ESPN answers this athlete route with HTTP 404. |
| [espn_ligue1_player_news](site/other.md#espn_ligue1_player_news) | Deprecated, removed in 0.4.0; use `espn_ligue1_player_overview` instead. ESPN answers this athlete route with no news of the athlete. The overview's parsed … |
| [espn_ligue1_standings](site/other.md#espn_ligue1_standings) | Standings. |
