---
title: LaLiga — ESPN site API (v2)
sidebar_label: ESPN site API (v2)
description: "LaLiga — ESPN site API (v2) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 20
toc_max_heading_level: 2
---
# LaLiga — ESPN site API (v2)

`sportsdataverse.soccer.laliga` — 23 endpoints.

## Team

| Function | Summary |
|---|---|
| [espn_laliga_teams_site](site/team.md#espn_laliga_teams_site) | Teams site. |
| [espn_laliga_team](site/team.md#espn_laliga_team) | Team. |
| [espn_laliga_team_roster](site/team.md#espn_laliga_team_roster) | Team roster. |
| [espn_laliga_team_schedule](site/team.md#espn_laliga_team_schedule) | Team schedule. |
| [espn_laliga_team_record](site/team.md#espn_laliga_team_record) | Deprecated, removed in 0.4.0; use `espn_laliga_team` instead. ESPN answers this team route with an empty object. |
| [espn_laliga_team_depthcharts](site/team.md#espn_laliga_team_depthcharts) | Team depth charts. |
| [espn_laliga_team_injuries](site/team.md#espn_laliga_team_injuries) | Deprecated, removed in 0.4.0; use `espn_laliga_injuries` instead. ESPN answers this team route with an empty object. |
| [espn_laliga_team_transactions](site/team.md#espn_laliga_team_transactions) | Deprecated, removed in 0.4.0; use `espn_laliga_transactions` instead. ESPN answers this team route with an empty object. |
| [espn_laliga_team_history](site/team.md#espn_laliga_team_history) | Deprecated, removed in 0.4.0. ESPN answers this team route with an empty object. |
| [espn_laliga_team_news](site/team.md#espn_laliga_team_news) | Deprecated, removed in 0.4.0; use `espn_laliga_news` instead. ESPN answers this team route with an empty object. |
| [espn_laliga_team_leaders](site/team.md#espn_laliga_team_leaders) | Deprecated, removed in 0.4.0; use `espn_laliga_season_type_leaders` instead. ESPN answers this team route with an empty object. |

## Other

| Function | Summary |
|---|---|
| [espn_laliga_scoreboard](site/other.md#espn_laliga_scoreboard) | Scoreboard. |
| [espn_laliga_summary](site/other.md#espn_laliga_summary) | Summary. |
| [espn_laliga_calendar](site/other.md#espn_laliga_calendar) | Deprecated, removed in 0.4.0; use `espn_laliga_league_calendar` instead. ESPN answers this league route with HTTP 404. |
| [espn_laliga_news](site/other.md#espn_laliga_news) | News. |
| [espn_laliga_injuries](site/other.md#espn_laliga_injuries) | Injuries. |
| [espn_laliga_transactions](site/other.md#espn_laliga_transactions) | Transactions. |
| [espn_laliga_conferences](site/other.md#espn_laliga_conferences) | Conferences. |
| [espn_laliga_statistics_league](site/other.md#espn_laliga_statistics_league) | Statistics league. |
| [espn_laliga_draft](site/other.md#espn_laliga_draft) | Draft. |
| [espn_laliga_player_info](site/other.md#espn_laliga_player_info) | Deprecated, removed in 0.4.0; use `espn_laliga_player_core` instead. ESPN answers this athlete route with HTTP 404. |
| [espn_laliga_player_news](site/other.md#espn_laliga_player_news) | Deprecated, removed in 0.4.0; use `espn_laliga_player_overview` instead. ESPN answers this athlete route with no news of the athlete. The overview's parsed … |
| [espn_laliga_standings](site/other.md#espn_laliga_standings) | Standings. |
