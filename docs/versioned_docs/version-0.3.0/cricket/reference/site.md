---
title: Cricket — ESPN site API (v2)
sidebar_label: ESPN site API (v2)
description: "Cricket — ESPN site API (v2) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 20
toc_max_heading_level: 2
---
# Cricket — ESPN site API (v2)

`sportsdataverse.cricket` — 23 endpoints.

## Team

| Function | Summary |
|---|---|
| [espn_cricket_teams_site](site/team.md#espn_cricket_teams_site) | Teams site. |
| [espn_cricket_team](site/team.md#espn_cricket_team) | Team. |
| [espn_cricket_team_roster](site/team.md#espn_cricket_team_roster) | Team roster. |
| [espn_cricket_team_schedule](site/team.md#espn_cricket_team_schedule) | Team schedule. |
| [espn_cricket_team_record](site/team.md#espn_cricket_team_record) | Deprecated, removed in 0.4.0; use `espn_cricket_team` instead. ESPN answers this team route with an empty object. |
| [espn_cricket_team_depthcharts](site/team.md#espn_cricket_team_depthcharts) | Team depth charts. |
| [espn_cricket_team_injuries](site/team.md#espn_cricket_team_injuries) | Deprecated, removed in 0.4.0; use `espn_cricket_injuries` instead. ESPN answers this team route with an empty object. |
| [espn_cricket_team_transactions](site/team.md#espn_cricket_team_transactions) | Deprecated, removed in 0.4.0; use `espn_cricket_transactions` instead. ESPN answers this team route with an empty object. |
| [espn_cricket_team_history](site/team.md#espn_cricket_team_history) | Deprecated, removed in 0.4.0. ESPN answers this team route with an empty object. |
| [espn_cricket_team_news](site/team.md#espn_cricket_team_news) | Deprecated, removed in 0.4.0; use `espn_cricket_news` instead. ESPN answers this team route with an empty object. |
| [espn_cricket_team_leaders](site/team.md#espn_cricket_team_leaders) | Deprecated, removed in 0.4.0. ESPN answers this team route with an empty object. |

## Other

| Function | Summary |
|---|---|
| [espn_cricket_scoreboard](site/other.md#espn_cricket_scoreboard) | Scoreboard. |
| [espn_cricket_summary](site/other.md#espn_cricket_summary) | Summary. |
| [espn_cricket_calendar](site/other.md#espn_cricket_calendar) | Deprecated, removed in 0.4.0. ESPN answers this league route with HTTP 404. |
| [espn_cricket_news](site/other.md#espn_cricket_news) | News. |
| [espn_cricket_injuries](site/other.md#espn_cricket_injuries) | Injuries. |
| [espn_cricket_transactions](site/other.md#espn_cricket_transactions) | Transactions. |
| [espn_cricket_conferences](site/other.md#espn_cricket_conferences) | Conferences. |
| [espn_cricket_statistics_league](site/other.md#espn_cricket_statistics_league) | Statistics league. |
| [espn_cricket_draft](site/other.md#espn_cricket_draft) | Draft. |
| [espn_cricket_player_info](site/other.md#espn_cricket_player_info) | Deprecated, removed in 0.4.0. ESPN answers this athlete route with HTTP 404. |
| [espn_cricket_player_news](site/other.md#espn_cricket_player_news) | Deprecated, removed in 0.4.0; use `espn_cricket_player_overview` instead. ESPN answers this athlete route with no news of the athlete. The overview's parsed … |
| [espn_cricket_standings](site/other.md#espn_cricket_standings) | Standings. |
