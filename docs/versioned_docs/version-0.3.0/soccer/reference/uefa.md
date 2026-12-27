---
title: Soccer (all) — UEFA front-end APIs (comp/match/standings/matchstats.uefa.com)
sidebar_label: UEFA front-end APIs (comp/match/standings/matchstats.uefa.com)
description: "Soccer (all) — UEFA front-end APIs (comp/match/standings/matchstats.uefa.com) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 12
toc_max_heading_level: 2
---
# Soccer (all) — UEFA front-end APIs (comp/match/standings/matchstats.uefa.com)

`sportsdataverse.soccer` — 7 endpoints.

**See also** (this API family):

- [UEFA.com](https://www.uefa.com/) — the public site these keyless front-end hosts render
- [uefa-api](https://github.com/ErikMichelson/uefa-api) — community TypeScript wrapper over the same hosts

## Team

| Function | Summary |
|---|---|
| [uefa_team_statistics](uefa/team.md#uefa_team_statistics) | Per-team match statistics of one UEFA match (one row per team). |
| [uefa_teams](uefa/team.md#uefa_teams) | Teams entered in a UEFA competition season. |

## Other

| Function | Summary |
|---|---|
| [uefa_competitions](uefa/other.md#uefa_competitions) | UEFA competitions by id (Champions League 1, Europa League 3, Conference League 2019). |
| [uefa_livescore](uefa/other.md#uefa_livescore) | Matches live right now across UEFA competitions. |
| [uefa_matches](uefa/other-2.md#uefa_matches) | Matches of a UEFA competition season. |
| [uefa_players](uefa/other-3.md#uefa_players) | Players registered in a UEFA competition season. |
| [uefa_standings](uefa/other-3.md#uefa_standings) | Group / league-phase standings of a UEFA competition season. |
