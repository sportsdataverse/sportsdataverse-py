---
title: Racing (F1, IndyCar, NASCAR) — ESPN core API (v2)
sidebar_label: ESPN core API (v2)
description: "Racing (F1, IndyCar, NASCAR) — ESPN core API (v2) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 21
toc_max_heading_level: 2
---
# Racing (F1, IndyCar, NASCAR) — ESPN core API (v2)

`sportsdataverse.racing` — 31 endpoints.

## Game

| Function | Summary |
|---|---|
| [espn_racing_game_competition](core/game.md#espn_racing_game_competition) | Event competition. |
| [espn_racing_game_teams](core/game.md#espn_racing_game_teams) | Event competitors. |
| [espn_racing_game_team](core/game.md#espn_racing_game_team) | Event competitor. |
| [espn_racing_game_team_statistics](core/game.md#espn_racing_game_team_statistics) | Event competitor statistics. |
| [espn_racing_game_status](core/game.md#espn_racing_game_status) | Event status. |
| [espn_racing_game_broadcasts](core/game.md#espn_racing_game_broadcasts) | Event broadcasts. |
| [espn_racing_game_competitions](core/game.md#espn_racing_game_competitions) | The competitions of one event: tennis matches, the bouts of a fight card or racing sessions. |
| [espn_racing_game_statistics](core/game.md#espn_racing_game_statistics) | Totals of one race or session, such as lead changes and cautions. |
| [espn_racing_game_team_status](core/game.md#espn_racing_game_team_status) | A driver's status in one session (running, retired, laps down); Formula 1 only. |

## Season

| Function | Summary |
|---|---|
| [espn_racing_season_pointer](core/season.md#espn_racing_season_pointer) | Season pointer. |
| [espn_racing_season_info](core/season.md#espn_racing_season_info) | Season info. |
| [espn_racing_season_types](core/season.md#espn_racing_season_types) | Season types. |
| [espn_racing_season_type](core/season.md#espn_racing_season_type) | Season type. |
| [espn_racing_season_players](core/season.md#espn_racing_season_players) | Season athletes. |
| [espn_racing_season_player](core/season.md#espn_racing_season_player) | Season athlete. |
| [espn_racing_season_player_eventlog](core/season.md#espn_racing_season_player_eventlog) | The matches, bouts or races one athlete was entered in during one season. |
| [espn_racing_season_manufacturers](core/season.md#espn_racing_season_manufacturers) | The manufacturers and constructors ESPN lists for a season, as reference links. |
| [espn_racing_season_manufacturer](core/season.md#espn_racing_season_manufacturer) | Season manufacturer. |
| [espn_racing_season_type_standings](core/season.md#espn_racing_season_type_standings) | The standings tables of a season, as reference links. |
| [espn_racing_season_type_standing](core/season.md#espn_racing_season_type_standing) | One championship table with every season total ESPN keeps, one row per driver or constructor. |

## Other

| Function | Summary |
|---|---|
| [espn_racing_league_root](core/other.md#espn_racing_league_root) | League root. |
| [espn_racing_seasons](core/other.md#espn_racing_seasons) | Seasons. |
| [espn_racing_player_core](core/other.md#espn_racing_player_core) | Athlete core. |
| [espn_racing_player_eventlog](core/other.md#espn_racing_player_eventlog) | Athlete eventlog. |
| [espn_racing_games](core/other.md#espn_racing_games) | Events. |
| [espn_racing_game](core/other.md#espn_racing_game) | Event. |
| [espn_racing_teams_core](core/other.md#espn_racing_teams_core) | Teams core. |
| [espn_racing_venues](core/other.md#espn_racing_venues) | Venues. |
| [espn_racing_venue](core/other.md#espn_racing_venue) | Venue. |
| [espn_racing_circuits](core/other.md#espn_racing_circuits) | The circuits of a series, as reference links (Formula 1 only; the others answer an empty list). |
| [espn_racing_circuit](core/other.md#espn_racing_circuit) | One circuit, with its length, turns, race distance and lap record holder. |
