---
title: UFL — additional Python functions
sidebar_label: Additional functions
description: "UFL — additional Python functions — additional functions in sdv-py, the SportsDataverse Python package."
sidebar_position: 50
---
# UFL — additional Python functions

Hand-written wrappers, loaders, and helpers in `sportsdataverse.football.ufl` that are not
generated API-endpoint wrappers (those have their own reference pages).

## ESPN

### ufl_pbp {#ufl_pbp}

`ufl_pbp(game_id: 'Union[str, int]', *, return_as_pandas: 'bool' = False) -> "Union[pl.DataFrame, 'pd.DataFrame']"`

Enriched UFL play-by-play (EP/EPA/WP/WPA/CP/CPOE).

Same shared spring-football core as `~sportsdataverse.football.xfl.xfl_pbp`
(see `sportsdataverse.football.spring_football_ep_wp`).

**Capture finding:** ESPN publishes no play-by-play for UFL games as of
this port -- verified empty (`summary.drives` AND the Core v2
`.../plays` endpoint) across every completed 2024 + 2025 UFL game. This
function returns a zero-row (contract-shaped) frame on today's real data
-- not a stub -- and will pick up real rows automatically once ESPN
backfills UFL play-by-play. See
`tests/fixtures/league_ports/FEASIBILITY.md`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `Union[str, int]` |  | ESPN UFL event id. |
| `return_as_pandas` | `bool` | `False` | When `True`, return a `pandas.DataFrame`. |

**Returns**

One row per play with `ep`/`epa`/`wp`/`wpa`/`cp`/`cpoe` and the other `enrich_nfl_pbp` output columns. Zero rows today for every UFL game (see capture finding above).

| col_name | type | description |
|---|---|---|
| `game_id` | String | ESPN event id of the game, as a string, taken from the summary header's competition. |
| `play_id` | String | ESPN play id, cast to a string, unique within the game's play-by-play. |
| `season` | Int64 | Season year from the summary header. |
| `game_half` | String | Half the play falls in: "Half1" for periods 1-2, "Half2" for periods 3-4, "OT" for any later period. |
| `posteam` | String | ESPN team id of the team in possession (offense) on the play, as a string. |
| `defteam` | String | ESPN team id of the defending team on the play, as a string. |
| `home_team` | String | ESPN team id of the home team, as a string; the same on every row of a game. |
| `half_seconds_remaining` | Float64 | Seconds left in the current half, computed from the period clock plus 900 in the first and third periods; 0 in overtime. |
| `yardline_100` | Int64 | Yards from the offense's position to the opponent's end zone at the start of the play, from ESPN's start yards-to-endzone. |
| `ydstogo` | Int64 | Yards needed for a first down at the start of the play, from ESPN's start distance. |
| `down` | Int64 | Down at the start of the play (1-4); null for kickoffs and other non-down markers, which ESPN reports as down 0. |
| `posteam_timeouts_remaining` | Int64 | Timeouts left for the possession team; ESPN does not track this for these games, so it is always 3. |
| `defteam_timeouts_remaining` | Int64 | Timeouts left for the defending team; ESPN does not track this for these games, so it is always 3. |
| `home` | Int64 | 1 when the possession team is the home team, otherwise 0. |
| `retractable` | Int64 | Retractable-roof indicator fed to the EP/WP models; always 1 because roof is unknown and defaults to retractable. |
| `dome` | Int64 | Dome-stadium indicator fed to the EP/WP models; always 0 because the roof type is unknown. |
| `outdoors` | Int64 | Outdoor-stadium indicator fed to the EP/WP models; always 0 because the roof type is unknown. |
| `score_differential` | Int64 | Possession team's score minus the defending team's score before the play. |
| `game_seconds_remaining` | Float64 | Seconds left in regulation, computed from the period clock plus 900 per remaining quarter; 0 in overtime. |
| `spread_line` | Float64 | Pregame point spread; not available from the source, so always null. |
| `receive_2h_ko` | Int64 | 1 when the play is in the first half and the possession team receives the second-half kickoff, otherwise 0. |
| `posteam_score` | Int64 | Possession team's score before the play, taken from the previous play's running score. |
| `defteam_score` | Int64 | Defending team's score before the play, taken from the previous play's running score. |
| `roof` | String | Stadium roof type; not available from the source, so always null (treated as retractable by the models). |

**Example**

```python
from sportsdataverse.football.ufl import ufl_pbp

df = ufl_pbp("401638299")
print(df.height)  # 0 today -- see the capture-finding note above
```
