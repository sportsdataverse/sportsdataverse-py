---
title: "Soccer (all) — additional Python functions — Wyscout open event data"
sidebar_label: "Wyscout open event data"
sidebar_position: 2
description: "Soccer (all) — additional Python functions — Wyscout open event data — function reference in sdv-py, the SportsDataverse Python package."
---
# Soccer (all) — additional Python functions — Wyscout open event data

### soccer_wyscout_minutes {#soccer_wyscout_minutes}

`soccer_wyscout_minutes(matches: 'Iterable[Mapping[str, Any]]', actions: 'pl.DataFrame', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Minutes each player played in the open Wyscout matches, stoppage time included.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `matches` | `Iterable[Mapping[str, Any]]` |  | Wyscout matches as in the files `matches_<competition>.json`. |
| `actions` | `DataFrame` |  | The `soccer_wyscout_spadl` actions of the same matches, which give the length of each period. A match with no action there is left out. Substitutions beyond the observed duration do not add minutes or players. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per player and match: `game_id`, `team_id`, `player_id`, `is_starter` and `minutes_played`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Wyscout match id, as text. |
| `team_id` | String | Wyscout team id, as text. |
| `player_id` | String | Wyscout player id, as text. |
| `is_starter` | Boolean | Whether the player was in the starting eleven. |
| `minutes_played` | Int64 | Minutes the player was on the pitch, stoppage time included. A player sent off stops at the red card. |

**Example**

```python
import json
from sportsdataverse.soccer import soccer_wyscout_minutes, soccer_wyscout_spadl
actions = soccer_wyscout_spadl(json.load(open("events_World_Cup.json")))
minutes = soccer_wyscout_minutes(json.load(open("matches_World_Cup.json")), actions)

# Pipeline next step (one line)

minutes.group_by("player_id").agg(pl.col("minutes_played").sum())
```

### soccer_wyscout_spadl {#soccer_wyscout_spadl}

`soccer_wyscout_spadl(events: 'Iterable[Mapping[str, Any]]', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Convert the open Wyscout events of one or more matches to SPADL actions.

The data is every match of the 2017-18 season of five European leagues, the 2018 World Cup and Euro 2016
(https://doi.org/10.6084/m9.figshare.c.4415000, CC BY 4.0: credit Pappalardo and others, 2019).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `events` | `Iterable[Mapping[str, Any]]` |  | Wyscout events as in the files `events_<competition>.json`: mappings with `matchId`, `eventId`, `subEventId`, `tags`, `positions` and so on. Any number of matches, each in its own order. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

The columns of `soccer_spadl`, one row per action. Every action attacks left to right. No events give a zero-row frame.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Wyscout match id, as text. |
| `original_event_id` | String | Wyscout id of the event the action comes from. Null for a dribble added between two actions. |
| `action_id` | Int64 | Number of the action within its match, from 0. |
| `period_id` | Int64 | Period of the match: 1 and 2 for the halves, 3 and 4 for extra time, 5 for a penalty shoot-out. |
| `time_seconds` | Float64 | Seconds since the period began. |
| `team_id` | String | Wyscout id of the team of the action, as text. |
| `player_id` | String | Wyscout id of the player, as text. Null when Wyscout names nobody. |
| `start_x` | Float64 | Where the action starts along the pitch, in meters from the goal line of its own team (0 to 105). |
| `start_y` | Float64 | Where the action starts across the pitch, in meters (0 to 68), with its team attacking to the right and 0 at the bottom. |
| `end_x` | Float64 | Where the action ends along the pitch, in meters from the goal line of its own team (0 to 105). |
| `end_y` | Float64 | Where the action ends across the pitch, in meters (0 to 68), with its team attacking to the right and 0 at the bottom. |
| `bodypart_id` | Int64 | Number of the body part in the SPADL list. |
| `bodypart_name` | String | Body part, such as foot_left or head. |
| `type_id` | Int64 | Number of the action type in the SPADL list. |
| `type_name` | String | Type of the action, such as pass, take_on or shot. |
| `result_id` | Int64 | Number of the result in the SPADL list. |
| `result_name` | String | Result of the action, such as success, fail, offside or owngoal. |

**Raises**

| Exception | Description |
|---|---|
| `KeyError` | An event has no `matchId`, `matchPeriod` or `teamId`, or a period Wyscout does not name. |

**Example**

```python
import json
from sportsdataverse.soccer import soccer_wyscout_spadl
events = json.load(open("events_World_Cup.json"))
actions = soccer_wyscout_spadl(events)

# Pipeline next step (one line)

actions.group_by("type_name").len().sort("len", descending=True)
```
