---
title: "Soccer (all) — additional Python functions — kloppy open event data"
sidebar_label: "kloppy open event data"
sidebar_position: 1
description: "Soccer (all) — additional Python functions — kloppy open event data — function reference in sdv-py, the SportsDataverse Python package."
---
# Soccer (all) — additional Python functions — kloppy open event data

### NotFittedError {#NotFittedError}

`NotFittedError(...)`

The grid is all zeros: call `fit` or load a model first.

### XThreat {#XThreat}

`XThreat(grid: 'Optional[np.ndarray]' = None, *, l: 'int' = 16, w: 'int' = 12, eps: 'float' = 1e-05, max_iter: 'int' = 1000, meta: 'Optional[dict[str, Any]]' = None) -> 'None'`

A fitted Expected Threat grid.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `grid` | `Optional[ndarray]` | `None` | An existing `(w, l)` array (row 0 = the top of the pitch); `None` for an unfitted model. |
| `l` | `int` | `16` | Cells along the pitch length. |
| `w` | `int` | `12` | Cells across the pitch width. |
| `eps` | `float` | `1e-05` | Convergence tolerance on the absolute change of every cell. |
| `max_iter` | `int` | `1000` | Iteration cap; exceeding it raises `RuntimeError`. |
| `meta` | `Optional[dict[str, Any]]` | `None` | Free-form provenance stored in the JSON. |

**Example**

```python
from sportsdataverse.soccer import XThreat, soccer_open_dataset, soccer_spadl
actions = soccer_spadl(soccer_open_dataset("statsbomb", 8658))
model = XThreat().fit(actions)
actions = actions.with_columns(model.rate(actions))
```

**Methods**

#### XThreat.fit

`XThreat.fit(actions: 'pl.DataFrame') -> 'XThreat'`

Fit the grid on SPADL actions by value iteration.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `actions` | `DataFrame` |  | SPADL actions with `type_name`, `result_name` and start/end coordinates. |

**Returns**

This model, fitted in place.

**Raises**

| Exception | Description |
|---|---|
| `RuntimeError` | If the grid has not converged within `max_iter` iterations. |

**Example**

```python
from sportsdataverse.soccer import XThreat, soccer_open_dataset, soccer_spadl
model = XThreat().fit(soccer_spadl(soccer_open_dataset("statsbomb", 8658)))
print(model.iterations)
```

#### XThreat.from_json

`XThreat.from_json(path: 'Union[str, Path]') -> 'XThreat'`

Read this module's format or socceraction's bare nested list.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `path` | `Union[str, Path]` |  | A JSON file written by `to_json` or socceraction's `save_model`. |

**Returns**

The loaded `XThreat`.

**Example**

```python
from sportsdataverse.soccer import XThreat
model = XThreat.from_json("xthreat.json")
```

#### XThreat.rate

`XThreat.rate(actions: 'pl.DataFrame') -> 'pl.Series'`

Rate each action: end-cell minus start-cell value for successful passes, dribbles and crosses.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `actions` | `DataFrame` |  | SPADL actions with `type_name`, `result_name` and start/end coordinates. |

**Returns**

A `Float64` series named `xt_value`; null for actions xT does not value.

**Raises**

| Exception | Description |
|---|---|
| `NotFittedError` | If the grid is all zeros. |

**Example**

```python
from sportsdataverse.soccer import load_xthreat_model
actions = actions.with_columns(load_xthreat_model().rate(actions))
```

#### XThreat.to_json

`XThreat.to_json(path: 'Union[str, Path]') -> 'None'`

Write `{"xT": grid, "w": .., "l": .., "meta": {..}}` (readable by `from_json`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `path` | `Union[str, Path]` |  | Destination file. |

**Example**

```python
model.to_json("xthreat.json")
```

### load_xthreat_model {#load_xthreat_model}

`load_xthreat_model() -> 'XThreat'`

The bundled grid fit on StatsBomb open data (see `meta` for competitions, counts and license).

**Returns**

The fitted `XThreat` shipped with the package.

**Example**

```python
from sportsdataverse.soccer import load_xthreat_model
model = load_xthreat_model()
print(model.xT.shape, model.meta["matches"])
```

### soccer_events_to_frame {#soccer_events_to_frame}

`soccer_events_to_frame(dataset: 'Any', *, return_as_pandas: 'bool' = False) -> 'Union[pl.DataFrame, pd.DataFrame]'`

Turn a kloppy dataset (any provider, any file) into a tidy frame.

The one place the package's column convention is applied to kloppy output: one row per
event, columns snake-cased (kloppy's own names -- `event_id`, `event_type`,
`period_id`, `timestamp`, `team_id`, `player_id`, `coordinates_x`,
`coordinates_y`, ... -- already are, so this is a no-op guard for any extra column).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `dataset` | `Any` |  | A kloppy `EventDataset` (or any dataset with `to_df`), e.g. from `kloppy.statsbomb.load(event_data=..., lineup_data=...)` or `kloppy.opta.load(...)`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

A polars DataFrame (pandas with `return_as_pandas=True`), one row per event. Coordinates are in the dataset's coordinate system -- kloppy's default is a 0-1 normalized pitch; pass `coordinates="statsbomb"` (etc.) to kloppy's loader to keep the provider's units.

| col_name | type | description |
|---|---|---|
| `event_id` | String | Provider's identifier for the event, carried through by kloppy. |
| `event_type` | String | Kloppy event-type label for the row (e.g., "SHOT"), normalized across providers. |
| `period_id` | Int64 | Number of the match period the event falls in, where 1 is the first half and later numbers are later periods. |
| `timestamp` | String | Time of the event measured from the start of its period, as provided by kloppy. |
| `end_timestamp` | String | When the event ended, on the same clock as timestamp: the time a pass was received or a carry stopped; null for every other event. |
| `ball_state` | String | Whether the ball was in play at the event, alive or dead; null when the provider does not say. |
| `ball_owning_team` | String | Provider's identifier for the team in possession at the event; null when the provider does not say. |
| `team_id` | String | Provider's identifier for the team that performed the event. |
| `player_id` | String | Provider's identifier for the player who performed the event; empty for events without a player. |
| `coordinates_x` | Float64 | Pitch x (length-wise) location where the event started, in the dataset's coordinate system (0-1 normalized under kloppy's default). |
| `coordinates_y` | Float64 | Pitch y (width-wise) location where the event started, in the dataset's coordinate system (0-1 normalized under kloppy's default). |
| `result` | String | Outcome of a pass, carry, take-on, duel, interception or shot, as kloppy names it, such as COMPLETE, INCOMPLETE, OUT, WON, LOST, GOAL or SAVED; null for other events. |
| `success` | Boolean | True when the outcome in result counts as a success (COMPLETE, WON, SUCCESS or GOAL) and False otherwise; null when result is null. |
| `end_coordinates_x` | Float64 | Where the event ended along the length of the pitch, in the units of coordinates_x: where a pass was received, a carry stopped or a shot ended up; null for every other event. |
| `end_coordinates_y` | Float64 | Where the event ended across the width of the pitch, in the units of coordinates_y: where a pass was received, a carry stopped or a shot ended up; null for every other event. |
| `receiver_player_id` | String | Provider's identifier for the player who received the pass; null when no receiver is recorded and for events that are not passes. |
| `set_piece_type` | String | Set piece the event was taken from: GOAL_KICK, FREE_KICK, THROW_IN, CORNER_KICK, PENALTY or KICK_OFF; null in open play. |
| `body_part_type` | String | Body part used, such as RIGHT_FOOT, LEFT_FOOT, HEAD or KEEPER_ARM; null when the provider does not give one. |
| `is_under_pressure` | Boolean | True when the provider marks the player as under pressure during the event; null when it does not say. |
| `pass_type` | String | Kind of pass, such as CROSS, LONG_BALL, HIGH_PASS, HEAD_PASS or THROUGH_BALL; null for an ordinary pass and for events that are not passes. When a pass has several kinds, the last one listed is kept. |
| `duel_type` | String | Kind of duel: AERIAL, GROUND, LOOSE_BALL, TACKLE or SLIDING_TACKLE; null for events that are not duels. When a duel has several kinds, the last one listed is kept. |
| `goalkeeper_type` | String | What the goalkeeper did: SAVE, CLAIM, PUNCH, PICK_UP, SMOTHER, REFLEX or SAVE_ATTEMPT; null for events that are not goalkeeper actions. |
| `is_counter_attack` | Boolean | True when the provider marks the event as part of a counter-attack; null when it does not say. |
| `card_type` | String | Card shown: FIRST_YELLOW, SECOND_YELLOW or RED; null when no card was shown. |

**Raises**

| Exception | Description |
|---|---|
| `AttributeError` | `dataset` has no `to_df` (it is not a kloppy dataset). |

**Example**

```python
from kloppy import statsbomb
from sportsdataverse.soccer import soccer_events_to_frame
ds = statsbomb.load(event_data="8658.json", lineup_data="lineups_8658.json")
df = soccer_events_to_frame(ds)
print(df.shape)

# Useful parameter combination

df_pd = soccer_events_to_frame(ds, return_as_pandas=True)

# Pipeline next step (one line)

df.filter(pl.col("event_type") == "SHOT").select("player_id", "coordinates_x", "coordinates_y")
```

### soccer_match_measures {#soccer_match_measures}

`soccer_match_measures(actions: 'pl.DataFrame', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Passing, territory and pressing measures, one row for each team in each match.

* **Passes** are open-play passes and crosses, completed or not. Set pieces are left out.
* **Field tilt** is the team's share of both teams' passes that begin in the attacking third.
* **PPDA** is the opponent's passes in its own 60 % of the pitch divided by the team's tackles,
  interceptions and fouls in that same area. Lower means more pressing.
* A **high turnover** is a spell of possession won from the opponent in open play that begins within
  40 m of the opponent's goal. A spell ends when the other team plays the ball, at a set piece
  or at a goal.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `actions` | `DataFrame` |  | SPADL actions from `soccer_spadl`; one frame may hold several matches. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per team and match, sorted by `game_id` and `team_id`. `ppda`, `field_tilt` and `pass_share` are null when their denominator is zero. No actions gives a zero-row frame with the same columns.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Match identifier as text, from the actions frame. |
| `team_id` | String | Provider team id, as text. |
| `passes` | Int64 | Open-play passes and crosses attempted. Throw-ins, free kicks, corners and goal kicks are left out. |
| `passes_completed` | Int64 | Open-play passes and crosses that reached a teammate. |
| `pass_share` | Float64 | Team's share of both teams' open-play passes (0 to 1), a common stand-in for possession. |
| `progressive_passes` | Int64 | Passes and crosses flagged is_progressive by soccer_progressive_actions. |
| `progressive_carries` | Int64 | Carries flagged is_progressive by soccer_progressive_actions. |
| `final_third_passes` | Int64 | Open-play passes, completed or not, that began in the attacking third of the pitch. |
| `field_tilt` | Float64 | Team's share of both teams' passes that began in the attacking third (0 to 1). Null when neither team had one. |
| `box_entries` | Int64 | Completed open-play passes, crosses and carries that began outside the opponent's penalty area and ended inside it. |
| `opponent_press_zone_passes` | Int64 | Opponent's open-play passes that began in its own 60% of the pitch, the numerator of ppda. |
| `press_zone_defensive_actions` | Int64 | Team's tackles, interceptions and fouls in the opponent's own 60% of the pitch, the denominator of ppda. |
| `ppda` | Float64 | Opponent passes allowed per defensive action in the pressing zone. Lower means more pressing. Null when the team made no defensive action there. |
| `high_turnovers` | Int64 | Spells of possession won from the opponent in open play that began within 40 m of the opponent's goal. |
| `high_turnover_shots` | Int64 | High turnovers whose spell of possession included a shot. |
| `high_turnover_goals` | Int64 | High turnovers whose spell of possession ended in a goal. |

**Example**

```python
from sportsdataverse.soccer import soccer_match_measures, soccer_open_dataset, soccer_spadl
measures = soccer_match_measures(soccer_spadl(soccer_open_dataset("statsbomb", 8658)))
print(measures.select("team_id", "field_tilt", "ppda", "high_turnovers"))
```

### soccer_open_dataset {#soccer_open_dataset}

`soccer_open_dataset(provider: 'str', match_id: 'Union[int, str]', **kwargs: 'Any') -> 'Any'`

Load one match of a provider's free open event data as a kloppy `EventDataset`.

`provider="statsbomb"` reads StatsBomb open data (https://github.com/statsbomb/open-data)
through `kloppy.statsbomb.load_open_data(match_id=...)`. That data is free for research and
non-commercial use only, under StatsBomb's open-data license -- read it before publishing
anything built on it. This is the input `soccer_spadl` expects;
`soccer_open_events` is the same load flattened to a frame.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `provider` | `str` |  | Open-data provider key; currently `"statsbomb"`. |
| `match_id` | `Union[int, str]` |  | The provider's match id (StatsBomb: e.g. `8658` -- France v Croatia, 2018 World Cup final). |

**Returns**

A kloppy `EventDataset`.

**Raises**

| Exception | Description |
|---|---|
| `ImportError` | Kloppy is not installed -- `pip install "sportsdataverse[soccer]"`. |
| `ValueError` | `provider` is not a supported open-data key. |
| `AssetFetchError` | The events file arrived truncated or corrupt twice (the retry evicts kloppy's cached copy first). |

**Example**

```python
from sportsdataverse.soccer import soccer_open_dataset, soccer_spadl
dataset = soccer_open_dataset("statsbomb", 8658)
actions = soccer_spadl(dataset)

# Pipeline next step (one line)

frame = dataset.to_df(engine="polars")
```

### soccer_open_events {#soccer_open_events}

`soccer_open_events(provider: 'str', match_id: 'Union[int, str]', *, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'Union[pl.DataFrame, pd.DataFrame]'`

Load one match of a provider's free open event data as a tidy frame.

`provider="statsbomb"` reads StatsBomb open data (https://github.com/statsbomb/open-data)
through `kloppy.statsbomb.load_open_data(match_id=...)`. That data is free for research and
non-commercial use only, under StatsBomb's open-data license -- read it before publishing
anything built on it. Other kloppy open samples (Metrica, SkillCorner) follow the same
shape and are added on request.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `provider` | `str` |  | Open-data provider key; currently `"statsbomb"`. |
| `match_id` | `Union[int, str]` |  | The provider's match id (StatsBomb: e.g. `8658` -- France v Croatia, 2018 World Cup final). |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

A polars DataFrame (pandas with `return_as_pandas=True`), one row per event; see `soccer_events_to_frame` for the columns.

| col_name | type | description |
|---|---|---|
| `event_id` | String | Provider's identifier for the event. |
| `event_type` | String | Kloppy event type of the row, upper-case (e.g., "SHOT"). |
| `period_id` | Int64 | Number of the match period the event occurred in, starting at 1 for the first half. |
| `timestamp` | String | Time the event occurred, measured within its period. |
| `end_timestamp` | String | When the event ended, on the same clock as timestamp: the time a pass was received or a carry stopped; null for every other event. |
| `ball_state` | String | Whether the ball was in play at the event, alive or dead; null when the provider does not say. |
| `ball_owning_team` | String | Provider's identifier for the team in possession at the event; null when the provider does not say. |
| `team_id` | String | Provider identifier of the team that performed the event. |
| `player_id` | String | Provider identifier of the player who performed the event. |
| `coordinates_x` | Float64 | Pitch x (length-wise) location of the event, in the dataset's coordinate system: provider units by default (e.g., StatsBomb's 0-120 yards), or 0-1 when loaded with coordinates="kloppy". |
| `coordinates_y` | Float64 | Pitch y (width-wise) location of the event, in the dataset's coordinate system: provider units by default (e.g., StatsBomb's 0-80 yards), or 0-1 when loaded with coordinates="kloppy". |
| `result` | String | Outcome of a pass, carry, take-on, duel, interception or shot, as kloppy names it, such as COMPLETE, INCOMPLETE, OUT, WON, LOST, GOAL or SAVED; null for other events. |
| `success` | Boolean | True when the outcome in result counts as a success (COMPLETE, WON, SUCCESS or GOAL) and False otherwise; null when result is null. |
| `end_coordinates_x` | Float64 | Where the event ended along the length of the pitch, in the units of coordinates_x: where a pass was received, a carry stopped or a shot ended up; null for every other event. |
| `end_coordinates_y` | Float64 | Where the event ended across the width of the pitch, in the units of coordinates_y: where a pass was received, a carry stopped or a shot ended up; null for every other event. |
| `receiver_player_id` | String | Provider's identifier for the player who received the pass; null when no receiver is recorded and for events that are not passes. |
| `set_piece_type` | String | Set piece the event was taken from: GOAL_KICK, FREE_KICK, THROW_IN, CORNER_KICK, PENALTY or KICK_OFF; null in open play. |
| `body_part_type` | String | Body part used, such as RIGHT_FOOT, LEFT_FOOT, HEAD or KEEPER_ARM; null when the provider does not give one. |
| `is_under_pressure` | Boolean | True when the provider marks the player as under pressure during the event; null when it does not say. |
| `pass_type` | String | Kind of pass, such as CROSS, LONG_BALL, HIGH_PASS, HEAD_PASS or THROUGH_BALL; null for an ordinary pass and for events that are not passes. When a pass has several kinds, the last one listed is kept. |
| `duel_type` | String | Kind of duel: AERIAL, GROUND, LOOSE_BALL, TACKLE or SLIDING_TACKLE; null for events that are not duels. When a duel has several kinds, the last one listed is kept. |
| `goalkeeper_type` | String | What the goalkeeper did: SAVE, CLAIM, PUNCH, PICK_UP, SMOTHER, REFLEX or SAVE_ATTEMPT; null for events that are not goalkeeper actions. |
| `is_counter_attack` | Boolean | True when the provider marks the event as part of a counter-attack; null when it does not say. |
| `card_type` | String | Card shown: FIRST_YELLOW, SECOND_YELLOW or RED; null when no card was shown. |

**Raises**

| Exception | Description |
|---|---|
| `ImportError` | Kloppy is not installed -- `pip install "sportsdataverse[soccer]"`. |
| `ValueError` | `provider` is not a supported open-data key. |
| `AssetFetchError` | The events file arrived truncated or corrupt twice (the retry evicts kloppy's cached copy first). |

**Example**

```python
from sportsdataverse.soccer import soccer_open_events
df = soccer_open_events("statsbomb", 8658)
print(df.shape)

# Useful parameter combination

df_pd = soccer_open_events("statsbomb", 8658, coordinates="statsbomb", return_as_pandas=True)

# Pipeline next step (one line)

df.filter(pl.col("event_type") == "SHOT").group_by("team_id").len()
```

### soccer_pass_network {#soccer_pass_network}

`soccer_pass_network(actions: 'pl.DataFrame', *, starters_only: 'bool' = True, return_as_pandas: 'bool' = False) -> 'dict[str, pl.DataFrame] | dict[str, pd.DataFrame]'`

Who passed to whom, and where each player passed and received.

SPADL names no receiver, so the receiver of a completed pass is the teammate who makes the next
action in the same period. A completed pass followed by an opponent's action (a tackle on the
receiver, for example) or by the passer's own has no receiver and joins no link.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `actions` | `DataFrame` |  | SPADL actions from `soccer_spadl`; one frame may hold several matches. |
| `starters_only` | `bool` | `True` | Stop each team's network when its twelfth player first acts, so average positions describe one eleven. `False` uses the whole match. |
| `return_as_pandas` | `bool` | `False` | Return pandas DataFrames instead of polars. |

**Returns**

Two frames: `players` (one row per player with `passes` completed, `received` and the average position `x`, `y` of those touches) and `links` (one row per passer and receiver with `passes`). Positions are meters on the 105 x 68 pitch, attacking left to right.

`players`:

| col_name | type | description |
|---|---|---|
| `game_id` | String | Match identifier as text, from the actions frame. |
| `team_id` | String | Provider team id, as text. |
| `player_id` | String | Provider player id, as text. |
| `passes` | Int64 | Completed passes the player made, set pieces included. |
| `received` | Int64 | Completed passes the player received. |
| `x` | Float64 | Average lengthwise position of the player's passes and receptions, in meters from the team's own goal line (0 to 105). |
| `y` | Float64 | Average widthwise position of the player's passes and receptions, in meters (0 to 68), in the team's attacking orientation. |

`links`:

| col_name | type | description |
|---|---|---|
| `game_id` | String | Match identifier as text, from the actions frame. |
| `team_id` | String | Provider team id, as text. |
| `passer_id` | String | Provider player id, as text, of the player who made the passes. |
| `receiver_id` | String | Provider player id, as text, of the teammate who made the next action after the pass. |
| `passes` | Int64 | Completed passes from this passer to this receiver. |

**Example**

```python
from sportsdataverse.soccer import soccer_open_dataset, soccer_pass_network, soccer_spadl
network = soccer_pass_network(soccer_spadl(soccer_open_dataset("statsbomb", 8658)))
print(network["links"].sort("passes", descending=True).head())
```

### soccer_progressive_actions {#soccer_progressive_actions}

`soccer_progressive_actions(actions: 'pl.DataFrame', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Flag the passes and carries that move the ball well towards goal.

An action is progressive when it is a completed open-play pass, cross or carry that either ends at
least 10 yards (9.144 m) nearer the center of the opponent's goal than it began, or goes into the
penalty area from outside it. Actions that begin in the team's own 40 % of the pitch count only when
they reach the penalty area.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `actions` | `DataFrame` |  | SPADL actions from `soccer_spadl`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

`actions` with `goal_distance_gained` (meters, negative when the ball went away from goal), `is_box_entry` and `is_progressive`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Game identifier as text, taken from the game_id argument when given, otherwise from the kloppy dataset's metadata. |
| `original_event_id` | String | Provider event id of the source event, as text. Null for synthetic dribble actions inserted between consecutive actions. |
| `action_id` | Int64 | Zero-based sequence number of the action within the returned frame, assigned after sorting by game, period and time and after synthetic dribbles are inserted. |
| `period_id` | Int64 | Number of the match period the action occurred in (e.g., 1 for the first half). |
| `time_seconds` | Float64 | Seconds elapsed since the start of the period. Synthetic dribbles use the midpoint between the surrounding actions. |
| `team_id` | String | Provider team id, as text, of the team performing the action. Null when the source event has no team. |
| `player_id` | String | Provider player id, as text, of the player performing the action. Null when the source event has no player. |
| `start_x` | Float64 | Lengthwise start location of the action in meters on a 105 x 68 pitch, measured from the acting team's own goal line so the team always attacks toward x = 105. Clamped to 0–105. |
| `start_y` | Float64 | Widthwise start location of the action in meters on a 105 x 68 pitch with a bottom-left origin, in the acting team's attacking orientation. Clamped to 0–68. |
| `end_x` | Float64 | Lengthwise end location in meters on the 105 x 68 pitch, in the acting team's attacking orientation. It is the receiver location for passes, the carry end for carries, the result location for shots, and the next action's start for clearances; otherwise it equals start_x. For synthetic dribbles it is the next action's start. |
| `end_y` | Float64 | Widthwise end location in meters on the 105 x 68 pitch, in the acting team's attacking orientation. It is the receiver location for passes, the carry end for carries, the result location for shots, and the next action's start for clearances; otherwise it equals start_y. For synthetic dribbles it is the next action's start. |
| `bodypart_id` | Int64 | Integer code of the body part used for the action, in SPADL's body-part list; bodypart_name holds the label. |
| `bodypart_name` | String | SPADL label of the body part used for the action (e.g., "foot", "head"). Synthetic dribbles are always "foot". |
| `type_id` | Int64 | Integer code of the SPADL action type; type_name holds the label. |
| `type_name` | String | SPADL action type label (e.g., "pass", "shot", "clearance", "dribble"). |
| `result_id` | Int64 | Integer code of the action's SPADL outcome; result_name holds the label. |
| `result_name` | String | SPADL outcome label of the action (e.g., "success"). Synthetic dribbles are always "success". |
| `goal_distance_gained` | Float64 | Meters nearer the center of the opponent's goal at the end of the action than at its start. Negative when the ball went away from goal. |
| `is_box_entry` | Boolean | True for a completed open-play pass, cross or carry that went into the opponent's penalty area from outside it. |
| `is_progressive` | Boolean | True for a completed open-play pass, cross or carry that gained at least 9.144 m (10 yards) towards goal from beyond the team's own 40% of the pitch, or that entered the penalty area. |

**Example**

```python
import polars as pl
from sportsdataverse.soccer import soccer_open_dataset, soccer_progressive_actions, soccer_spadl
moves = soccer_progressive_actions(soccer_spadl(soccer_open_dataset("statsbomb", 8658)))
print(moves.group_by("player_id").agg(pl.col("is_progressive").sum()).sort("is_progressive").tail())
```

### soccer_spadl {#soccer_spadl}

`soccer_spadl(dataset: 'Any', *, game_id: 'Optional[Union[int, str]]' = None, return_as_pandas: 'bool' = False) -> "Union[pl.DataFrame, 'pd.DataFrame']"`

Convert a kloppy event dataset to SPADL actions on the 105 x 68 pitch.

Every action attacks left to right (kloppy `ACTION_EXECUTING_TEAM` orientation), so a
frame from any provider kloppy reads is comparable. StatsBomb is the tested path.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `dataset` | `Any` |  | A kloppy `EventDataset` (e.g. from `soccer_open_dataset`). |
| `game_id` | `Optional[Union[int, str]]` | `None` | Game identifier when the dataset's metadata carries none. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per on-ball action with the SPADL columns (`type_name`, `result_name`, `bodypart_name`, start/end coordinates in meters, `time_seconds` from the period's kick-off). Empty dataset -> zero-row frame with the same schema.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Game identifier as text, taken from the game_id argument when given, otherwise from the kloppy dataset's metadata. |
| `original_event_id` | String | Provider event id of the source event, as text. Null for synthetic dribble actions inserted between consecutive actions. |
| `action_id` | Int64 | Zero-based sequence number of the action within the returned frame, assigned after sorting by game, period and time and after synthetic dribbles are inserted. |
| `period_id` | Int64 | Number of the match period the action occurred in (e.g., 1 for the first half). |
| `time_seconds` | Float64 | Seconds elapsed since the start of the period. Synthetic dribbles use the midpoint between the surrounding actions. |
| `team_id` | String | Provider team id, as text, of the team performing the action. Null when the source event has no team. |
| `player_id` | String | Provider player id, as text, of the player performing the action. Null when the source event has no player. |
| `start_x` | Float64 | Lengthwise start location of the action in meters on a 105 x 68 pitch, measured from the acting team's own goal line so the team always attacks toward x = 105. Clamped to 0–105. |
| `start_y` | Float64 | Widthwise start location of the action in meters on a 105 x 68 pitch with a bottom-left origin, in the acting team's attacking orientation. Clamped to 0–68. |
| `end_x` | Float64 | Lengthwise end location in meters on the 105 x 68 pitch, in the acting team's attacking orientation. It is the receiver location for passes, the carry end for carries, the result location for shots, and the next action's start for clearances; otherwise it equals start_x. For synthetic dribbles it is the next action's start. |
| `end_y` | Float64 | Widthwise end location in meters on the 105 x 68 pitch, in the acting team's attacking orientation. It is the receiver location for passes, the carry end for carries, the result location for shots, and the next action's start for clearances; otherwise it equals start_y. For synthetic dribbles it is the next action's start. |
| `bodypart_id` | Int64 | Integer code of the body part used for the action, in SPADL's body-part list; bodypart_name holds the label. |
| `bodypart_name` | String | SPADL label of the body part used for the action (e.g., "foot", "head"). Synthetic dribbles are always "foot". |
| `type_id` | Int64 | Integer code of the SPADL action type; type_name holds the label. |
| `type_name` | String | SPADL action type label (e.g., "pass", "shot", "clearance", "dribble"). |
| `result_id` | Int64 | Integer code of the action's SPADL outcome; result_name holds the label. |
| `result_name` | String | SPADL outcome label of the action (e.g., "success"). Synthetic dribbles are always "success". |

**Raises**

| Exception | Description |
|---|---|
| `ImportError` | Kloppy is missing (`pip install "sportsdataverse[soccer]"`). |
| `ValueError` | Neither the dataset nor `game_id` names the game; or the dataset's provider has no usable coordinate system (unknown / `OTHER`) or its pitch dimensions are not fixed. |

**Example**

```python
from sportsdataverse.soccer import soccer_open_dataset, soccer_spadl
actions = soccer_spadl(soccer_open_dataset("statsbomb", 8658))
print(actions.shape)

# Pipeline next step (one line)

actions.filter(pl.col("type_name") == "shot").group_by("team_id").len()
```

### soccer_xthreat_rate {#soccer_xthreat_rate}

`soccer_xthreat_rate(actions: 'pl.DataFrame', model: 'Optional[XThreat]' = None, *, return_as_pandas: 'bool' = False) -> 'Union[pl.DataFrame, pd.DataFrame]'`

Append `xt_value` (Expected Threat added by each successful pass, dribble or cross) to a SPADL frame.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `actions` | `DataFrame` |  | SPADL actions from `soccer_spadl` (needs `type_name`, `result_name`, start/end coordinates). |
| `model` | `Optional[XThreat]` | `None` | A fitted `XThreat`; `None` uses the bundled grid. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

`actions` with a `Float64` `xt_value` column (null for actions xT does not value).

| col_name | type | description |
|---|---|---|
| `game_id` | String | Identifier of the match the action belongs to, carried over from the source event data. |
| `original_event_id` | String | Identifier of the source provider event that this SPADL action was converted from. |
| `action_id` | Int64 | Sequential index of the SPADL action within its match. |
| `period_id` | Int64 | Number of the match period in which the action occurred (1 for the first half, 2 for the second half, higher values for any extra periods). |
| `time_seconds` | Float64 | Time at which the action started, in seconds elapsed within its period. |
| `team_id` | String | Identifier of the team that performed the action. |
| `player_id` | String | Identifier of the player who performed the action. |
| `start_x` | Float64 | Lengthwise pitch coordinate where the action started, in meters (0 to 105) on SPADL's 105 x 68 pitch, oriented to the acting team's attack. |
| `start_y` | Float64 | Widthwise pitch coordinate where the action started, in meters (0 to 68) on SPADL's 105 x 68 pitch, oriented to the acting team's attack. |
| `end_x` | Float64 | Lengthwise pitch coordinate where the action ended, in meters (0 to 105) on SPADL's 105 x 68 pitch, oriented to the acting team's attack. |
| `end_y` | Float64 | Widthwise pitch coordinate where the action ended, in meters (0 to 68) on SPADL's 105 x 68 pitch, oriented to the acting team's attack. |
| `bodypart_id` | Int64 | Numeric SPADL code for the body part used to perform the action. |
| `bodypart_name` | String | Name of the body part used to perform the action, as labeled in the SPADL vocabulary. |
| `type_id` | Int64 | Numeric SPADL code for the action type. |
| `type_name` | String | Name of the SPADL action type (e.g., "pass", "dribble", "cross"). |
| `result_id` | Int64 | Numeric SPADL code for the outcome of the action. |
| `result_name` | String | Name of the action's SPADL outcome (e.g., "success"). |
| `xt_value` | Float64 | Expected Threat (xT) added by the action, computed from the xT grid as the change in threat between its start and end locations. By default this uses the package's bundled grid fit on StatsBomb open data. Only successful passes, dribbles and crosses are valued; all other actions are null. |

**Raises**

| Exception | Description |
|---|---|
| `NotFittedError` | If `model` is an unfitted grid. |

**Example**

```python
import polars as pl
from sportsdataverse.soccer import soccer_open_dataset, soccer_spadl, soccer_xthreat_rate
actions = soccer_xthreat_rate(soccer_spadl(soccer_open_dataset("statsbomb", 8658)))
print(actions.group_by("player_id").agg(pl.col("xt_value").sum()).sort("xt_value", descending=True).head())
```

### soccer_xthreat_timeline {#soccer_xthreat_timeline}

`soccer_xthreat_timeline(actions: 'pl.DataFrame', *, minutes: 'int' = 5, model: 'XThreat | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Expected Threat each team created through the match, in slices of `minutes`.

`xt_created` adds up the positive Expected Threat of completed passes, crosses and carries. Moves
away from goal are not subtracted. Every slice from kick-off to the period's last action is present
for both teams, so a quiet spell reads as zero.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `actions` | `DataFrame` |  | SPADL actions from `soccer_spadl`; one frame may hold several matches. |
| `minutes` | `int` | `5` | Length of a slice in minutes, at least 1. |
| `model` | `XThreat \| None` | `None` | A fitted `XThreat`; `None` uses the bundled grid. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per match, period, slice and team: `minute` (the slice's first minute, counted from the period's kick-off), `xt_created`, `shots` and `goals`. Own goals are not in `goals`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Match identifier as text, from the actions frame. |
| `period_id` | Int64 | Number of the match period (1 for the first half, 2 for the second, 3 and 4 for extra time). |
| `minute` | Int64 | First minute of the slice, counted from the kick-off of its period. |
| `team_id` | String | Provider team id, as text. |
| `xt_created` | Float64 | Expected Threat the team's completed passes, crosses and carries added in the slice, counting only positive values. |
| `shots` | Int64 | Shots by the team in the slice, penalties and direct free kicks included. |
| `goals` | Int64 | Shots by the team that scored in the slice. Own goals are not counted. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `minutes` is below 1. |

**Example**

```python
from sportsdataverse.soccer import soccer_open_dataset, soccer_spadl, soccer_xthreat_timeline
flow = soccer_xthreat_timeline(soccer_spadl(soccer_open_dataset("statsbomb", 8658)))
print(flow.pivot("team_id", index=["period_id", "minute"], values="xt_created"))
```
