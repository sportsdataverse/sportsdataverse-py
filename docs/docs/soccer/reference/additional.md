---
title: Soccer (all) — additional Python functions
sidebar_label: Additional functions
description: "Soccer (all) — additional Python functions — additional functions in sdv-py, the SportsDataverse Python package."
sidebar_position: 50
---
# Soccer (all) — additional Python functions

Hand-written wrappers, loaders, and helpers in `sportsdataverse.soccer` that are not
generated API-endpoint wrappers (those have their own reference pages).

## kloppy open event data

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
| `end_timestamp` | String |  |
| `ball_state` | String |  |
| `ball_owning_team` | String |  |
| `team_id` | String | Provider's identifier for the team that performed the event. |
| `player_id` | String | Provider's identifier for the player who performed the event; empty for events without a player. |
| `coordinates_x` | Float64 | Pitch x (length-wise) location where the event started, in the dataset's coordinate system (0-1 normalized under kloppy's default). |
| `coordinates_y` | Float64 | Pitch y (width-wise) location where the event started, in the dataset's coordinate system (0-1 normalized under kloppy's default). |
| `result` | String |  |
| `success` | Boolean |  |
| `end_coordinates_x` | Float64 |  |
| `end_coordinates_y` | Float64 |  |
| `receiver_player_id` | String |  |
| `set_piece_type` | String |  |
| `body_part_type` | String |  |
| `is_under_pressure` | Boolean |  |
| `pass_type` | String |  |
| `duel_type` | String |  |
| `goalkeeper_type` | String |  |
| `is_counter_attack` | Boolean |  |
| `card_type` | String |  |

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
| `end_timestamp` | String |  |
| `ball_state` | String |  |
| `ball_owning_team` | String |  |
| `team_id` | String | Provider identifier of the team that performed the event. |
| `player_id` | String | Provider identifier of the player who performed the event. |
| `coordinates_x` | Float64 | Pitch x (length-wise) location of the event, in the dataset's coordinate system: provider units by default (e.g., StatsBomb's 0-120 yards), or 0-1 when loaded with coordinates="kloppy". |
| `coordinates_y` | Float64 | Pitch y (width-wise) location of the event, in the dataset's coordinate system: provider units by default (e.g., StatsBomb's 0-80 yards), or 0-1 when loaded with coordinates="kloppy". |
| `result` | String |  |
| `success` | Boolean |  |
| `end_coordinates_x` | Float64 |  |
| `end_coordinates_y` | Float64 |  |
| `receiver_player_id` | String |  |
| `set_piece_type` | String |  |
| `body_part_type` | String |  |
| `is_under_pressure` | Boolean |  |
| `pass_type` | String |  |
| `duel_type` | String |  |
| `goalkeeper_type` | String |  |
| `is_counter_attack` | Boolean |  |
| `card_type` | String |  |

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

## reep football id register

### soccer_espn_reep_team_crosswalk {#soccer_espn_reep_team_crosswalk}

`soccer_espn_reep_team_crosswalk(league: 'str | None' = None, *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

ESPN soccer team id -> reep team id, with reep's ids for the same club at about 20 providers.

One row per ESPN team in the leagues the table covers: `eng.1`, `eng.2`, `esp.1`, `ger.1`,
`ita.1`, `fra.1`, `usa.1` and `mex.1` (the clubs ESPN listed when the table was built,
2026-11-26). The table ships with sdv-py; no request is made. reep data is CC0 1.0 (release
2026.25). NWSL is not covered: reep has no row for 5 of its 16 clubs, below the 75% per-league floor.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `league` | `str \| None` | `None` | An ESPN league slug from the list above, to keep that league's rows; `None` (default) returns every league. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

polars.DataFrame | pandas.DataFrame: one row per `espn_team_id` (unique). Every column is text (Utf8): `espn_team_id` joins `espn_soccer_teams_site().team_id` and the ESPN soccer scoreboard and summary team ids as it is. The reep columns are null when no reep row is that club (`match_method == "unmatched"`).

| col_name | type | description |
|---|---|---|
| `espn_team_id` | String | ESPN soccer team id, digits as text (Utf8, the dtype of team_id in espn_soccer_teams_site and the ESPN soccer scoreboard and summary frames); unique in the table. |
| `espn_league` | String | ESPN league slug the team was listed under when the table was built (eng.1, eng.2, esp.1, ger.1, ita.1, fra.1, usa.1, mex.1). |
| `espn_display_name` | String | ESPN display name of the team at build time (e.g. 'Manchester United'). |
| `espn_abbreviation` | String | ESPN team abbreviation at build time (e.g. 'MAN' for Manchester United). |
| `reep_id` | String | reep team id (reep_t + 8 hex characters); null when no reep row is this club. No reep_id appears on two ESPN teams. |
| `reep_name` | String | Club name as reep records it (e.g. 'Manchester United F.C.'). |
| `reep_country` | String | Country reep records for the club ('United Kingdom' for English clubs, 'Wales' for some Welsh ones). |
| `key_wikidata` | String | Wikidata entity id of the club (e.g. 'Q18656'). |
| `key_transfermarkt` | String | Transfermarkt club id, digits as text (e.g. '985'). |
| `key_fbref` | String | FBref squad id (8 hex characters). |
| `key_soccerway` | String | Soccerway's numeric id for the club, as text (e.g. '725' for Hull City). |
| `key_opta` | String | Opta team UUID (25 alphanumeric characters). |
| `key_opta_numeric` | String | Opta numeric team id. |
| `key_kicker` | String | kicker.de club slug. |
| `key_flashscore` | String | Flashscore's slug/id path for the club (e.g. 'liverpool/lId4TMwf'); set for only a few clubs. |
| `key_sofascore` | String | Sofascore's id for the club; the register release bundled here carries none for these clubs, so every row is null. |
| `key_soccerbase` | String | Soccerbase's numeric id for the club, as text (e.g. '1310' for Hull City). |
| `key_uefa` | String | UEFA's numeric club id (uefa.com), as text (e.g. '2600537' for Hull City). |
| `key_footballdatabase_eu` | String | footballdatabase.eu club id. |
| `key_worldfootball` | String | worldfootball.net club slug. |
| `key_playmakerstats` | String | playmakerstats.com team id. |
| `key_clubelo` | String | ClubElo club name (the key its ratings use, e.g. 'ManUnited'). |
| `key_sportmonks` | String | Sportmonks' numeric team id, as text (e.g. '22' for Hull City). |
| `key_api_football` | String | API-Football team id. |
| `key_sofifa` | String | SoFIFA's numeric team id (the EA FC ratings site), as text (e.g. '1' for Arsenal). |
| `key_fotmob` | String | FotMob's numeric team id, as text (e.g. '10204' for Brighton & Hove Albion). |
| `key_thesportsdb` | String | TheSportsDB's numeric team id, as text (e.g. '133617' for Hull City). |
| `key_understat` | String | Understat's numeric team id, as text (e.g. '244' for Brentford); null for clubs Understat does not cover. |
| `key_capology` | String | Capology club slug. |
| `match_method` | String | How the ESPN team was tied to reep. 'key_espn' (reep already carries this ESPN id), 'name' (exactly one reep row in the league's country shares a normalized name or alias), 'review' (settled by hand in tools/soccer_espn_reep_overrides.yaml), 'unmatched' (reviewed; no reep row is this club, reep columns null). |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If *league* is not one of the covered league slugs. |

**Example**

```python
from sportsdataverse.soccer import soccer_espn_reep_team_crosswalk
xw = soccer_espn_reep_team_crosswalk()
print(xw.shape)

# One league, as pandas

epl = soccer_espn_reep_team_crosswalk(league="eng.1", return_as_pandas=True)

# Pipeline next step (one line)

xw.select("espn_team_id", "key_transfermarkt", "key_fbref").drop_nulls("key_transfermarkt")
```

## Transfermarkt dataset (CC0)

### load_soccer_transfermarkt_clubs {#load_soccer_transfermarkt_clubs}

`load_soccer_transfermarkt_clubs(*, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Load the CC0 Transfermarkt clubs table: one row per club of the first-tier leagues the dataset covers.

About 800 clubs, each with its league, squad profile and stadium as of its last season in the dataset.
A snapshot current to 2026-07-06 (not refreshed), read on every call from the release mirror.
License: CC0 1.0.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

polars.DataFrame | pandas.DataFrame: one row per `club_id` (Int64), the id `soccer_espn_transfermarkt_team_crosswalk` maps ESPN teams to. A column holding a value of another type comes back as text with a `SchemaDriftWarning`.

| col_name | type | description |
|---|---|---|
| `club_id` | Int64 | Transfermarkt club id (Int64); the club_id of soccer_espn_transfermarkt_team_crosswalk. |
| `club_code` | String | Transfermarkt URL slug of the club (e.g. 'fc-barcelona'). |
| `name` | String | Club name as Transfermarkt writes it (e.g. 'FC Barcelona'). |
| `domestic_competition_id` | String | Transfermarkt id of the club's domestic league (e.g. 'ES1'); joins competition_id of load_soccer_transfermarkt_competitions. |
| `squad_size` | Int64 | Players in the club's squad in its last season in the dataset. |
| `average_age` | Float64 | Average age of that squad, in years. |
| `foreigners_number` | Int64 | Players in that squad without the club's nationality. |
| `foreigners_percentage` | Float64 | foreigners_number as a percentage of squad_size; null when Transfermarkt shows none. |
| `national_team_players` | Int64 | Players in that squad capped by a senior national team. |
| `stadium_name` | String | Name of the club's home stadium. |
| `stadium_seats` | Int64 | Seating capacity of that stadium. |
| `net_transfer_record` | String | Net transfer balance as Transfermarkt displays it, text with currency and unit (e.g. '+€5.90m', '€-25.00m'). |
| `coach_name` | String | Head coach Transfermarkt lists; null for about half the clubs. |
| `last_season` | Int64 | Start year of the club's last season in a covered competition (2025 = 2025-26). |
| `url` | String | Transfermarkt page of the club. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | The original source answered 400 / 422. |
| `NoDataError` | The original source answered 404 (the file moved). |
| `AssetFetchError` | The original source, read when the release mirror cannot be (with a warning), failed (429, 5xx, a dropped connection), returned something other than a readable gzip CSV with rows, or lacks a column this loader types. |

**Example**

```python
from sportsdataverse.soccer import load_soccer_transfermarkt_clubs
clubs = load_soccer_transfermarkt_clubs()

# ESPN Premier League teams with their Transfermarkt club rows

from sportsdataverse.soccer import soccer_espn_transfermarkt_team_crosswalk
soccer_espn_transfermarkt_team_crosswalk(league="eng.1").join(clubs, on="club_id", how="left")
```

### load_soccer_transfermarkt_competitions {#load_soccer_transfermarkt_competitions}

`load_soccer_transfermarkt_competitions(*, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Load the CC0 Transfermarkt competitions table: the leagues and cups the dataset covers.

65 competitions: first-tier domestic leagues, domestic cups and international club competitions, read
on every call from the release mirror. License: CC0 1.0.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

polars.DataFrame | pandas.DataFrame: one row per `competition_id` (text, e.g. `"GB1"`), the id the clubs and players tables carry as `domestic_competition_id` / `current_club_domestic_competition_id`.

| col_name | type | description |
|---|---|---|
| `competition_id` | String | Transfermarkt competition id (e.g. 'GB1', 'CL'). |
| `competition_code` | String | Transfermarkt URL slug of the competition (e.g. 'premier-league'). |
| `name` | String | Competition name as its slug (e.g. 'premier-league'). |
| `sub_type` | String | Kind of competition (e.g. 'first_tier', 'domestic_cup', 'uefa_champions_league', 'world_cup'). |
| `type` | String | Competition group - 'domestic_league', 'domestic_cup', 'international_cup', 'national_team_competition' or 'other'. |
| `country_id` | Int64 | Transfermarkt country id (Int64); -1 for international competitions. |
| `country_name` | String | Country name; null for international competitions. |
| `domestic_league_code` | String | Id of the country's first-tier league; null for international competitions. |
| `confederation` | String | Confederation as Transfermarkt names it ('europa', 'amerika', 'asien', 'afrika', 'fifa'). |
| `total_clubs` | Int64 | Clubs in the competition; null for some cups and national-team competitions. |
| `url` | String | Transfermarkt page of the competition. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | The original source answered 400 / 422. |
| `NoDataError` | The original source answered 404 (the file moved). |
| `AssetFetchError` | The original source, read when the release mirror cannot be (with a warning), failed (429, 5xx, a dropped connection), returned something other than a readable gzip CSV with rows, or lacks a column this loader types. |

**Example**

```python
from sportsdataverse.soccer import load_soccer_transfermarkt_competitions
comps = load_soccer_transfermarkt_competitions()

# First-tier leagues only

import polars as pl
comps.filter(pl.col("sub_type") == "first_tier")
```

### load_soccer_transfermarkt_player_valuations {#load_soccer_transfermarkt_player_valuations}

`load_soccer_transfermarkt_player_valuations(*, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Load the CC0 Transfermarkt market-value history: one row per player and valuation date.

About 656,000 valuations, from 2000 to 2026-06-12 (the snapshot is not refreshed), read on every call from
the release mirror. License: CC0 1.0.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

polars.DataFrame | pandas.DataFrame: one row per (`player_id`, `date`); `player_id` and `current_club_id` are Int64 and join the players and clubs tables. A column holding a value of another type comes back as text with a `SchemaDriftWarning`.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Transfermarkt player id (Int64); joins load_soccer_transfermarkt_players. |
| `date` | Date | Date of the valuation (2000-01-20 to 2026-06-12 in the snapshot). |
| `market_value_in_eur` | Int64 | Market value Transfermarkt assigned on that date, in euros. |
| `current_club_name` | String | Club the player was at on that date ('Unknown' when Transfermarkt does not say). |
| `current_club_id` | Int64 | Transfermarkt id of that club (Int64). |
| `player_club_domestic_competition_id` | String | Domestic league id of that club (e.g. 'BE1'); null for clubs outside the covered leagues. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | The original source answered 400 / 422. |
| `NoDataError` | The original source answered 404 (the file moved). |
| `AssetFetchError` | The original source, read when the release mirror cannot be (with a warning), failed (429, 5xx, a dropped connection), returned something other than a readable gzip CSV with rows, or lacks a column this loader types. |

**Example**

```python
from sportsdataverse.soccer import load_soccer_transfermarkt_player_valuations
values = load_soccer_transfermarkt_player_valuations()

# One player's value curve

import polars as pl
values.filter(pl.col("player_id") == 418560).sort("date")
```

### load_soccer_transfermarkt_players {#load_soccer_transfermarkt_players}

`load_soccer_transfermarkt_players(*, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Load the CC0 Transfermarkt players table: one row per player, with current club and market value.

About 50,000 players: everyone who appeared for a club of the first-tier leagues the dataset covers
(Premier League, LaLiga, Bundesliga, Serie A, Ligue 1, MLS, Liga MX and about 20 more). A snapshot
current to 2026-07-06 (not refreshed), read on every call from the release mirror. License: CC0 1.0.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

polars.DataFrame | pandas.DataFrame: one row per `player_id` (Int64). `current_club_id` (Int64) joins `club_id` of `load_soccer_transfermarkt_clubs` and of `soccer_espn_transfermarkt_team_crosswalk`. A column holding a value of another type comes back as text with a `SchemaDriftWarning`.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Transfermarkt player id (Int64), unique in the table. |
| `first_name` | String | Given name; null when Transfermarkt shows one name only. |
| `last_name` | String | Family name (or the single name). |
| `name` | String | Full name as Transfermarkt shows it. |
| `last_season` | Int64 | Start year of the last season the player appeared in a covered competition (2025 = 2025-26). |
| `current_club_id` | Int64 | Transfermarkt id of the player's club at the snapshot (Int64); joins club_id. |
| `player_code` | String | Transfermarkt URL slug of the player. |
| `country_of_birth` | String | Country of birth. |
| `city_of_birth` | String | City of birth, as Transfermarkt writes it (may carry trailing non-breaking spaces). |
| `country_of_citizenship` | String | First citizenship Transfermarkt lists. |
| `date_of_birth` | Date | Player's date of birth as Transfermarkt records it (Date); null for about 50 players. |
| `sub_position` | String | Detailed position (e.g. 'Centre-Forward', 'Left-Back'). |
| `position` | String | Position group - 'Goalkeeper', 'Defender', 'Midfield', 'Attack' or 'Missing'. |
| `foot` | String | Preferred foot - 'right', 'left' or 'both'; null when unknown. |
| `height_in_cm` | Int64 | Height in centimeters. |
| `contract_expiration_date` | Date | Date the player's current contract ends; null when unknown. |
| `agent_name` | String | Player's agency as Transfermarkt lists it. |
| `image_url` | String | URL of the player's Transfermarkt portrait. |
| `international_caps` | Int64 | Senior caps for current_national_team_id; null when uncapped. |
| `international_goals` | Int64 | Senior international goals; null when uncapped. |
| `current_national_team_id` | Int64 | Transfermarkt id of the national team the player represents (Int64); null when none. |
| `url` | String | Transfermarkt page of the player. |
| `current_club_domestic_competition_id` | String | Domestic league id of current_club_id (e.g. 'GB1'). |
| `current_club_name` | String | Name of current_club_id as Transfermarkt writes it (often the legal name, e.g. 'Società Sportiva Lazio S.p.A.'). |
| `market_value_in_eur` | Int64 | Latest Transfermarkt market value, in euros; null when none is listed. |
| `highest_market_value_in_eur` | Int64 | Highest market value Transfermarkt has recorded for the player, in euros. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | The original source answered 400 / 422. |
| `NoDataError` | The original source answered 404 (the file moved). |
| `AssetFetchError` | The original source, read when the release mirror cannot be (with a warning), failed (429, 5xx, a dropped connection), returned something other than a readable gzip CSV with rows, or lacks a column this loader types. |

**Example**

```python
from sportsdataverse.soccer import load_soccer_transfermarkt_players
players = load_soccer_transfermarkt_players()
print(players.shape)

# Most valuable players

players.sort("market_value_in_eur", descending=True, nulls_last=True).head(10)
```

### load_soccer_transfermarkt_transfers {#load_soccer_transfermarkt_transfers}

`load_soccer_transfermarkt_transfers(*, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Load the CC0 Transfermarkt transfers table: one row per player move between clubs, with its fee.

About 175,000 transfers involving the clubs the dataset covers, to the 2025-26 season (the snapshot is
current to 2026-07-06 and not refreshed), read on every call from the release mirror. License: CC0 1.0.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

polars.DataFrame | pandas.DataFrame: one row per transfer. `player_id`, `from_club_id` and `to_club_id` are Int64 Transfermarkt ids. A column holding a value of another type comes back as text with a `SchemaDriftWarning`.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Transfermarkt player id (Int64). |
| `transfer_date` | Date | Date the move takes effect; a pre-agreed future move can be dated years ahead. |
| `transfer_season` | String | Season of the move as Transfermarkt writes it (e.g. '25/26'). |
| `from_club_id` | Int64 | Transfermarkt id of the selling club (Int64). |
| `to_club_id` | Int64 | Transfermarkt id of the buying club (Int64). |
| `from_club_name` | String | Name of the selling club. |
| `to_club_name` | String | Name of the buying club. |
| `transfer_fee` | Float64 | Fee in euros; 0 for a free transfer, null when Transfermarkt shows no fee (undisclosed or unknown). |
| `market_value_in_eur` | Float64 | Player's Transfermarkt market value at the time of the move, in euros; Float64 because the file writes it with decimals, e.g. '700000.000'). |
| `player_name` | String | Name of the player. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | The original source answered 400 / 422. |
| `NoDataError` | The original source answered 404 (the file moved). |
| `AssetFetchError` | The original source, read when the release mirror cannot be (with a warning), failed (429, 5xx, a dropped connection), returned something other than a readable gzip CSV with rows, or lacks a column this loader types. |

**Example**

```python
from sportsdataverse.soccer import load_soccer_transfermarkt_transfers
moves = load_soccer_transfermarkt_transfers()

# The largest fees of one season

import polars as pl
moves.filter(pl.col("transfer_season") == "25/26").sort("transfer_fee", descending=True, nulls_last=True)
```

### soccer_espn_transfermarkt_player_crosswalk {#soccer_espn_transfermarkt_player_crosswalk}

`soccer_espn_transfermarkt_player_crosswalk(league: 'str | None' = None, *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

ESPN soccer athlete id -> Transfermarkt `player_id`, for the first-tier leagues' current ESPN rosters.

One row per athlete on the ESPN rosters (fetched 2026-11-27) of the eng.1, esp.1, ger.1, ita.1, fra.1, usa.1 and
mex.1 teams whose Transfermarkt club is in the dataset: 4,346 athletes, 3,661 resolved (84%). The table ships
with sdv-py; no request is made. An athlete is resolved by birth date and name against every Transfermarkt
player: exactly one player with the same birth date and a shared name token, or, among several, the one with the
athlete's citizenship. A 1 January birth date is too common a stand-in to count alone, so such an athlete is
resolved only when exactly one same-date, same-name player also plays for the team's Transfermarkt club (or
moved to it from 2025-07-01) or shares the citizenship. No player is matched to two athletes, and where the reep
register carries both ids they agree on 99% of 2,478 pairs. Known limits: an ESPN birth date that belongs to a
same-surname player resolves to that player (about a dozen athletes found at review), first names are not
compared, and ESPN and Transfermarkt spell some countries differently ("USA", "Ivory Coast"), so the
citizenship checks never fire for those athletes. The Transfermarkt data ends in July 2026, so a player who
joined later can resolve with his previous club.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `league` | `str \| None` | `None` | One of the seven ESPN league slugs above, to keep that league's rows; `None` (default) returns all. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

polars.DataFrame | pandas.DataFrame: one row per `espn_athlete_id` (Utf8, unique). `player_id` (Int64) joins `load_soccer_transfermarkt_players().player_id` and `load_soccer_transfermarkt_player_valuations()`; it is null, with `match_method == "unmatched"`, when no rule resolved the athlete.

| col_name | type | description |
|---|---|---|
| `espn_athlete_id` | String | ESPN soccer athlete id, digits as text (Utf8, as the ESPN soccer roster frames carry it); unique in the table. |
| `espn_team_id` | String | ESPN team whose roster listed the athlete on 2026-11-27 (Utf8). |
| `espn_league` | String | ESPN league slug of that team (eng.1, esp.1, ger.1, ita.1, fra.1, usa.1, mex.1). |
| `espn_date_of_birth` | Date | Birth date ESPN gives for the athlete; null when ESPN gives none (the athlete is then unmatched). |
| `player_id` | Int64 | Transfermarkt player id (Int64); joins player_id of load_soccer_transfermarkt_players and load_soccer_transfermarkt_player_valuations. Null when unmatched; never on two athletes. |
| `tm_name` | String | Transfermarkt name of the matched player; null when unmatched. |
| `match_method` | String | How the athlete was resolved. 'name_dob' (the only Transfermarkt player with the same birth date and a shared name token), 'name_dob_nationality' (several such players, one with the athlete's citizenship), 'name_jan1_club' / 'name_jan1_nationality' (a 1 January birth date, resolved only because exactly one such player is also at the team's Transfermarkt club or shares the citizenship), or 'unmatched'. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If *league* is not one of the covered league slugs. |

**Example**

```python
from sportsdataverse.soccer import soccer_espn_transfermarkt_player_crosswalk
xw = soccer_espn_transfermarkt_player_crosswalk()
print(xw.shape)

# One league, as pandas

epl = soccer_espn_transfermarkt_player_crosswalk(league="eng.1", return_as_pandas=True)

# Market values for ESPN athletes

from sportsdataverse.soccer import load_soccer_transfermarkt_players
xw = soccer_espn_transfermarkt_player_crosswalk()
xw.join(load_soccer_transfermarkt_players(), on="player_id").select("espn_athlete_id", "market_value_in_eur")
```

### soccer_espn_transfermarkt_team_crosswalk {#soccer_espn_transfermarkt_team_crosswalk}

`soccer_espn_transfermarkt_team_crosswalk(league: 'str | None' = None, *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

ESPN soccer team id -> Transfermarkt `club_id`, for the leagues of the ESPN <-> reep crosswalk.

Read from the bundled ESPN <-> reep table (`soccer_espn_reep_team_crosswalk`), whose reep rows carry
the Transfermarkt id, plus a reviewed id for a club whose reep row has none. No request is made. A
newly promoted club can carry a `club_id` the Transfermarkt clubs table does not list: that snapshot
ends in July 2026 and covers first tiers only.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `league` | `str \| None` | `None` | An ESPN league slug of the reep crosswalk (`eng.1`, `eng.2`, `esp.1`, `ger.1`, `ita.1`, `fra.1`, `usa.1`, `mex.1`); `None` (default) returns every league. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

polars.DataFrame | pandas.DataFrame: one row per `espn_team_id` (Utf8, unique; joins the ESPN soccer frames' team ids). `club_id` is Int64, null when no Transfermarkt id is known, and never on two ESPN teams.

| col_name | type | description |
|---|---|---|
| `espn_team_id` | String | ESPN soccer team id, digits as text (Utf8, as the ESPN soccer frames carry team ids); unique. |
| `espn_league` | String | ESPN league slug the team was listed under when the ESPN <-> reep crosswalk was built. |
| `espn_display_name` | String | ESPN display name of the team at that build. |
| `club_id` | Int64 | Transfermarkt club id (Int64); joins club_id of load_soccer_transfermarkt_clubs and current_club_id of load_soccer_transfermarkt_players. Null when no Transfermarkt id is known; never on two ESPN teams. |
| `match_method` | String | Where club_id comes from - 'reep' (the reep row's Transfermarkt id) or 'review' (reviewed by hand because the reep row has none); null with club_id. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If *league* is not one of the covered league slugs. |

**Example**

```python
from sportsdataverse.soccer import soccer_espn_transfermarkt_team_crosswalk
tm = soccer_espn_transfermarkt_team_crosswalk(league="eng.1")

# Current Transfermarkt squads of the ESPN Premier League teams

from sportsdataverse.soccer import load_soccer_transfermarkt_players
tm.join(load_soccer_transfermarkt_players(), left_on="club_id", right_on="current_club_id")
```

## Analytics

### soccer_game_story {#soccer_game_story}

`soccer_game_story(summaries: 'dict | list[dict]', *, return_as_pandas: 'bool' = False) -> 'dict[str, pl.DataFrame] | dict[str, pd.DataFrame]'`

How the winner won it, for one or many soccer matches: edges in goals, the moment, halves, runs, performers.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `summaries` | `dict \| list[dict]` |  | One raw ESPN match summary or a list of them (`espn_soccer_summary(league, event_id, return_parsed=False)`), any league. |
| `return_as_pandas` | `bool` | `False` | Return pandas frames instead of polars. |

**Returns**

`{"summary", "edges", "moment", "periods", "runs", "performers"}`, the frames of `~sportsdataverse._common.game_story.GAME_STORY_SCHEMAS`: the goals by kind (adding up to the margin exactly) and shots on target, in goals and ranked; the winner's go-ahead-for-good goal (`rule` `deciding_score`); `H1`, `H2`, `ET1`, `ET2`; each side's largest unanswered run of goals; the goals-plus-assists leader. A summary without both teams' final score is skipped; one without a game id is skipped with a `UserWarning`.

`summary`:

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | The match's ESPN event id. |
| `home_team_id` | Int64 | Home team's ESPN team id. |
| `away_team_id` | Int64 | Away team's ESPN team id. |
| `home_score` | Int64 | Home team's official final score. |
| `away_score` | Int64 | Away team's official final score. |
| `winner_team_id` | Int64 | Winning team's id; null on a tie. |
| `loser_team_id` | Int64 | Losing team's id; null on a tie. |
| `margin` | Int64 | Winner's final score less the loser's; 0 on a tie. |
| `decided` | Boolean | True when the game has a winner (false on a tie). |
| `periods_agree` | Boolean | True when the period sums (from the play-by-play's running score) equal the official final; false flags a source whose plays end on another score. |
| `n_periods` | Int64 | Periods played, overtimes included. |
| `overtime` | Boolean | True when the game went past regulation. |
| `pbp_partial` | Boolean | True when the game is told on plays that stop short of its final (college football given the schedule's finals), so the final is the schedule's and the other frames cover only the plays there are; false otherwise. |

`edges`:

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | The match's ESPN event id. |
| `winner_team_id` | Int64 | Winning team's id (null on a tie, where the edges read from the home side's view). |
| `loser_team_id` | Int64 | Losing team's id (null on a tie). |
| `edge` | String | Edge name. Accounting: open_play_goals, set_piece_goals (direct free kicks and goals following a corner or set piece), penalty_goals, own_goals_for; together the margin exactly. Split: shots_on_target, priced at the match's goals per shot on target. |
| `kind` | String | accounting for edges that split the game between them (their points_worth add up to the margin, exactly or nearly; see the function's docstring), split for overlapping cuts. |
| `unit` | String | Always goals: the scoring unit the edges are priced in. |
| `winner_value` | Float64 | Winner's value for the edge in the edge's own unit: points for a points edge, a rate for a rate edge. |
| `loser_value` | Float64 | Loser's value for the edge, in the same unit as winner_value. |
| `points_worth` | Float64 | The winner's edge in the sport's scoring unit: the winner's points from the edge less the loser's. Positive favors the winner. |
| `rank` | Int64 | Rank of the edge within the game by points_worth, 1 = largest; equal worths keep the edge list's order. |

`moment`:

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | The match's ESPN event id. |
| `play_id` | Int64 | ESPN key-event id of the deciding goal (null for a shootout's closing row). |
| `order` | Int64 | The play's position in the game's play order. |
| `period` | Int64 | Period of the play. |
| `clock` | String | Game clock of the play as the source shows it. |
| `team_id` | Int64 | Team of the play: the event's team (hockey), the batting team (baseball), the scoring team (soccer). |
| `text` | String | Play description as the source writes it. |
| `wpa` | Float64 | Home win probability after the play less before it. |
| `winner_wpa` | Float64 | The same change from the winner's side (null on a tie). |
| `home_score` | Int64 | Home score after the play. |
| `away_score` | Int64 | Away score after the play. |
| `rule` | String | Always deciding_score: no in-game win-probability model ships for this league, so the moment is the winner's go-ahead-for-good score. |

`periods`:

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | The match's ESPN event id. |
| `period` | Int64 | Period number, from 1; overtimes follow regulation. |
| `period_label` | String | H1, H2, then ET1, ET2 for extra time (a penalty shootout is not a period). |
| `is_overtime` | Boolean | True for a period after regulation. |
| `home_pts` | Int64 | Home points in the period: its last running score less the previous period's. |
| `away_pts` | Int64 | Away points in the period. |
| `home_cum` | Int64 | Home running score at the end of the period. |
| `away_cum` | Int64 | Away running score at the end of the period. |

`runs`:

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | The match's ESPN event id. |
| `team_id` | Int64 | Team that made the run. |
| `points` | Int64 | The side's largest unanswered run: points it scored in a row with no score by the other side (a score correction stays in the run and counts against its side). |
| `start_order` | Int64 | Play order of the run's first score. |
| `end_order` | Int64 | Play order of the run's last score. |
| `start_period` | Int64 | Period of the run's first score. |
| `end_period` | Int64 | Period of the run's last score. |
| `home_score_after` | Int64 | Home score at the end of the run. |
| `away_score_after` | Int64 | Away score at the end of the run. |

`performers`:

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | The match's ESPN event id. |
| `team_id` | Int64 | Team of the top performer. |
| `player_id` | Int64 | The side's top performer's player id. |
| `player_name` | String | Player's display name. |
| `metric` | String | Always goals_assists: goals plus assists, the metric the performer is chosen by. |
| `value` | Float64 | The player's goals plus assists from the goal events (ties go to goals). |

**Example**

```python
from sportsdataverse.soccer.soccer_espn_ext import espn_soccer_summary
from sportsdataverse.soccer.soccer_game_story import soccer_game_story
story = soccer_game_story(espn_soccer_summary("eng.1", event_id=704279, return_parsed=False))
story["edges"]

# A matchday

from sportsdataverse.soccer.soccer_espn_ext import espn_soccer_scoreboard
day = espn_soccer_scoreboard("eng.1", dates="20250525", return_parsed=False)
ids = [e["id"] for e in day["events"]]
soccer_game_story([espn_soccer_summary("eng.1", event_id=i, return_parsed=False) for i in ids])
```
