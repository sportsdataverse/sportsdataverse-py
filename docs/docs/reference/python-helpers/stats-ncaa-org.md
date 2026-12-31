---
title: "Package — additional Python functions — stats.ncaa.org"
sidebar_label: "stats.ncaa.org"
sidebar_position: 10
description: "Package — additional Python functions — stats.ncaa.org — function reference in sdv-py, the SportsDataverse Python package."
---
# Package — additional Python functions — stats.ncaa.org

### college_softball_re24 {#college_softball_re24}

`college_softball_re24(seasons: 'int | list[int] | None' = None, *, state: 'pl.DataFrame | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

`sportsdataverse.baseball.college_run_expectancy.college_baseball_re24` fixed to `league="college_softball"`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int] \| None` | `None` | See the core function. |
| `state` | `DataFrame \| None` | `None` | See the core function. |
| `return_as_pandas` | `bool` | `False` | Return `pandas.DataFrame` instead of polars. |

**Returns**

see the core function's Returns table.

| col_name | type | description |
|---|---|---|
| `base_state` | String | 3-char base occupancy code ("_" = empty, "1"/"2"/"3" = occupied), e.g. "1_3" for runners on first and third. |
| `outs` | Int64 | Number of outs in the half-inning at the start of the plate appearance, which together with `base_state` defines the base-out state. |
| `run_expectancy` | Float64 | Empirical mean runs scored from this state through the end of the half-inning (RE24), fit on plate appearances outside the bottom of the 7th inning and later. |
| `n` | Int64 | Number of plate appearances observed starting in this base-out state, excluding the bottom of the 7th inning and later. |

**Example**

```python
from sportsdataverse.baseball.college_softball.college_softball_re import college_softball_state, college_softball_re24
state = college_softball_state(raw)
matrix = college_softball_re24(state=state)
```

### college_softball_state {#college_softball_state}

`college_softball_state(plays: 'dict[str, Any]') -> 'pl.DataFrame'`

`sportsdataverse.baseball.college_run_expectancy.college_baseball_state` fixed to `league="college_softball"`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `plays` | `dict[str, Any]` |  | Raw payload from `espn_college_softball_game_plays(event_id, return_parsed=False)`. |

**Returns**

see the core function's Returns table.

| col_name | type | description |
|---|---|---|
| `game_id` | String | ESPN event id of the college softball game. |
| `inning` | Int64 | Inning in which the play took place, starting at 1. |
| `half` | String | Half of the inning in which the play took place, top or bottom. |
| `base_state` | String | Which bases are occupied by runners, paired with `outs` to look up run expectancy. |
| `outs` | Int64 | Number of outs in the half-inning, paired with `base_state` to look up run expectancy. |
| `runs_before` | Int64 | Runs both teams together had scored before the plate appearance. |
| `runs_after` | Int64 | Runs both teams together had scored after the plate appearance. |
| `batting_team_id` | String | ESPN team id of the team at bat. |
| `play_seq` | Int64 | Sequence number that places the play in order. |
| `score_diff` | Int64 | Home team's runs minus the away team's before the plate appearance. |

**Example**

```python
from sportsdataverse.baseball.college_softball.college_softball_re import college_softball_state
state = college_softball_state(raw)
```

### college_softball_wpa {#college_softball_wpa}

`college_softball_wpa(seasons: 'int | list[int] | None' = None, *, state: 'pl.DataFrame | None' = None, results: 'pl.DataFrame | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

`sportsdataverse.baseball.college_run_expectancy.college_baseball_wpa` fixed to `league="college_softball"`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int] \| None` | `None` | See the core function. |
| `state` | `DataFrame \| None` | `None` | See the core function. |
| `results` | `DataFrame \| None` | `None` | See the core function. |
| `return_as_pandas` | `bool` | `False` | Return `pandas.DataFrame` instead of polars. |

**Returns**

see the core function's Returns table.

| col_name | type | description |
|---|---|---|
| `game_id` | String | ESPN id of the game in which the plate appearance took place. |
| `play_seq` | Int64 | 0-based game-global plate-appearance order (sorted by ESPN atBatId); joins back to college_softball_state. |
| `re_before` | Float64 | RE24 of the base-out state before the PA, looked up in the matrix fit on the same state frame; 0.0 when that state is absent from the matrix. |
| `re_after` | Float64 | RE24 of the base-out state after the PA (the next PA's before-state in the same half-inning); 0.0 for the last PA of a half-inning. |
| `run_value` | Float64 | re_after minus re_before, plus runs scored on the play (change in the combined cumulative score). |
| `wpa` | Float64 | Win probability added, the change in win probability credited to the plate appearance. |

**Example**

```python
from sportsdataverse.baseball.college_softball.college_softball_re import college_softball_wpa
wpa = college_softball_wpa(state=state, results=results)
```
