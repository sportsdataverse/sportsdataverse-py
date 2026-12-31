---
title: "College baseball — additional Python functions — stats.ncaa.org"
sidebar_label: "stats.ncaa.org"
sidebar_position: 2
description: "College baseball — additional Python functions — stats.ncaa.org — function reference in sdv-py, the SportsDataverse Python package."
---
# College baseball — additional Python functions — stats.ncaa.org

### college_baseball_re24 {#college_baseball_re24}

`college_baseball_re24(seasons: 'int | list[int] | None' = None, *, state: 'pl.DataFrame | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

`sportsdataverse.baseball.college_run_expectancy.college_baseball_re24` fixed to `league="college_baseball"`.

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
| `outs` | Int64 | Outs at the start of the base-out state (0-2). |
| `run_expectancy` | Float64 | Empirical mean runs scored from this state through the end of the half-inning (RE24). |
| `n` | Int64 | Number of plate appearances observed starting in this base-out state. |

**Example**

```python
from sportsdataverse.baseball.college_baseball.college_baseball_re import college_baseball_state, college_baseball_re24
state = college_baseball_state(raw)
matrix = college_baseball_re24(state=state)
```

### college_baseball_state {#college_baseball_state}

`college_baseball_state(plays: 'dict[str, Any]') -> 'pl.DataFrame'`

`sportsdataverse.baseball.college_run_expectancy.college_baseball_state` fixed to `league="college_baseball"`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `plays` | `dict[str, Any]` |  | Raw payload from `espn_college_baseball_game_plays(event_id, return_parsed=False)`. |

**Returns**

see the core function's Returns table.

| col_name | type | description |
|---|---|---|
| `game_id` | String | ESPN identifier for the game. |
| `inning` | Int64 | Inning in which the play took place, starting at 1. |
| `half` | String | Half of the inning in which the play took place: `top` or `bottom`. |
| `base_state` | String | Bases occupied before the play, as three characters for first, second and third, with an underscore for an empty base (such as `1_3`). |
| `outs` | Int64 | Number of outs in the half-inning, paired with `base_state` to give the base-out state for the play. |
| `runs_before` | Int64 | Runs both teams together had scored before the plate appearance. |
| `runs_after` | Int64 | Runs both teams together had scored after the plate appearance. |
| `batting_team_id` | String | ESPN identifier for the team at bat. |
| `play_seq` | Int64 | Sequence number giving the play's place in the play order. |
| `score_diff` | Int64 | Home team's runs minus the away team's before the plate appearance. |

**Example**

```python
from sportsdataverse.baseball.college_baseball.college_baseball_re import college_baseball_state
state = college_baseball_state(raw)
```

### college_baseball_wpa {#college_baseball_wpa}

`college_baseball_wpa(seasons: 'int | list[int] | None' = None, *, state: 'pl.DataFrame | None' = None, results: 'pl.DataFrame | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

`sportsdataverse.baseball.college_run_expectancy.college_baseball_wpa` fixed to `league="college_baseball"`.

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
| `game_id` | String | ESPN event id for the game (join key to the schedule). |
| `play_seq` | Int64 | Game-global sequential plate-appearance order. |
| `re_before` | Float64 | RE24 of the base-out state before the PA. |
| `re_after` | Float64 | RE24 of the base-out state after the PA. |
| `run_value` | Float64 | re_after minus re_before, plus runs scored on the play. |
| `wpa` | Float64 | Change in the home team's win expectancy caused by this PA, on the PA's own row; the last PA is measured against the final result. |

**Example**

```python
from sportsdataverse.baseball.college_baseball.college_baseball_re import college_baseball_wpa
wpa = college_baseball_wpa(state=state, results=results)
```
