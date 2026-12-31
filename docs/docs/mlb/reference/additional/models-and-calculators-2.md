---
title: "MLB — additional Python functions — Models and calculators: pbp_base–spearman_corr"
sidebar_label: "Models and calculators: pbp_base–spearman_corr"
sidebar_position: 13
description: "MLB — additional Python functions — Models and calculators: pbp_base–spearman_corr — function reference in sdv-py, the SportsDataverse Python package."
---
# MLB — additional Python functions — Models and calculators: pbp_base–spearman_corr

### pbp_base_out_states {#pbp_base_out_states}

`pbp_base_out_states(pbp: 'pl.DataFrame') -> 'pl.DataFrame'`

Reconstruct pre-play base-out state from statsapi play-by-play.

Within each `(game_id, inning, half)` half-inning, ordered by the
game-global `at_bat_index`: `base_state`/`outs_start` before PA
*i* are the post-occupancy / out-count of PA *i-1* (empty/0 at the
half's first PA -- occupancy and outs both reset at every half-inning
boundary), except that an extra half-inning's automatic runner starts on
2nd (`"_2_"`; see `_pre_on_second`). `runs_on_play` is the score delta since the
*previous PA in the game* (`over("game_id")`, **not** reset per
half-inning -- the score itself carries across the half-inning
boundary even though outs/bases do not).  `runs_rest_of_inning` is
the suffix-sum of `runs_on_play` within the half. A PA repeated under
the same `(game_id, about_at_bat_index)` (a game collected twice)
counts once.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | Parsed `mlb_play_by_play` frame (optionally concatenated across games), carrying `game_id`, `about_inning`, `about_half_inning`, `about_at_bat_index`, `count_outs`, `result_home_score`, `result_away_score`, `matchup_post_on_{first,second,third}_id`; optionally `matchup_batter_id` and `runners` (extra-inning runner). |

**Returns**

one row per plate appearance. | Column | Type | Description | |---|---|---| | game_id | Utf8 | Game identifier | | inning | Int64 | Inning number | | half | Utf8 | `"top"` or `"bottom"` | | at_bat_index | Int64 | Game-global sequential PA index | | base_state | Utf8 | 3-char occupancy before the PA (`"1_3"` etc.) | | outs_start | Int64 | Outs before the PA (0-2) | | runs_on_play | Int64 | Runs scored on this PA | | runs_rest_of_inning | Int64 | Runs scored from this PA through the half's end | | score_diff | Int64 | home - away score at the start of the PA |

No returns table is published for this function: no capture: its play-by-play input comes from statsapi.mlb.com, which answers HTTP 406 to the datacenter IP the docs are built on, and load_mlb_pbp lacks its game_id / about_* columns.

**Example**

```python
from sportsdataverse.mlb.mlb_run_expectancy import pbp_base_out_states
states = pbp_base_out_states(pbp)
```

### pearson_corr {#pearson_corr}

`pearson_corr(a: 'np.ndarray', b: 'np.ndarray') -> 'float'`

Pearson correlation coefficient between two 1-D arrays.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `a` | `ndarray` |  | First sample array. |
| `b` | `ndarray` |  | Second sample array, same length as `a`. |

**Returns**

Pearson's r. `nan` if either input has zero variance.

**Example**

```python
from sportsdataverse.mlb.mlb_run_values import pearson_corr
r = pearson_corr(mine["framing_runs"].to_numpy(), sav["runs_extra_strikes"].to_numpy())
```

### prop_over_prob {#prop_over_prob}

`prop_over_prob(line: 'float', expected: 'float') -> 'float'`

P(realized count > line) under a Poisson(expected) model.

`1 - poisson.cdf(floor(line), expected)`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `line` | `float` |  | The prop betting line (e.g. 8.5 runs). |
| `expected` | `float` |  | The Poisson mean (expected runs/strikeouts/etc.). |

**Returns**

P(over), in `[0, 1]`.

**Example**

```python
from sportsdataverse.mlb.mlb_prop_projection import prop_over_prob
prop_over_prob(3.5, 4.5)
```

### run_value {#run_value}

`run_value(before_state: 'str', before_outs: 'int', after_state: 'str', after_outs: 'int', runs_on_play: 'int', matrix: 'pl.DataFrame') -> 'float'`

Run value of a single event: `re[after] - re[before] + runs_on_play`.

The **exported denominator** the sibling Statcast spines (T6.1
pitching, T6.2 hitting, T6.3 fielding/baserunning) call to score
individual plays against this spine's RE24 matrix.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `before_state` | `str` |  | 3-char base occupancy before the event. |
| `before_outs` | `int` |  | Outs before the event (0-2); `>= 3` treated as 0 RE. |
| `after_state` | `str` |  | 3-char base occupancy after the event. |
| `after_outs` | `int` |  | Outs after the event; `>= 3` (inning over) treated as 0 RE. |
| `runs_on_play` | `int` |  | Runs scored on the event. |
| `matrix` | `DataFrame` |  | An `mlb_run_expectancy_matrix` or `mlb_markov_run_expectancy` output (or any frame with matching `base_state`/`outs`/`re` columns). |

**Returns**

the run value of the event; NaN when either state has no `re` in the matrix, whether its row is missing (the empirical matrix emits only observed states) or null (the Markov fit never reached it). An unseen state is never scored as 0; only a state with 3 outs is.

**Example**

```python
from sportsdataverse.mlb.mlb_run_expectancy import run_value, mlb_run_expectancy_matrix
matrix = mlb_run_expectancy_matrix(pbp=pbp)
rv = run_value("___", 0, "1__", 0, 0, matrix)
```

### spearman_corr {#spearman_corr}

`spearman_corr(a: 'np.ndarray', b: 'np.ndarray') -> 'float'`

Spearman rank correlation between two arrays.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `a` | `ndarray` |  | First array of values. |
| `b` | `ndarray` |  | Second array of values (same length as `a`). |

**Returns**

The Spearman rank correlation coefficient.

**Example**

```python
import numpy as np
from sportsdataverse._common.metrics import spearman_corr
spearman_corr(np.array([1, 2, 3]), np.array([3, 1, 2]))
```
