---
title: "NHL — additional Python functions — Models and calculators: spearman_corr–weighted_ridge"
sidebar_label: "Models and calculators: spearman_corr–weighted_ridge"
sidebar_position: 10
description: "NHL — additional Python functions — Models and calculators: spearman_corr–weighted_ridge — function reference in sdv-py, the SportsDataverse Python package."
---
# NHL — additional Python functions — Models and calculators: spearman_corr–weighted_ridge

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

### team_fullname_to_abbr {#team_fullname_to_abbr}

`team_fullname_to_abbr(name: 'str') -> 'str | None'`

Map an NHL full team display name to its abbreviation, or `None` if unknown.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `name` | `str` |  | a full team display name as it appears in `load_nhl_shifts`'s `event_team` column (e.g. `"Buffalo Sabres"`). |

**Returns**

The team abbreviation matching `load_nhl_pbp_full`'s `event_team_abbr` / `home_abbr` / `away_abbr` convention, or `None` for an unmapped name.

**Example**

```python
from sportsdataverse.nhl.nhl_player_impact_constants import team_fullname_to_abbr
team_fullname_to_abbr("Buffalo Sabres")  # "BUF"
```

### team_game_xg_rates {#team_game_xg_rates}

`team_game_xg_rates(pbp: 'pl.DataFrame', schedule: 'pl.DataFrame', *, even_strength_only: 'bool' = True) -> 'pl.DataFrame'`

Per-(game, team) even-strength xG-for/against + realized goals.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | a play-by-play frame shaped like `load_nhl_pbp_full`/`load_nhl_pbp_lite` (needs `game_id`, `event_team_abbr`, `home_abbr`, `away_abbr`, `home_skaters`, `away_skaters`, `home_goalie_in`, `away_goalie_in`, `xg`). |
| `schedule` | `DataFrame` |  | a schedule frame with `game_id`, `season`, `date`, `home_abbr`, `away_abbr`, `neutral_site` (`home_goals`/`away_goals` are accepted but ignored -- realized `gf`/`ga` are derived from the pbp's own GOAL events, never from schedule scores; see the module note on the `load_nhl_schedule(s)` placeholder-score bug for seasons <= 2023). |
| `even_strength_only` | `bool` | `True` | restrict to `home_skaters == away_skaters == 5` with both goalies in net (filters out PP/PK/empty-net distortion). |

**Returns**

A polars DataFrame, one row per (game_id, team), both home and away. |col_name |type | |:------------|:------| |game_id |String | |season |Int64 | |date |Date | |team |String | |opp_team |String | |is_home |Boolean| |neutral_site |Boolean| |xgf |Float64| |xga |Float64| |gf |Int64 | |ga |Int64 |

No returns table is published for this function: no capture: it needs a schedule with date / home_abbr / away_abbr / neutral_site, and no loader returns one (load_nhl_schedules carries game_date / home_team_abbr).

**Example**

```python
from sportsdataverse.nhl.nhl_team_ratings import team_game_xg_rates
from sportsdataverse.nhl import load_nhl_pbp_full, load_nhl_schedules

pbp = load_nhl_pbp_full([2023])
sched = load_nhl_schedules([2023])
rates = team_game_xg_rates(pbp, sched)
print(rates.filter(pl.col("team") == "TOR").head())
```

### weighted_ridge {#weighted_ridge}

`weighted_ridge(X: 'Any', y: 'np.ndarray', w: 'np.ndarray', lam: 'float') -> 'np.ndarray'`

Solve the weighted ridge normal equations `(X'WX + lam*I)^-1 X'Wy`.

Dense path (`numpy.linalg.solve`) for small/dense `X`; a direct sparse solve
(`scipy.sparse.linalg.spsolve`) for `scipy.sparse` `X` (the skater-RAPM design
matrix, ~thousands of columns). Both are exact to rounding, so another implementation
(fastRhockey's R port) can match the coefficients.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `X` | `Any` |  | design matrix, dense `numpy.ndarray` or any `scipy.sparse` matrix. |
| `y` | `ndarray` |  | response vector. |
| `w` | `ndarray` |  | nonnegative observation weights (e.g. stint duration in seconds). |
| `lam` | `float` |  | ridge penalty; with `lam > 0` and `w >= 0` the system is positive definite. |

**Returns**

the coefficients, length `X.shape[1]`.

**Raises**

| Exception | Description |
|---|---|
| `numpy.linalg.LinAlgError` | The system is singular (for example `lam=0` with a rank-deficient `X`), on both paths; on the sparse path also when `y` or `w` holds a non-finite value. |

**Example**

```python
import numpy as np
from sportsdataverse.nhl.nhl_player_impact_constants import weighted_ridge
X = np.array([[1.0, 0.0], [0.0, 1.0], [1.0, 1.0]])
y = np.array([2.0, -1.0, 1.0])
beta = weighted_ridge(X, y, np.ones(3), lam=1e-6)
```
