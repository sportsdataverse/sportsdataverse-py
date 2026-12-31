---
title: "PWHL — additional Python functions — Models and calculators"
sidebar_label: "Models and calculators"
sidebar_position: 5
description: "PWHL — additional Python functions — Models and calculators — function reference in sdv-py, the SportsDataverse Python package."
---
# PWHL — additional Python functions — Models and calculators

### LeagueConstants {#LeagueConstants}

`LeagueConstants(hfa: 'float', margin_sd: 'float', avg_xgf: 'float', avg_total_goals: 'float', total_scale: 'float', shrink_k: 'float', prop_kappa: 'dict', pos_priors: 'dict', prop_team_volume_slope: 'float', in_game_wp_artifact: 'str', min_season: 'int', reg_draw_inflation: 'float', avg_shots_against: 'float', league_shots_k: 'float', shots_hfa: 'float', starter_shot_share: 'float', save_pct_prior: 'float', save_pct_kappa: 'float', shots_nb_size: 'float') -> None`

Fitted, league-specific constants for the NHL/PWHL prediction spine.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `hfa` | `float` |  | home-ice edge on `exp_margin`'s own (shrunk-rating) scale. NHL: fitted jointly with `margin_sd`, so smaller than the real-goal home edge. PWHL: a seeded placeholder. |
| `margin_sd` | `float` |  | standard deviation of the final goal margin (deliberately WIDE for hockey). |
| `avg_xgf` | `float` |  | league mean even-strength xG-for, per game. |
| `avg_total_goals` | `float` |  | league mean settled total goals per game (a shootout counts one goal), the level of every predicted total. |
| `total_scale` | `float` |  | multiplier converting rating differential to total-goals deviation. |
| `shrink_k` | `float` |  | games-played prior strength for rating shrinkage. |
| `prop_kappa` | `dict` |  | empirical-Bayes shrinkage strength per player-prop stat family. |
| `pos_priors` | `dict` |  | per-position (F/D) per-stat-family prior rates. |
| `prop_team_volume_slope` | `float` |  | game-script tilt on a player-prop projection (favored team -> fewer late shots-for). SEEDED PLACEHOLDER (~0.04), not yet fitted -- a future prop-fit task should estimate it from the realized shots-vs-exp_margin slope, mirroring how fit_props.py fits prop_kappa/pos_priors. |
| `in_game_wp_artifact` | `str` |  | filename of the bundled in-game win-probability model under `sportsdataverse/nhl/models/`. |
| `min_season` | `int` |  | earliest season this league's prediction spine supports. |
| `reg_draw_inflation` | `float` |  | multiplier minus one on every tied cell of the regulation score grid (`~sportsdataverse.nhl.nhl_market.regulation_goal_means`). Independent Poissons under-predict 60-minute ties. |
| `avg_shots_against` | `float` |  | seed for the league's in-season shots-on-goal per team-game, before any game of the season is played (`~sportsdataverse.nhl.nhl_player_props.nhl_goalie_saves`). |
| `league_shots_k` | `float` |  | team-games of weight on `avg_shots_against` in the in-season league mean. SEEDED (two games a team), not fitted. |
| `shots_hfa` | `float` |  | how many more shots on goal the home team takes than the away team. |
| `starter_shot_share` | `float` |  | the starting goalie's share of his team's expected shots against (he is sometimes relieved). |
| `save_pct_prior` | `float` |  | league save percentage a goalie's own record is shrunk toward. |
| `save_pct_kappa` | `float` |  | shots of weight on `save_pct_prior` in a goalie's shrunk save percentage. |
| `shots_nb_size` | `float` |  | negative-binomial size of a starter's shots against; his saves then follow a negative binomial with the same size (binomial thinning). |

### as_of_ratings_split {#as_of_ratings_split}

`as_of_ratings_split(df: 'pl.DataFrame', cutoff_date: '_dt.date', *, date_col: 'str' = 'date') -> 'pl.DataFrame'`

Filter a frame to rows strictly before `cutoff_date` (the leakage boundary).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `df` | `DataFrame` |  | a polars DataFrame with a date column. |
| `cutoff_date` | `date` |  | the game date being predicted; only strictly-earlier rows are kept. |
| `date_col` | `str` | `'date'` | name of the date column (default `"date"`). |

**Returns**

The subset of `df` with `df[date_col] < cutoff_date`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `season` | Int64 | Season year (echoed from arg). |
| `date` | Date | Game date (ISO 8601 datetime string). |
| `team` | String | Team name. |
| `opp_team` | String | Name of the opposing team in the game. |
| `is_home` | Boolean | Home-team flag. |
| `neutral_site` | Boolean | Whether the game is at a neutral site. |
| `xgf` | Float64 | Expected goals for `team` in the game. |
| `xga` | Float64 | Expected goals against `team` in the game. |
| `gf` | Int64 | Goals `team` scored in the game. |
| `ga` | Int64 | Goals against (goalies). |

**Example**

```python
import datetime as dt
import polars as pl
from sportsdataverse.nhl.nhl_prediction_constants import as_of_ratings_split
df = pl.DataFrame({"date": [dt.date(2023, 1, 1), dt.date(2023, 1, 2)]})
as_of_ratings_split(df, dt.date(2023, 1, 2))
```

### brier_score {#brier_score}

`brier_score(y_true: 'np.ndarray', p_pred: 'np.ndarray') -> 'float'`

Mean squared error between predicted probabilities and binary outcomes.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `y_true` | `ndarray` |  | Array of binary outcomes (0/1). |
| `p_pred` | `ndarray` |  | Array of predicted probabilities in [0, 1]. |

**Returns**

The Brier score (0.0 is a perfect forecast).

**Example**

```python
import numpy as np
from sportsdataverse._common.metrics import brier_score
brier_score(np.array([1, 0]), np.array([0.9, 0.1]))
```

### calibration_table {#calibration_table}

`calibration_table(y_true: 'np.ndarray', p_pred: 'np.ndarray', n_bins: 'int' = 10) -> 'pl.DataFrame'`

Bucket predicted probabilities into bins and compare to actual outcome rates.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `y_true` | `ndarray` |  | Array of binary outcomes (0/1). |
| `p_pred` | `ndarray` |  | Array of predicted probabilities in [0, 1]. |
| `n_bins` | `int` | `10` | Number of equal-width probability bins. |

**Returns**

A `polars.DataFrame` with columns `bin_mid`, `mean_pred`, `mean_actual`, `n` (one row per non-empty bin).

| col_name | type | description |
|---|---|---|
| `bin_mid` | Float64 | Midpoint of the equal-width predicted-probability bin (0.05, 0.15, ... with the default 10 bins). |
| `mean_pred` | Float64 | Mean predicted probability of the rows in the bin. |
| `mean_actual` | Float64 | Observed outcome rate of the rows in the bin; a calibrated model has it close to mean_pred. |
| `n` | Int64 | Rows in the bin. Empty bins emit no row. |

**Example**

```python
import numpy as np
from sportsdataverse._common.metrics import calibration_table
calibration_table(np.array([1, 0, 1, 0]), np.array([0.9, 0.1, 0.8, 0.2]))
```

### log_loss_score {#log_loss_score}

`log_loss_score(y_true: 'np.ndarray', p_pred: 'np.ndarray', eps: 'float' = 1e-15) -> 'float'`

Binary cross-entropy loss between predicted probabilities and outcomes.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `y_true` | `ndarray` |  | Array of binary outcomes (0/1). |
| `p_pred` | `ndarray` |  | Array of predicted probabilities in [0, 1]. |
| `eps` | `float` | `1e-15` | Clipping bound to avoid `log(0)`. |

**Returns**

The mean log loss.

**Example**

```python
import numpy as np
from sportsdataverse._common.metrics import log_loss_score
log_loss_score(np.array([1, 0]), np.array([0.9, 0.1]))
```

### mae {#mae}

`mae(a: 'np.ndarray', b: 'np.ndarray') -> 'float'`

Mean absolute error between two arrays.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `a` | `ndarray` |  | First array of values. |
| `b` | `ndarray` |  | Second array of values (same length as `a`). |

**Returns**

The mean absolute error.

**Example**

```python
import numpy as np
from sportsdataverse._common.metrics import mae
mae(np.array([1.0, 2.0]), np.array([1.5, 2.5]))
```

### pwhl_team_ratings {#pwhl_team_ratings}

`pwhl_team_ratings(seasons: 'Any', *, league: 'Any' = None, **kwargs: 'Any') -> 'Any'`

PWHL opponent-adjusted, shrunk even-strength xG team ratings.

Delegates to `sportsdataverse.pwhl.pwhl_xg_proxy.pwhl_ratings_from_proxy`,
which loads PWHL pbp, schedules and game info only.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `Any` |  | an int or iterable of PWHL season end-years (`>= 2024`). |
| `league` | `Any` | `None` | deprecated and ignored (the ratings are always PWHL); passing it warns. Removed in 0.4.0. |

**Returns**

One row per (season, team), the `sportsdataverse.nhl.nhl_team_ratings.nhl_team_ratings` schema (`season`, `team`, `adj_xgf`, `adj_xga`, `adj_xg_net`, `adj_gf`, `adj_ga`, `games`, `off_rank`, `def_rank`, `net_rank`, `net_z`).

**Raises**

| Exception | Description |
|---|---|
| `DeprecationWarning` | As a warning, when `league` is passed. |

**Example**

```python
from sportsdataverse.pwhl.pwhl_team_ratings import pwhl_team_ratings
ratings = pwhl_team_ratings(2025)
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
