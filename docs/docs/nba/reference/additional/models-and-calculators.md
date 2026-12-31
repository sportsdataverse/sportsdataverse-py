---
title: "NBA — additional Python functions — Models and calculators: AdjRapmModel–decay_weights"
sidebar_label: "Models and calculators: AdjRapmModel–decay_weights"
sidebar_position: 15
description: "NBA — additional Python functions — Models and calculators: AdjRapmModel–decay_weights — function reference in sdv-py, the SportsDataverse Python package."
---
# NBA — additional Python functions — Models and calculators: AdjRapmModel–decay_weights

### AdjRapmModel {#AdjRapmModel}

`AdjRapmModel(prior: 'dict[int, tuple[float, float]]', alphas: 'np.ndarray' = <factory>, n_samples: 'int' = 200, seed: 'int' = 0) -> None`

Prior-informed RAPM: ridge toward a per-player box prior with an RTO posterior.

Implements the `~sportsdataverse.nba.nba_model_validation.PriorModel`
protocol so the validation harness routes through `fit_with_prior` and the
resulting `~sportsdataverse.nba.nba_model_validation.FitResult` carries
a posterior — enabling Oracle ④ (interval calibration).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `prior` | `dict[int, tuple[float, float]]` |  | Per-player `{player_id: (o_prior, d_prior)}` in per-100 units. |
| `alphas` | `ndarray` | `<factory>` | RidgeCV alpha grid forwarded to `_fit_prior_ridge`. |
| `n_samples` | `int` | `200` | Number of RTO posterior samples. |
| `seed` | `int` | `0` | RNG seed for the RTO sampler. |

**Example**

```python
from sportsdataverse.nba import AdjRapmModel, nba_spm
from sportsdataverse.nba.nba_model_validation import validate_model
prior = AdjRapmModel.from_spm(nba_spm(box_feats, coef))
report = validate_model(prior, season_frames, model_name="adj_rapm")
print(report.calibration.coverage)      # non-None: the prior model has a posterior
```

**Methods**

#### AdjRapmModel.fit_with_prior

`AdjRapmModel.fit_with_prior(X: 'csr_matrix', y: 'np.ndarray', prior_mean: 'np.ndarray') -> 'FitResult'`

Delegate to `_fit_prior_ridge` using this model's hyperparameters.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `X` | `csr_matrix` |  | Sparse design `(n, 2P)` from `~sportsdataverse.nba.nba_rapm.build_rapm_design`. |
| `y` | `ndarray` |  | Possession points `(n,)`. |
| `prior_mean` | `ndarray` |  | Per-possession prior mean `(2P,)` built by the harness. |

**Returns**

`~sportsdataverse.nba.nba_model_validation.FitResult` with posterior of shape `(n_samples, 2P)`.

#### AdjRapmModel.from_bpm

`AdjRapmModel.from_bpm(bpm: 'pl.DataFrame', **kw: 'Any') -> 'AdjRapmModel'`

Construct from a BPM output frame (`obpm` / `dbpm` columns).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `bpm` | `DataFrame` |  | Frame with `player_id`, `obpm`, `dbpm` columns (per-100 units). |

**Returns**

`AdjRapmModel` whose `prior` maps each player_id to `(obpm, dbpm)`.

#### AdjRapmModel.from_spm

`AdjRapmModel.from_spm(spm: 'pl.DataFrame', **kw: 'Any') -> 'AdjRapmModel'`

Construct from an SPM output frame (`ospm` / `dspm` columns).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `spm` | `DataFrame` |  | Frame with `player_id`, `ospm`, `dspm` columns (per-100 units). |

**Returns**

`AdjRapmModel` whose `prior` maps each player_id to `(ospm, dspm)`.

### AgingCurve {#AgingCurve}

`AgingCurve(delta_by_age: 'dict[int, float]' = <factory>) -> None`

Empirical aging deltas: `delta_by_age[a]` = expected rating change aging a -> a+1.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `delta_by_age` | `dict[int, float]` | `<factory>` |  |

**Methods**

#### AgingCurve.delta

`AgingCurve.delta(age: 'float') -> 'float'`

Aging drift for a player of (rounded) `age`; 0.0 outside the fitted range.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `age` | `float` |  |  |

### BoxPriorModel {#BoxPriorModel}

`BoxPriorModel(feature_names: 'list[str]', o_coef: 'np.ndarray', o_intercept: 'np.ndarray', d_coef: 'np.ndarray', d_intercept: 'np.ndarray', season: 'int', train_seasons: 'list[int]') -> None`

A cross-fitted box prior: one offense and one defense linear rule per player fold.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `feature_names` | `list[str]` |  | Ordered feature columns (`BOX_PRIOR_FEATURES`). |
| `o_coef` | `ndarray` |  | `(folds, F)` offense coefficients on the raw features. |
| `o_intercept` | `ndarray` |  | `(folds,)`. |
| `d_coef` | `ndarray` |  | `(folds, F)` defense coefficients (`d` positive = good defense). |
| `d_intercept` | `ndarray` |  | `(folds,)`. |
| `season` | `int` |  | The season the prior is for. |
| `train_seasons` | `list[int]` |  | The seasons it learned from. |

### CombineInputs {#CombineInputs}

`CombineInputs(games: 'pl.DataFrame', bio: 'pl.DataFrame', *, decay: 'Mapping[str, StatMemory]' = {'pts': StatMemory(form='decay', pad=74.55, half_life=125.4, drift=0.0, season=0.9761, team=0.6071), 'fga': StatMemory(form='decay', pad=45.96, half_life=98.61, drift=0.0, season=0.9995, team=0.4513), 'fg3a': StatMemory(form='decay', pad=14.83, half_life=89.51, drift=0.0, season=0.9993, team=0.5327), 'fta': StatMemory(form='decay', pad=143.6, half_life=145.5, drift=0.0, season=0.9963, team=0.9055), 'ast': StatMemory(form='decay', pad=32.63, half_life=138.7, drift=0.0, season=0.9942, team=0.5425), 'oreb': StatMemory(form='decay', pad=73.83, half_life=237.9, drift=0.0, season=0.9563, team=0.9999), 'tov': StatMemory(form='decay', pad=264.0, half_life=254.7, drift=0.0, season=0.8586, team=0.7933), 'dreb': StatMemory(form='decay', pad=80.93, half_life=558.0, drift=0.0, season=0.4282, team=0.9885), 'stl': StatMemory(form='decay', pad=511.0, half_life=996.9, drift=0.0, season=0.7607, team=0.9442), 'blk': StatMemory(form='decay', pad=103.1, half_life=200.1, drift=0.0, season=0.9998, team=1.0), 'pf': StatMemory(form='decay', pad=105.2, half_life=165.6, drift=0.0, season=0.9781, team=0.8423), 'fg3_pct': StatMemory(form='decay', pad=111.2, half_life=1578.0, drift=0.0, season=0.9896, team=0.9994), 'mpg': StatMemory(form='decay', pad=0.5428, half_life=58.68, drift=0.0, season=0.9999, team=0.1313)}, kalman: 'Mapping[str, StatMemory]' = {'pts': StatMemory(form='kalman', pad=202.5, half_life=365.0, drift=3.832e-06, season=7.809e-07, team=0.0008935), 'fga': StatMemory(form='kalman', pad=120.8, half_life=365.0, drift=7.536e-06, season=3.676e-08, team=0.002225), 'fg3a': StatMemory(form='kalman', pad=31.79, half_life=365.0, drift=1.198e-05, season=6.072e-08, team=0.002317), 'fta': StatMemory(form='kalman', pad=368.0, half_life=365.0, drift=2.482e-06, season=1.794e-07, team=0.0002564), 'ast': StatMemory(form='kalman', pad=45.99, half_life=365.0, drift=3.241e-06, season=5.846e-07, team=0.001299), 'oreb': StatMemory(form='kalman', pad=97.47, half_life=365.0, drift=1.446e-06, season=2.769e-06, team=2.526e-07), 'tov': StatMemory(form='kalman', pad=497.1, half_life=365.0, drift=5.819e-07, season=0.0001362, team=0.0001758), 'dreb': StatMemory(form='kalman', pad=130.6, half_life=365.0, drift=1.359e-06, season=0.0002002, team=7.587e-05), 'stl': StatMemory(form='kalman', pad=724.8, half_life=365.0, drift=1.305e-07, season=5.066e-05, team=2.23e-05), 'blk': StatMemory(form='kalman', pad=134.4, half_life=365.0, drift=1.821e-06, season=3.723e-06, team=1.711e-06), 'pf': StatMemory(form='kalman', pad=189.4, half_life=365.0, drift=2.675e-06, season=1.799e-08, team=0.0004825), 'fg3_pct': StatMemory(form='kalman', pad=138.2, half_life=365.0, drift=5.502e-07, season=8.618e-05, team=1.938e-07), 'mpg': StatMemory(form='kalman', pad=0.8781, half_life=365.0, drift=0.002268, season=3.022e-06, team=0.2888)}) -> 'None'`

Everything a combiner reads, computed once per games table.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `games` | `DataFrame` |  | `~sportsdataverse.nba.nba_stat_memory.player_stat_games` output (sorted by player, then date). |
| `bio` | `DataFrame` |  | One row per player and season with `player_id`, `season`, `age` and `height_in`. A player who is absent gets the average player's age and height. |
| `decay` | `Mapping[str, StatMemory]` | `{'pts': StatMemory(form='decay', pad=74.55, half_life=125.4, drift=0.0, season=0.9761, team=0.6071), 'fga': StatMemory(form='decay', pad=45.96, half_life=98.61, drift=0.0, season=0.9995, team=0.4513), 'fg3a': StatMemory(form='decay', pad=14.83, half_life=89.51, drift=0.0, season=0.9993, team=0.5327), 'fta': StatMemory(form='decay', pad=143.6, half_life=145.5, drift=0.0, season=0.9963, team=0.9055), 'ast': StatMemory(form='decay', pad=32.63, half_life=138.7, drift=0.0, season=0.9942, team=0.5425), 'oreb': StatMemory(form='decay', pad=73.83, half_life=237.9, drift=0.0, season=0.9563, team=0.9999), 'tov': StatMemory(form='decay', pad=264.0, half_life=254.7, drift=0.0, season=0.8586, team=0.7933), 'dreb': StatMemory(form='decay', pad=80.93, half_life=558.0, drift=0.0, season=0.4282, team=0.9885), 'stl': StatMemory(form='decay', pad=511.0, half_life=996.9, drift=0.0, season=0.7607, team=0.9442), 'blk': StatMemory(form='decay', pad=103.1, half_life=200.1, drift=0.0, season=0.9998, team=1.0), 'pf': StatMemory(form='decay', pad=105.2, half_life=165.6, drift=0.0, season=0.9781, team=0.8423), 'fg3_pct': StatMemory(form='decay', pad=111.2, half_life=1578.0, drift=0.0, season=0.9896, team=0.9994), 'mpg': StatMemory(form='decay', pad=0.5428, half_life=58.68, drift=0.0, season=0.9999, team=0.1313)}` | The decaying average per stat. |
| `kalman` | `Mapping[str, StatMemory]` | `{'pts': StatMemory(form='kalman', pad=202.5, half_life=365.0, drift=3.832e-06, season=7.809e-07, team=0.0008935), 'fga': StatMemory(form='kalman', pad=120.8, half_life=365.0, drift=7.536e-06, season=3.676e-08, team=0.002225), 'fg3a': StatMemory(form='kalman', pad=31.79, half_life=365.0, drift=1.198e-05, season=6.072e-08, team=0.002317), 'fta': StatMemory(form='kalman', pad=368.0, half_life=365.0, drift=2.482e-06, season=1.794e-07, team=0.0002564), 'ast': StatMemory(form='kalman', pad=45.99, half_life=365.0, drift=3.241e-06, season=5.846e-07, team=0.001299), 'oreb': StatMemory(form='kalman', pad=97.47, half_life=365.0, drift=1.446e-06, season=2.769e-06, team=2.526e-07), 'tov': StatMemory(form='kalman', pad=497.1, half_life=365.0, drift=5.819e-07, season=0.0001362, team=0.0001758), 'dreb': StatMemory(form='kalman', pad=130.6, half_life=365.0, drift=1.359e-06, season=0.0002002, team=7.587e-05), 'stl': StatMemory(form='kalman', pad=724.8, half_life=365.0, drift=1.305e-07, season=5.066e-05, team=2.23e-05), 'blk': StatMemory(form='kalman', pad=134.4, half_life=365.0, drift=1.821e-06, season=3.723e-06, team=1.711e-06), 'pf': StatMemory(form='kalman', pad=189.4, half_life=365.0, drift=2.675e-06, season=1.799e-08, team=0.0004825), 'fg3_pct': StatMemory(form='kalman', pad=138.2, half_life=365.0, drift=5.502e-07, season=8.618e-05, team=1.938e-07), 'mpg': StatMemory(form='kalman', pad=0.8781, half_life=365.0, drift=0.002268, season=3.022e-06, team=0.2888)}` | The Kalman filter per stat. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a stat has no memory in either form. |

**Example**

```python
from sportsdataverse.nba.nba_stat_combine import CombineInputs, combined_stat_line, fit_stat_combiner
inputs = CombineInputs(games, bio)
combiner = fit_stat_combiner(inputs, 2013)
line = combined_stat_line(inputs, combiner, dt.date(2013, 1, 15), 2013)
```

**Methods**

#### CombineInputs.features

`CombineInputs.features(rows: 'np.ndarray', day: 'np.ndarray | int', season: 'np.ndarray | int') -> 'dict[str, np.ndarray]'`

Each stat's feature matrix at `day` from `rows`, each player's last game before it.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `rows` | `ndarray` |  | Game rows. |
| `day` | `ndarray \| int` |  | Days since 1970-01-01, one or per row. |
| `season` | `ndarray \| int` |  | The season (end year) of `day`, one or per row. |

**Returns**

`{stat: matrix}`. The first two columns are the decaying average and the Kalman rate.

### CurrentImpactFilter {#CurrentImpactFilter}

`CurrentImpactFilter(params: 'CurrentImpactParams | None' = None) -> 'None'`

The joint Kalman filter of `nba_current_impact`, fed one season and one game at a time.

State, per possession and in the RAPM design's sign: each player's offense deviation, defense
deviation (negative = good defense) and the league level. Within a season the covariance is joint
over the season's players; across seasons each player's mean and variance carry (the cross terms do
not: ponytail, carry the block if a gate ever wants it).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `params` | `CurrentImpactParams \| None` | `None` | The shock and decay SDs. The default is the NBA's: for WNBA games pass `~sportsdataverse.wnba.wnba_current_impact.WNBA_CURRENT_IMPACT_PARAMS`. |

**Methods**

#### CurrentImpactFilter.drift

`CurrentImpactFilter.drift(days: 'float') -> 'None'`

Add `days` of drift variance to every player's deviation (the time decay).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `days` | `float` |  |  |

#### CurrentImpactFilter.end_season

`CurrentImpactFilter.end_season() -> 'None'`

Store each seen player's mean and variance for later seasons.

#### CurrentImpactFilter.ratings

`CurrentImpactFilter.ratings() -> 'dict[int, Rating]'`

Every seen player's `(o, d, o_prior, d_prior, off_poss, def_poss, last_game, w_o, w_d, w, sd_o, sd_d, sd)`.

Ratings and priors per 100 (`d` positive = good defense): the prior in force plus the deviation.
A player carried from an earlier season who is not in this one's matrix gets his carried deviation
plus the prior in force for him (0 when he has none). Possessions count this season's games.
`w_o` / `w_d` / `w` are the prior weights of the offense, defense and net rating (module
docstring): posterior variance over the no-update variance, clipped to [0, 1] against rounding.
`sd_o` / `sd_d` / `sd` are the posterior SDs of the deviations, per 100. A carried player not
in this season's games so far gets the state `start_season` would give him: his last game's
variances plus this season's shock and the drift since it opened, and no offense-defense covariance
(it resets at a season start), so a date's row does not depend on which later dates are requested.

#### CurrentImpactFilter.set_prior

`CurrentImpactFilter.set_prior(prior: 'dict[int, tuple[float, float]]') -> 'None'`

Set the expectation `{pid: (o_prior, d_prior)}` per 100; absent players get 0 (league average).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `prior` | `dict[int, tuple[float, float]]` |  |  |

#### CurrentImpactFilter.start_season

`CurrentImpactFilter.start_season(pids: 'Sequence[int]', noise_var: 'float | None' = None) -> 'None'`

Open a season for `pids`: carried players get `season_sd^2` more variance, the level resets.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pids` | `Sequence[int]` |  |  |
| `noise_var` | `float \| None` | `None` |  |

#### CurrentImpactFilter.symmetrize

`CurrentImpactFilter.symmetrize() -> 'None'`

Average the covariance with its transpose (rounding drift; `run_current_impact` calls it daily).

#### CurrentImpactFilter.update_game

`CurrentImpactFilter.update_game(off: 'np.ndarray', de: 'np.ndarray', points: 'np.ndarray', teams: 'dict[int, int]', day: 'dt.date') -> 'None'`

Update on one game's possessions.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `off` | `ndarray` |  | `(n, 5)` offensive player ids. |
| `de` | `ndarray` |  | `(n, 5)` defensive player ids. |
| `points` | `ndarray` |  | `(n,)` possession points. |
| `teams` | `dict[int, int]` |  | `{pid: team_id}` for every player in the game (for the team-change shock). |
| `day` | `date` |  | The game date. |

### CurrentImpactParams {#CurrentImpactParams}

`CurrentImpactParams(entry_sd: 'float' = 0.983, season_sd: 'float' = 0.417, team_sd: 'float' = 0.026, drift_sd: 'float' = 0.0115, level_sd: 'float' = 0.05, noise_var_fallback: 'float' = 1.3) -> None`

The filter's shock and decay SDs, per 100 possessions (`level_sd` per possession).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `entry_sd` | `float` | `0.983` | SD of a new player's deviation. |
| `season_sd` | `float` | `0.417` | SD added at each new season. |
| `team_sd` | `float` | `0.026` | SD added at a team change. |
| `drift_sd` | `float` | `0.0115` | SD of the daily drift, per square-root day. |
| `level_sd` | `float` | `0.05` | SD of the league level at a season start. |
| `noise_var_fallback` | `float` | `1.3` | A possession's points variance for the input's first season (later seasons use the previous season's). |

### ExternalValidityResult {#ExternalValidityResult}

`ExternalValidityResult(corr: 'float', n_matched: 'int', coverage_pct: 'float', permutation_p95: 'float', join: 'str') -> None`

Concurrent-validity correlation of model ratings against a published oracle metric.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `corr` | `float` |  | Pearson correlation of the model's rating column against the oracle's value column, over matched rows. `nan` when fewer than 3 rows matched. |
| `n_matched` | `int` |  | Number of rows successfully joined (ratings <-> oracle). |
| `coverage_pct` | `float` |  | `100 * n_matched / len(ratings)` -- how much of the model's player population the oracle covers. `0.0` when `ratings` is empty. |
| `permutation_p95` | `float` |  | 95th percentile of `\|corr\|` over `n_permutations` random shuffles of the oracle's matched value column -- a self-computed null-correlation ceiling. The spec deliberately avoids a hardcoded floor constant; compare `corr` against this instead. `nan` when fewer than 3 rows matched. |
| `join` | `str` |  | The join strategy used (`"id"` or `"name"`). |

### ForecastResult {#ForecastResult}

`ForecastResult(forecast_rmse: 'float', forecast_corr: 'float', baseline_rmse: 'float', n_forecasts: 'int') -> None`

Forecast-accuracy metrics: predicted-vs-actual next-season rating over held-out transitions.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `forecast_rmse` | `float` |  |  |
| `forecast_corr` | `float` |  |  |
| `baseline_rmse` | `float` |  |  |
| `n_forecasts` | `int` |  |  |

### LeagueConstants {#LeagueConstants}

`LeagueConstants(hfa: 'float', margin_sd: 'float', avg_pace: 'float', margin_pace: 'float', game_length: 'float', avg_off_rtg: 'float', game_minutes: 'int', pts_sd_a: 'float', pts_sd_b: 'float', count_dispersion: 'float', in_game_wp_artifact: 'str' = 'nba_in_game_wp.json', stat_dispersion: 'Mapping[str, float]' = <factory>, rate_prior_minutes: 'Mapping[str, float]' = <factory>, recent_mixture: 'Mapping[str, float]' = <factory>) -> None`

Per-`league_id` fitted constants for the NBA prediction & market stack.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `hfa` | `float` |  | Home-court advantage in points (fitted on the as-of-date backtest for the league; see `tools/models/nba_prediction/fit_pregame.py`). |
| `margin_sd` | `float` |  | Std. dev. of the game-margin residual (fitted jointly with `hfa`; the Brier-minimizing sigma agrees to within a documented tolerance). |
| `avg_pace` | `float` |  | Mean possessions per team per regulation game, overtime scaled out, in the 2024 season. Totals and player lines use the season's own average (`~sportsdataverse._common.ratings.season_pace`); this stands in when no league's worth of ratings is given. |
| `margin_pace` | `float` |  | What a matchup's `home_pace * away_pace` is divided by in the margin. Above the real average it shrinks the rating gap (the WNBA's 95 to about 85% of it); margin_sd is set with it. |
| `game_length` | `float` |  | Mean minutes played over regulation, overtime included (2015-2024): what takes expected possessions per regulation game to a real game's total. |
| `avg_off_rtg` | `float` |  | League baseline points per 100 possessions. |
| `game_minutes` | `int` |  | Regulation game length in minutes (NBA/G-League 48, WNBA 40) -- structurally different, not a fitted number. |
| `pts_sd_a` | `float` |  | Intercept of the player-prop points SD law `sd = pts_sd_a + pts_sd_b * sqrt(mu)`. |
| `pts_sd_b` | `float` |  | Slope of that law. |
| `count_dispersion` | `float` |  | Player-prop count over-dispersion `var/mean` for reb/ast/fg3m (Negative-Binomial when > 1). |
| `in_game_wp_artifact` | `str` | `'nba_in_game_wp.json'` | Filename of the bundled in-game-WP coefficients under `sportsdataverse/nba/models` (committed in Phase 3). |
| `stat_dispersion` | `Mapping[str, float]` | `<factory>` | `var/mean` per stat for the other prop counts (`stl, blk, tov, fgm, ftm`); a stat missing here has no fitted distribution in that league. |
| `rate_prior_minutes` | `Mapping[str, float]` | `<factory>` | Pseudo-minutes `k` per stat that `~sportsdataverse.nba.nba_player_props.player_rates` shrinks a player's per-minute rate with, toward his minutes-and-role tier's pooled rate; empty means raw rates. |
| `recent_mixture` | `Mapping[str, float]` | `<factory>` | The "recent window is a new rate" mixture of `~sportsdataverse.nba.nba_player_props.nba_player_props`: `games` (the window), `a` / `b` (weight `logistic(a + b * \|dmin\| / sd)`), `sd_floor` / `sd_fallback` (the minutes SD), `pts_sd_a` / `pts_sd_b` (the points SD law of each component); empty means no mixture. |

### MeasureSpec {#MeasureSpec}

`MeasureSpec(measure: 'str', actual: 'str', denom: 'str', out_prefix: 'str', extra_denoms: 'dict[str, tuple[str, str]]' = <factory>) -> None`

Per-model column map for a `leaguedashptstats` measure.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `measure` | `str` |  | `pt_measure_type` sent to `nba_stats_leaguedashptstats`. |
| `actual` | `str` |  | Realized-outcome column (snake_case). |
| `denom` | `str` |  | Opportunity column (snake_case). |
| `out_prefix` | `str` |  | Output-column prefix, e.g. `"reb"` -> `reb_oe`. |
| `extra_denoms` | `dict[str, tuple[str, str]]` | `<factory>` | Difficulty buckets: `label -> (actual_col, denom_col)`. |

### NbaBpmModel {#NbaBpmModel}

`NbaBpmModel(player_logs: 'pl.DataFrame', team_logs: 'pl.DataFrame', positions: 'pl.DataFrame', *, team_adjust: 'bool' = True) -> 'None'`

A `RatingsModel` scoring a fold via faithful BPM 2.0.

Scores a fold via faithful BPM 2.0; position/role are estimated **fold-native**
(recomputed over the fold's games) in v1 — a full-season-position refinement is a
documented follow-up. `fit_ratings` restricts the box rate + team margin to the
fold's games (the leakage guard).

Design note: position/role are recomputed inside `nba_bpm` over the fold in v1 for
simplicity (fold-native); the spec's "position over full season" refinement is a
documented follow-up if faithfulness testing shows fold-position drift matters.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `player_logs` | `DataFrame` |  | Per-player-per-game box lines (same schema as `nba_bpm`). |
| `team_logs` | `DataFrame` |  | Per-team-per-game lines including `plus_minus`. |
| `positions` | `DataFrame` |  | Listed positions (`player_id`, `position_num`) from `nba_player_positions`. |
| `team_adjust` | `bool` | `True` | Apply the team adjustment (`True`) or return raw box-BPM (`False`). |

**Example**

```python
from sportsdataverse.nba import NbaBpmModel
from sportsdataverse.nba.nba_model_validation import validate_model
model = NbaBpmModel(logs["player"], logs["team"], positions)
report = validate_model(model, season_frames, model_name="bpm")
```

**Methods**

#### NbaBpmModel.fit_ratings

`NbaBpmModel.fit_ratings(possessions: 'pl.DataFrame') -> 'RatingsFit'`

Score the fold's players via BPM 2.0, restricted to the fold's game_ids.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `possessions` | `DataFrame` |  | The fold's possession+lineup frame. Only the `game_id` values it contains are used to filter `player_logs` and `team_logs` (the leakage guard). |

**Returns**

`RatingsFit` with `o_ratings` (OBPM) and `d_ratings` (DBPM) keyed by player_id. Returns empty dicts when no box data covers the fold's games.

### NbaSpmModel {#NbaSpmModel}

`NbaSpmModel(coefficients: 'SpmCoefficients', player_logs: 'pl.DataFrame', team_logs: 'pl.DataFrame') -> 'None'`

A `RatingsModel` that scores a fold via fitted SPM coefficients.

Restricts its box aggregation to the fold's `game_id` (the leakage guard),
then applies the (globally pre-fit) SPM coefficients.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `coefficients` | `SpmCoefficients` |  | A `SpmCoefficients` instance from `train_spm`. |
| `player_logs` | `DataFrame` |  | Per-player-per-game box lines used to build fold features. |
| `team_logs` | `DataFrame` |  | Per-team-per-game lines used to estimate per-game possessions. |

**Example**

```python
from sportsdataverse.nba import NbaSpmModel, train_spm
from sportsdataverse.nba.nba_model_validation import validate_model
model = NbaSpmModel(coef, logs["player"], logs["team"])
report = validate_model(model, season_frames, model_name="spm")
```

**Methods**

#### NbaSpmModel.fit_ratings

`NbaSpmModel.fit_ratings(possessions: 'pl.DataFrame') -> 'RatingsFit'`

Aggregate the fold's box (restricted to its game_ids) and apply SPM coeffs.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `possessions` | `DataFrame` |  | The fold's possession+lineup frame. Only the `game_id` values it contains are used to filter `player_logs` and `team_logs` (the leakage guard). |

**Returns**

`RatingsFit` with `o_ratings` and `d_ratings` dicts mapping player_id to per-100 OSPM/DSPM. Returns empty dicts when no box features can be built from the fold's games.

### RemlFit {#RemlFit}

`RemlFit(coef: 'np.ndarray', intercept: 'float', lambda_o: 'float', lambda_d: 'float', sigma2: 'float', prior_weight: 'np.ndarray', reml: 'float', converged: 'bool') -> None`

A prior-informed ridge fit with separate offense / defense penalties.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `coef` | `ndarray` |  | Posterior mean `(2P,)` per possession (offense then defense, as the design). |
| `intercept` | `float` |  | Points per possession at the prior (unpenalized). |
| `lambda_o` | `float` |  | Offense penalty (noise variance over the offense prior variance). |
| `lambda_d` | `float` |  | Defense penalty. |
| `sigma2` | `float` |  | Residual variance per possession. |
| `prior_weight` | `ndarray` |  | `(2P,)` weight of a player's own prior in his posterior mean, the diagonal of `M^-1 diag(lambda)` (1 for a player with no possessions, toward 0 as his possessions swamp the prior). His teammates' and opponents' priors also reach him through the off-diagonal terms. |
| `reml` | `float` |  | The minimized `-2` restricted log likelihood (up to a constant). |
| `converged` | `bool` |  | `False` when the REML search stopped without converging (a warning is raised too); `True` for given penalties. |

### RidgeRapmModel {#RidgeRapmModel}

`RidgeRapmModel(alphas: 'np.ndarray' = array([   100.        ,    268.26957953,    719.685673  ,   1930.69772888,
         5179.47467923,  13894.95494373,  37275.93720315, 100000.        ])) -> 'None'`

Reference model: the merged plain-RAPM RidgeCV fit, adapted to `RapmModel`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `alphas` | `ndarray` | `array([   100.        ,    268.26957953,    719.685673  ,   1930.69772888,
         5179.47467923,  13894.95494373,  37275.93720315, 100000.        ])` | Ridge penalty grid for cross-validation. Defaults to the merged `DEFAULT_RAPM_ALPHAS`. |

**Example**

```python
import polars as pl
from sportsdataverse.nba.nba_rapm import build_rapm_design
from sportsdataverse.nba.nba_model_validation import RidgeRapmModel

rows = {
    "off_player_1": [1, 6], "off_player_2": [2, 7],
    "off_player_3": [3, 8], "off_player_4": [4, 9],
    "off_player_5": [5, 10],
    "def_player_1": [6, 1], "def_player_2": [7, 2],
    "def_player_3": [8, 3], "def_player_4": [9, 4],
    "def_player_5": [10, 5],
    "points": [2, 0],
}
poss = pl.DataFrame(rows)
X, y, pids = build_rapm_design(poss)
fit = RidgeRapmModel().fit(X, y)
print(fit.coef.shape)    # (20,) — 10 players × 2 sides
print(fit.posterior)     # None — point estimator
```

**Methods**

#### RidgeRapmModel.fit

`RidgeRapmModel.fit(X: 'csr_matrix', y: 'np.ndarray') -> 'FitResult'`

Fit RidgeCV and return coefficients + intercept (no posterior).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `X` | `csr_matrix` |  | Sparse design matrix of shape `(n_possessions, 2P)`. |
| `y` | `ndarray` |  | Target points per possession, shape `(n_possessions,)`. |

**Returns**

FitResult with `coef` shape `(2P,)`, scalar `intercept`, and `posterior=None`.

### SeasonGram {#SeasonGram}

`SeasonGram(pids: 'np.ndarray', gram: 'np.ndarray', xty: 'np.ndarray', counts: 'np.ndarray', n: 'int', ysum: 'float') -> None`

One season's RAPM sufficient statistics (the design of `build_rapm_design`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pids` | `ndarray` |  | The season's player ids, in design order. |
| `gram` | `ndarray` |  | `X'X` dense `(2P, 2P)`. |
| `xty` | `ndarray` |  | `X'y` `(2P,)`. |
| `counts` | `ndarray` |  | `X'1` `(2P,)`: offensive then defensive possessions per player. |
| `n` | `int` |  | Possessions. |
| `ysum` | `float` |  | Total points. |

### SpmCoefficients {#SpmCoefficients}

`SpmCoefficients(o_coef: 'np.ndarray', d_coef: 'np.ndarray', o_intercept: 'float', d_intercept: 'float', feature_names: 'list[str]') -> None`

Fitted SPM coefficients (box features -> offense/defense RAPM, per-100).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `o_coef` | `ndarray` |  | Coefficient vector for the offense regression (shape `[n_features]`). |
| `d_coef` | `ndarray` |  | Coefficient vector for the defense regression (shape `[n_features]`). |
| `o_intercept` | `float` |  | Intercept for the offense regression. |
| `d_intercept` | `float` |  | Intercept for the defense regression. |
| `feature_names` | `list[str]` |  | Ordered list of feature column names corresponding to the coefficient vectors. |

### StatCombiner {#StatCombiner}

`StatCombiner(season: 'int', trained_on: 'tuple[int, ...]', models: 'Mapping[str, tuple[float, np.ndarray, Any, Any, Any]]') -> None`

A fitted combiner: one ridge and one set of trees per stat, for one season.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int` |  | The season (end year) it forecasts. It has read nothing of that season or later. |
| `trained_on` | `tuple[int, ...]` |  | The seasons it was fitted on. |
| `models` | `Mapping[str, tuple[float, ndarray, Any, Any, Any]]` |  | Per stat, the forecast's scale, the features' fill values and the fitted scaler, ridge and trees. |

**Methods**

#### StatCombiner.predict

`StatCombiner.predict(features: 'Mapping[str, np.ndarray]', *, trees: 'bool' = True) -> 'dict[str, np.ndarray]'`

The league-relative rate of every row of `CombineInputs.features`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `features` | `Mapping[str, ndarray]` |  | `{stat: matrix}`. |
| `trees` | `bool` | `True` | Add the trees' part. `False` gives the ridge alone. |

**Returns**

`{stat: rates}`.

### StatMemory {#StatMemory}

`StatMemory(form: "Literal['decay', 'kalman']", pad: 'float', half_life: 'float' = 365.0, drift: 'float' = 0.0, season: 'float' = 1.0, team: 'float' = 1.0) -> None`

How one stat is remembered.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `form` | `Literal['decay', 'kalman']` |  | `"decay"` or `"kalman"`. |
| `pad` | `float` |  | Exposure of padding toward the league average. Under `kalman` it is the entry prior's weight. |
| `half_life` | `float` | `365.0` | Days for a game to lose half its weight (`decay`). |
| `drift` | `float` | `0.0` | Variance added per day, in units of one exposure's noise variance (`kalman`). |
| `season` | `float` | `1.0` | At a new season: the share of old weight kept (`decay`, 1 = all) or the variance added (`kalman`, 0 = none). |
| `team` | `float` | `1.0` | The same at a team change. |

### ValidationReport {#ValidationReport}

`ValidationReport(model_name: 'str', n_seasons: 'int', retrodiction: 'RetrodictionResult | None' = None, reliability: 'ReliabilityResult | None' = None, cross_season: 'CrossSeasonResult | None' = None, calibration: 'CalibrationResult | None' = None, external: 'ExternalValidityResult | None' = None, walk_forward: 'WalkForwardResult | None' = None) -> None`

Holds all oracle results for a single model evaluation run.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `model_name` | `str` |  | Human-readable label for the model being evaluated. |
| `n_seasons` | `int` |  | Number of season frames supplied to `validate_model`. |
| `retrodiction` | `RetrodictionResult \| None` | `None` | Result from Oracle 1, or `None` if not selected. |
| `reliability` | `ReliabilityResult \| None` | `None` | Result from Oracle 2, or `None` if not selected. |
| `cross_season` | `CrossSeasonResult \| None` | `None` | Result from Oracle 3, or `None` if not selected. |
| `calibration` | `CalibrationResult \| None` | `None` | Result from Oracle 4, or `None` if not selected or the model is a point estimator. |
| `external` | `ExternalValidityResult \| None` | `None` | Result from Oracle 5 (`external_validity`), or `None` if not selected. |
| `walk_forward` | `WalkForwardResult \| None` | `None` | Result from Oracle 6 (`walk_forward`), or `None` if not selected. |

**Example**

```python
from sportsdataverse.nba.nba_model_validation import (
    RidgeRapmModel, validate_model,
)

# season_frames is a list[pl.DataFrame] of possession stints per season
rep = validate_model(RidgeRapmModel(), season_frames, model_name="plain_rapm")
print(rep.model_name)                        # "plain_rapm"
print(rep.n_seasons)                         # len(season_frames)
print(rep.retrodiction.game_margin_rmse)     # float
print(rep.reliability.spearman_brown)        # float
print(rep.calibration)                       # None — point estimator
```

### WalkForwardResult {#WalkForwardResult}

`WalkForwardResult(game_margin_rmse: 'float', game_margin_corr: 'float', carry_forward_rmse: 'float', random_fold_rmse: 'float', n_checkpoints: 'int', n_test_games: 'int') -> None`

Oracle 6: walk-forward ("predict tomorrow") retrodiction over a season timeline.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_margin_rmse` | `float` |  | RMSE of predicted vs actual per-(game, team) margins, pooled across all checkpoints -- the model refit through each checkpoint date, predicting the following `horizon_days` window. |
| `game_margin_corr` | `float` |  | Pearson correlation of the same pooled predictions. |
| `carry_forward_rmse` | `float` |  | RMSE using the PRIOR checkpoint's fit (no refit) applied to the current window -- isolates whether refitting through each checkpoint actually helps. `nan` when fewer than 2 checkpoints produce a valid window. |
| `random_fold_rmse` | `float` |  | Oracle 1's (`retrodiction`) pooled game-margin RMSE on the same possessions -- the non-time-ordered baseline. |
| `n_checkpoints` | `int` |  | Number of checkpoint dates that produced a non-degenerate (train, test) split. |
| `n_test_games` | `int` |  | Total distinct game_ids evaluated across all checkpoints. |

### adjust_efficiency {#adjust_efficiency}

`adjust_efficiency(game_eff: 'pl.DataFrame', *, league_id: 'str' = '00', max_iter: 'int' = 100, tol: 'float' = 0.0001) -> 'pl.DataFrame'`

Iterative opponent-adjusted rating -> AdjOffRtg / AdjDefRtg / AdjNet per team-season.

Iterative fixed point: initialize `adj_off = raw_off` /
`adj_def = raw_def`, then repeatedly recompute each team's rating from
its games with the opponent's *current* adjusted rating and a
home-court adjustment removed, until the largest change is below `tol`.
Ratings are computed independently per season.

The per-game offensive update is
`off_rtg - (adj_def_opp - avg) - loc_o` where `loc_o` is `+hfa/2` at
home, `-hfa/2` away, `0` neutral (defense is symmetric with the
opposite sign); `avg` is the league baseline off rating and `hfa`
comes from `~sportsdataverse.nba.nba_prediction_constants.get_constants`.

*(T7.2-shared algorithm)* -- identical fixed point to the MBB
`mbb_team_ratings.adjust_efficiency` / CFB ratings cores.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_eff` | `DataFrame` |  | Output of `raw_game_efficiency`. |
| `league_id` | `str` | `'00'` | `"00"` NBA / `"10"` WNBA / `"20"` G-League -- selects the HFA + baseline off-rating constants. |
| `max_iter` | `int` | `100` | Maximum fixed-point iterations. |
| `tol` | `float` | `0.0001` | Convergence tolerance on the largest rating change. |

**Returns**

One row per (season, team_id): `season, team_id, adj_off_rtg, adj_def_rtg, adj_net_rtg, raw_off_rtg, raw_def_rtg, games`. Empty input returns that schema with zero rows.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year. |
| `team_id` | String | Unique team identifier. |
| `adj_off_rtg` | Float64 | Opponent- and home-court-adjusted offensive rating for the team-season, in points scored per 100 possessions. It comes from an iterative fixed point that removes each opponent's current adjusted defensive rating relative to the league baseline, and the home-court adjustment (plus half the home-court advantage at home, minus half away). |
| `adj_def_rtg` | Float64 | Opponent- and home-court-adjusted defensive rating for the team-season, in points allowed per 100 possessions; lower is better. It comes from the same iterative fixed point as adj_off_rtg, removing each opponent's current adjusted offensive rating relative to the league baseline and a home-court term of the opposite sign (half the home-court advantage added back at home, taken off away, none at neutral sites). |
| `adj_net_rtg` | Float64 | Opponent- and home-court-adjusted net rating for the team-season, in points per 100 possessions: `adj_off_rtg` minus `adj_def_rtg`; higher is better. |
| `raw_off_rtg` | Float64 | Unadjusted offensive rating for the team-season, in points scored per 100 possessions. Possessions are estimated as FGA - OREB + TO + 0.44 * FTA, averaged over both teams, with no opponent or home-court adjustment. |
| `raw_def_rtg` | Float64 | Unadjusted defensive rating for the team-season, in opponent points per 100 possessions, with possessions averaged over the two teams' estimates and no opponent or home-court adjustment. |
| `games` | Int64 | Games played. |

**Example**

```python
from sportsdataverse.nba.nba_team_ratings import adjust_efficiency, raw_game_efficiency
ratings = adjust_efficiency(raw_game_efficiency(sched, box))
```

### adjust_pace {#adjust_pace}

`adjust_pace(game_eff: 'pl.DataFrame', *, league_id: 'str' = '00', max_iter: 'int' = 100, tol: 'float' = 0.0001) -> 'pl.DataFrame'`

Opponent-adjusted pace (possessions per regulation game, overtime scaled out) per team-season.

Each game's possessions are scaled to 48 minutes (WNBA 40), then go through the same fixed point as
`adjust_efficiency` under the additive model `poss = pace_i + pace_j - avg`: a
team's pace is recovered by removing its opponents' current adjusted
pace. `avg` is the season's own mean over the games given, so the games-weighted mean of the result is
that mean.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_eff` | `DataFrame` |  | Output of `raw_game_efficiency`. Without `ot_periods` every game counts as regulation. |
| `league_id` | `str` | `'00'` | `"00"` / `"10"` / `"20"` -- selects the regulation minutes. |
| `max_iter` | `int` | `100` | Maximum fixed-point iterations. |
| `tol` | `float` | `0.0001` | Convergence tolerance on the largest pace change. |

**Returns**

One row per (season, team_id): `season, team_id, adj_pace, raw_pace` (the mean before the opponent adjustment, also overtime-scaled). Empty input returns that schema with zero rows.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year. |
| `team_id` | String | Unique team identifier. |
| `adj_pace` | Float64 | Opponent-adjusted pace for the team-season, in possessions per regulation game (overtime scaled out). It is solved by fixed-point iteration under the additive model poss = pace_team + pace_opp - the season's mean pace, so each opponent's own adjusted pace is removed. |
| `raw_pace` | Float64 | Mean pace for the team-season before the opponent adjustment, in possessions per regulation game (overtime scaled out). |

**Example**

```python
from sportsdataverse.nba.nba_team_ratings import adjust_pace, raw_game_efficiency
pace = adjust_pace(raw_game_efficiency(sched, box))
```

### advanced_min_poss {#advanced_min_poss}

`advanced_min_poss(league_id: 'str' = '00') -> 'float'`

The possessions (one side) a player needs to be ranked: half the on-court net gate.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `league_id` | `str` | `'00'` | `"00"` NBA or `"10"` WNBA. |

**Returns**

NBA 1,550.0, WNBA 800.0.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league_id` is not `"00"` or `"10"`. |

**Example**

```python
from sportsdataverse.nba import advanced_min_poss
advanced_min_poss("10")  # 800.0
```

### apply_box_prior {#apply_box_prior}

`apply_box_prior(features: 'pl.DataFrame', model: 'BoxPriorModel', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Score box-prior features with each player's out-of-fold rule.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `features` | `DataFrame` |  | Output of `box_prior_features` (`player_id` and `BOX_PRIOR_FEATURES`). |
| `model` | `BoxPriorModel` |  | A `BoxPriorModel` from `train_box_prior`. |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of polars. |

**Returns**

`player_id` (Int64), `o_prior`, `d_prior`, `box_prior` (Float64, per 100; `d` positive = good defense; `box_prior = o_prior + d_prior`).

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA stats person id. |
| `o_prior` | Float64 | Box prior v2 offense per 100, from the player's out-of-fold rule. |
| `d_prior` | Float64 | Box prior v2 defense per 100 (positive = good defense), from the player's out-of-fold rule. |
| `box_prior` | Float64 | o_prior + d_prior. |

**Example**

```python
prior = apply_box_prior(feats, model)
prior_dict = {r[0]: (r[1], r[2]) for r in prior.select("player_id", "o_prior", "d_prior").iter_rows()}
```

### as_of_ratings_split {#as_of_ratings_split}

`as_of_ratings_split(results: 'pl.DataFrame', cutoff_date: 'datetime.date') -> 'pl.DataFrame'`

Filter a results frame to games strictly before a cutoff date (leakage boundary).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `results` | `DataFrame` |  | A `polars.DataFrame` with a `date` column. |
| `cutoff_date` | `date` |  | Games on or after this date are excluded. |

**Returns**

A `polars.DataFrame` containing only rows with `date < cutoff_date`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `season` | Int64 | Season year. |
| `date` | Date | Date in YYYY-MM-DD format. |
| `team_id` | String | Unique team identifier. |
| `opp_team_id` | String | Unique team identifier of the opponent in the game. |
| `is_home` | Boolean | Whether the team was home. |
| `neutral_site` | Boolean | Neutral site. |
| `poss` | Float64 | Poss. |
| `off_rtg` | Float64 | Offensive rating of the team in the game, in points scored per 100 possessions. |
| `def_rtg` | Float64 | Defensive rating of the team in the game, in points allowed per 100 possessions, where lower is better. |

**Example**

```python
import datetime as dt
from sportsdataverse._common.metrics import as_of_ratings_split
as_of_ratings_split(results, dt.date(2023, 9, 8))
```

### box_prior_features {#box_prior_features}

`box_prior_features(player_logs: 'pl.DataFrame', team_logs: 'pl.DataFrame', possessions: 'pl.DataFrame', bio: 'pl.DataFrame', *, game_ids: 'Sequence[str] | None' = None, pad_poss: 'float' = 1000.0, line: 'pl.DataFrame | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

One season's box-prior features: league-relative, padded box rates plus player and lineup context.

Per-100 rates come from `~sportsdataverse.nba.nba_box_logs.box_features`. Each rate (and
minutes per game) is taken relative to the season's on-court-possession-weighted league mean and
padded toward it: `(x - league) * poss / (poss + pad_poss)`, `poss` the player's offensive
on-court possessions. Context: age (centered at 27, and squared), height relative to the league mean,
listed position (1-5, centered at 3), and the mean over his offensive possessions of his four
teammates' and five opponents' padded points, assists and rebounds per 100.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `player_logs` | `DataFrame` |  | Per-player-game box lines (`leaguegamelog` `P`). |
| `team_logs` | `DataFrame` |  | Per-team-game lines (`leaguegamelog` `T`). |
| `possessions` | `DataFrame` |  | The season's possession+lineup rows. |
| `bio` | `DataFrame` |  | `player_id` (Int64), `age`, `height_in`, `position_num` (Float64; nulls allowed). |
| `game_ids` | `Sequence[str] \| None` | `None` | Restrict logs and possessions to these games (a fold's training games: the leakage guard of the held-out and chronological tests). |
| `pad_poss` | `float` | `1000.0` | Padding possessions. |
| `line` | `DataFrame \| None` | `None` | Already filtered league-relative rates (`~sportsdataverse.nba.nba_stat_memory.stat_line`) to use instead of the padded window rates; a player without a row is league average. |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of polars. |

**Returns**

One row per player on court in `possessions`: `player_id` (Int64), `poss` / `def_poss` (Float64, on-court possessions), and `BOX_PRIOR_FEATURES` (Float64, no nulls).

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA stats person id. |
| `poss` | Float64 | Offensive on-court possessions in the games used. |
| `def_poss` | Float64 | Defensive on-court possessions in the games used. |
| `pts_rel` | Float64 | pts per 100 possessions minus the season's on-court-possession-weighted league mean, padded toward it: (x - league) * poss / (poss + pad_poss), pad_poss 1,000 by default. |
| `fg3m_rel` | Float64 | fg3m per 100 possessions minus the season's on-court-possession-weighted league mean, padded toward it: (x - league) * poss / (poss + pad_poss), pad_poss 1,000 by default. |
| `fga_rel` | Float64 | fga per 100 possessions minus the season's on-court-possession-weighted league mean, padded toward it: (x - league) * poss / (poss + pad_poss), pad_poss 1,000 by default. |
| `fta_rel` | Float64 | fta per 100 possessions minus the season's on-court-possession-weighted league mean, padded toward it: (x - league) * poss / (poss + pad_poss), pad_poss 1,000 by default. |
| `ast_rel` | Float64 | ast per 100 possessions minus the season's on-court-possession-weighted league mean, padded toward it: (x - league) * poss / (poss + pad_poss), pad_poss 1,000 by default. |
| `oreb_rel` | Float64 | oreb per 100 possessions minus the season's on-court-possession-weighted league mean, padded toward it: (x - league) * poss / (poss + pad_poss), pad_poss 1,000 by default. |
| `dreb_rel` | Float64 | dreb per 100 possessions minus the season's on-court-possession-weighted league mean, padded toward it: (x - league) * poss / (poss + pad_poss), pad_poss 1,000 by default. |
| `stl_rel` | Float64 | stl per 100 possessions minus the season's on-court-possession-weighted league mean, padded toward it: (x - league) * poss / (poss + pad_poss), pad_poss 1,000 by default. |
| `blk_rel` | Float64 | blk per 100 possessions minus the season's on-court-possession-weighted league mean, padded toward it: (x - league) * poss / (poss + pad_poss), pad_poss 1,000 by default. |
| `tov_rel` | Float64 | tov per 100 possessions minus the season's on-court-possession-weighted league mean, padded toward it: (x - league) * poss / (poss + pad_poss), pad_poss 1,000 by default. |
| `pf_rel` | Float64 | pf per 100 possessions minus the season's on-court-possession-weighted league mean, padded toward it: (x - league) * poss / (poss + pad_poss), pad_poss 1,000 by default. |
| `mpg_rel` | Float64 | Minutes per game minus the league mean, padded as the rates are. |
| `age_c` | Float64 | (Age - 27) / 10, age from leaguedashplayerbiostats; 0 when unknown. |
| `age_c2` | Float64 | Square of age_c: the quadratic term of the aging curve. |
| `height_rel` | Float64 | Height in inches minus the season's possession-weighted league mean (a missing height takes the mean). |
| `position_c` | Float64 | Listed position on the 1-5 scale minus 3 (unknown = 0). |
| `tm_pts` | Float64 | Mean over the player's offensive possessions of their four teammates' padded points per 100 (pts_rel). |
| `tm_ast` | Float64 | Mean over the player's offensive possessions of their four teammates' padded assists per 100. |
| `tm_reb` | Float64 | Mean over the player's offensive possessions of their four teammates' padded rebounds per 100. |
| `opp_pts` | Float64 | Mean over the player's offensive possessions of the five defenders' padded points per 100. |
| `opp_ast` | Float64 | Mean over the player's offensive possessions of the five defenders' padded assists per 100. |
| `opp_reb` | Float64 | Mean over the player's offensive possessions of the five defenders' padded rebounds per 100. |

**Example**

```python
from sportsdataverse.nba.nba_box_prior import box_prior_features
feats = box_prior_features(logs["player"], logs["team"], possessions, bio)
```

### box_prior_training_seasons {#box_prior_training_seasons}

`box_prior_training_seasons(season: 'int', available: 'Iterable[int]') -> 'list[int]'`

The seasons a prior for `season` may learn from: earlier ones, or every other one through 2005.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int` |  | The season (end year) the prior is for. |
| `available` | `Iterable[int]` |  | Seasons with a complete career-target fit (complete regular seasons). |

**Returns**

Sorted season list, never containing `season`.

### calibrate_pts_per_win {#calibrate_pts_per_win}

`calibrate_pts_per_win(team_season: 'pl.DataFrame') -> 'float'`

Regress team wins on season point margin; return points-per-marginal-win.

Fits `wins ~ total_margin` via ordinary least squares over one (or more,
pooled) season's team-level rows and returns `1 / slope` — the amount of
full-season point differential associated with one additional win. This is
`nba_war`'s `pts_per_win` input.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `team_season` | `DataFrame` |  | One row per team-season with `team_id` (any dtype), `wins` (numeric), and `total_margin` (numeric — the team's full-season point differential: points scored minus points allowed across all its games, NOT a per-game average). |

**Returns**

`float` points of season margin per marginal win.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `team_season` has fewer than 3 rows (a degenerate regression), if `total_margin` has zero variance, or if the fitted slope is exactly zero (undefined points-per-win). |

**Example**

```python
from sportsdataverse.nba.nba_war import calibrate_pts_per_win
pts_per_win = calibrate_pts_per_win(team_standings)  # team_id/wins/total_margin
print(pts_per_win)
```

### calibrate_replacement_level {#calibrate_replacement_level}

`calibrate_replacement_level(ratings: 'pl.DataFrame', poss: 'pl.DataFrame', *, pts_per_win: 'float', target_total_war: 'float', rating_col: 'str' = 'rating', poss_col: 'str' = 'poss') -> 'float'`

Solve for the `replacement_level` that makes summed league WAR hit a target.

WAR is affine in `replacement_level`:
`war_i = (rating_i - replacement) * poss_i / 100 / pts_per_win`. Summed
over all players this is a single linear equation in `replacement_level`;
this function solves it in closed form (not an iterative search) for the
`replacement_level` that makes `sum(war_i) == target_total_war`.

`target_total_war` is a value the CALLER computes from real standings
(e.g. total league wins above a chosen replacement-team win percentage) —
this function does not assume or invent any such win-percentage convention.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `ratings` | `DataFrame` |  | Frame with `player_id` and `rating_col`. |
| `poss` | `DataFrame` |  | Frame with `player_id` and `poss_col` (possessions played, each counted once: see `nba_war`). |
| `pts_per_win` | `float` |  | Points of season margin per marginal win (`calibrate_pts_per_win`'s output). |
| `target_total_war` | `float` |  | The desired sum of every player's WAR. |
| `rating_col` | `str` | `'rating'` | Column in `ratings` holding the per-100-possession rating. |
| `poss_col` | `str` | `'poss'` | Column in `poss` holding total possessions played. |

**Returns**

`float` replacement_level solving the equation exactly.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `ratings` and `poss` share no `player_id` (an inner join on two non-empty frames producing zero rows — a probable id-source/dtype mismatch), or if the resulting total possession weight sums to zero (the equation is then degenerate). |

**Example**

```python
from sportsdataverse.nba.nba_war import calibrate_replacement_level
repl = calibrate_replacement_level(
    ratings, poss, pts_per_win=250.0, target_total_war=300.0,
)
```

### career_rapm_target {#career_rapm_target}

`career_rapm_target(grams: 'Mapping[int, SeasonGram]', ages: 'pl.DataFrame', *, seasons: 'Sequence[int]', center: 'int', half_life: 'float' = 4.0, penalty: 'float | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Age-adjusted, time-weighted career RAPM over `seasons`: the box prior's training target.

One ridge fit over every possession of `seasons`. Each player has one offensive and one defensive
career coefficient (penalty `penalty`, the plain-RAPM per-possession penalty by default); the
on-court players' ages enter through a quadratic aging curve per side, and each season has its own
points-per-possession level (both unpenalized). A season's possessions are weighted
`0.5 ** (|t - center| / half_life)`, so the career rating leans toward the seasons near
`center`. The fit is assembled from the per-season `SeasonGram` blocks (no possession is
re-read) and solved by one Cholesky factorization.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `grams` | `Mapping[int, SeasonGram]` |  | `{season: SeasonGram}`; must hold every season of `seasons`. |
| `ages` | `DataFrame` |  | `player_id` (Int64), `season` (Int64), `age` (Float64) rows. A missing age is taken as `BOX_PRIOR_AGE_CENTER`. |
| `seasons` | `Sequence[int]` |  | The seasons to fit over. |
| `center` | `int` |  | The season the time weight is centered on (the season the prior is for). |
| `half_life` | `float` | `4.0` | Half-life of the time weight, in seasons. |
| `penalty` | `float \| None` | `None` | Ridge penalty on the career coefficients; default the NBA plain-RAPM penalty. |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of polars. |

**Returns**

One row per player-season of `seasons`: `player_id` (Int64), `season` (Int64), `o_target` / `d_target` (Float64, per 100, `d` positive = good defense), `off_poss` / `def_poss` (Float64, that season's possessions).

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA stats person id. |
| `season` | Int64 | Season (end year) of the row. |
| `o_target` | Float64 | Career offensive RAPM per 100 plus the league aging curve at the player's age that season: the box prior's offensive target. |
| `d_target` | Float64 | Career defensive RAPM per 100 (positive = good defense) plus the defensive aging curve at their age that season. |
| `off_poss` | Float64 | Offensive possessions that season. |
| `def_poss` | Float64 | Defensive possessions that season. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `seasons` is empty or a season has no gram. |

**Example**

```python
from sportsdataverse.nba.nba_box_prior import box_prior_training_seasons, career_rapm_target
train = box_prior_training_seasons(2015, grams)
target = career_rapm_target(grams, ages, seasons=train, center=2015)
```

### center_current_impact {#center_current_impact}

`center_current_impact(ratings: 'pl.DataFrame', possessions: 'pl.DataFrame', *, window_days: 'int' = 365, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Shift current impact so 0 is the league average on each date.

On each `as_of`, the average offense rating (weighted by offensive possessions) and the average defense
rating (weighted by defensive possessions) of the games in the `window_days` before the date are subtracted
from every player on that date. The window, not the season so far, sets the weights, so opening night is
centered too and the shift moves slowly. Every player on a date moves by the same amount: ranks and gaps on a
date do not change, and only games before the date are read. `o_prior` / `d_prior` move with the ratings,
so `o_current_impact - o_prior` is still the filter's deviation.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `ratings` | `DataFrame` |  | `nba_current_impact` rows, or a table with its `as_of`, `player_id`, `o_current_impact`, `d_current_impact`, `current_impact`, `o_prior` and `d_prior`. |
| `possessions` | `DataFrame` |  | The possessions the ratings were built from, covering `window_days` before every date. Pass the same season type as the filter read. |
| `window_days` | `int` | `365` | Days of games before each date that set the average (default `CURRENT_IMPACT_PRIOR_WINDOW_DAYS`). |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of polars. |

**Returns**

`ratings` with the five rating columns shifted; same rows, order and columns.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA stats person id. |
| `as_of` | Date | The rating date: only games dated strictly before it are used. |
| `season` | Int64 | Season (end year) of the last game before as_of. |
| `o_current_impact` | Float64 | Expected offensive impact per 100 on as_of, against the average offensive possession of the games in the window before it (0 = league average). |
| `d_current_impact` | Float64 | Expected defensive impact per 100 on as_of (positive = good defense), against the average defensive possession of the games in the window before it (0 = league average). |
| `current_impact` | Float64 | o_current_impact + d_current_impact; 0 = league average. |
| `o_prior` | Float64 | The offensive box prior in force on as_of, per 100, less the same shift as o_current_impact. |
| `d_prior` | Float64 | The defensive box prior in force on as_of, per 100 (positive = good defense), less the same shift as d_current_impact. |
| `off_poss` | Int64 | Offensive possessions this season before as_of (0 for a player carried from an earlier season who has not played in this one). |
| `def_poss` | Int64 | Defensive possessions this season before as_of. |
| `last_game_date` | Date | Date of the player's last game before as_of in the input. |
| `o_prior_weight` | Float64 | Prior weight of o_current_impact (0-1): the offensive deviation's posterior variance over its variance with no game updates. Equals the box prior's weight in the estimate while the prior is fixed and no shock falls between their games, and sits above it with shocks. 1 before their first game; falls as their games (this season's and carried earlier ones) accumulate, and a season, team-change or drift shock raises it. |
| `d_prior_weight` | Float64 | Prior weight of d_current_impact (0-1): the same variance ratio for the defensive deviation. |
| `prior_weight` | Float64 | Prior weight of current_impact (0-1): the net (offense + defense) deviation's posterior variance over its no-update variance. |
| `o_current_impact_sd` | Float64 | Posterior SD of o_current_impact (per 100): the filter's own uncertainty, taking the box prior as known and the fitted shock SDs and points variance as true, so a floor on the error rather than a resampled interval. Falls as their games accumulate. |
| `d_current_impact_sd` | Float64 | Posterior SD of d_current_impact (per 100), as o_current_impact_sd. |
| `current_impact_sd` | Float64 | Posterior SD of current_impact (per 100): the net deviation's, with the offense-defense covariance. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a date has no possessions by its rated players in the window, so has no average. |

**Example**

```python
from sportsdataverse.nba import center_current_impact, nba_current_impact
cur = center_current_impact(nba_current_impact(possessions, priors, "2025-03-01"), possessions)
print(cur.sort("current_impact", descending=True).head())
```

### combined_stat_line {#combined_stat_line}

`combined_stat_line(inputs: 'CombineInputs', combiner: 'StatCombiner | None', as_of: 'dt.date', season: 'int', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Every player's combined, league-relative box line as of a date.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `inputs` | `CombineInputs` |  | The games' `CombineInputs`. |
| `combiner` | `StatCombiner \| None` |  | The season's `fit_stat_combiner` output. `None` gives the `~sportsdataverse.nba.nba_stat_memory.stat_line` of `NBA_STAT_MEMORY`. |
| `as_of` | `date` |  | The date; only games before it count. |
| `season` | `int` |  | The season (end year) the date belongs to. |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of polars. |

**Returns**

`player_id` (Int64) and `~sportsdataverse.nba.nba_stat_memory.STAT_LINE_COLUMNS` (Float64), as `stat_line` returns them.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If the combiner was fitted for another season, or lacks a stat. |

**Example**

```python
from sportsdataverse.nba.nba_box_prior import box_prior_features
line = combined_stat_line(inputs, combiner, dt.date(2013, 1, 15), 2013)
feats = box_prior_features(logs_p, logs_t, possessions, bio, line=line)
```

### current_impact_prior {#current_impact_prior}

`current_impact_prior(player_logs: 'pl.DataFrame', team_logs: 'pl.DataFrame', possessions: 'pl.DataFrame', bio: 'pl.DataFrame', model: 'BoxPriorModel', as_of: 'dt.date | str', *, window_days: 'int' = 365, pad_poss: 'float | None' = None, line: 'pl.DataFrame | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

The box prior v2 as of a date: features from the box lines of the `window_days` before it.

Only games dated before `as_of` (and on or after `as_of - window_days`) are read, so the prior holds
nothing from the date itself or later. The logs and possessions may span two seasons.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `player_logs` | `DataFrame` |  | Per-player-game box lines (`leaguegamelog` `P`) with `game_id` and `game_date`. |
| `team_logs` | `DataFrame` |  | Per-team-game lines (`leaguegamelog` `T`). |
| `possessions` | `DataFrame` |  | Possession+lineup rows of the same games (`game_id`, `points`, the lineups). |
| `bio` | `DataFrame` |  | `player_id`, `age`, `height_in`, `position_num` for the season of `as_of`. |
| `model` | `BoxPriorModel` |  | The `~sportsdataverse.nba.nba_box_prior.BoxPriorModel` for that season (one that did not learn from it: `~sportsdataverse.nba.nba_box_prior.box_prior_training_seasons`). |
| `as_of` | `date \| str` |  | The date the prior is for. |
| `window_days` | `int` | `365` | Days of box lines to score. |
| `pad_poss` | `float \| None` | `None` | The features' padding possessions (the `pad_poss` the `model` was trained at). Default the NBA's `~sportsdataverse.nba.nba_box_prior.BOX_PRIOR_PAD_POSS`; WNBA possessions need theirs passed (or `~sportsdataverse.wnba.wnba_current_impact.wnba_current_impact_prior`). |
| `line` | `DataFrame \| None` | `None` | The players' filtered box line as of the same `as_of` (`~sportsdataverse.nba.nba_stat_memory.stat_line`), used instead of the window's rates. The window still sets who is rated and the lineup context. `model` must be trained on features built the same way: a rule learned on window rates does not fit filtered ones. |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of polars. |

**Returns**

`CURRENT_IMPACT_PRIOR_SCHEMA`: one row per player on court in the window, `prior_date` = `as_of`, `o_prior` / `d_prior` per 100 (`d` positive = good defense). Zero rows when the window has no games.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA stats person id. |
| `prior_date` | Date | The date the prior is for: it reads only box lines of games dated before it (and within the window before it). |
| `o_prior` | Float64 | Box prior v2 offense per 100, scored on the window's box lines with the season's out-of-fold rule. |
| `d_prior` | Float64 | Box prior v2 defense per 100 (positive = good defense), scored the same way. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `game_id` has a different dtype in the logs and the possessions, or the window has games but none of their possessions (a silent empty prior otherwise; a window game without possessions is left out of the box lines too, so both come from the same games), or the possessions are not NBA games and `pad_poss` is not given (the NBA padding would apply). |

**Example**

```python
from sportsdataverse.nba.nba_current_impact import current_impact_prior
prior = current_impact_prior(logs_p, logs_t, possessions, bio, model_2025, "2024-10-22")
```

### darko_forecast_accuracy {#darko_forecast_accuracy}

`darko_forecast_accuracy(panel: 'pl.DataFrame', ages: 'pl.DataFrame', *, aging_curve: 'AgingCurve | None' = None, process_var: 'float | None' = None, obs_base: 'float | None' = None, min_history: 'int' = 1) -> 'ForecastResult'`

Holdout forecast accuracy: for each transition, forecast N+1 from history <= N vs actual.

For each player and each split at index `t` (prefix seasons `0..t` used to forecast
season `t+1`), run the Kalman filter on the prefix then forecast; the baseline is
carry-forward (`ratings[t]`).  Global `aging_curve` and `(q, obs_base)` are fit on
the full panel (low-dim parameters — standard practice; the holdout is on each player's
rating-history prefix).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `panel` | `DataFrame` |  | `player_id`, `season`, `rating` (+ optional `weight`) panel. |
| `ages` | `DataFrame` |  | `player_id`, `season`, `age`. |
| `aging_curve` | `AgingCurve \| None` | `None` | Fitted `AgingCurve`; fit from `panel` if None. |
| `process_var` | `float \| None` | `None` | Kalman process variance `q`; MLE-fit from `panel` if None. |
| `obs_base` | `float \| None` | `None` | Kalman base observation variance; MLE-fit from `panel` if None. |
| `min_history` | `int` | `1` | Minimum prefix length before a forecast is scored (default 1). |

**Returns**

`ForecastResult` with `forecast_rmse` / `forecast_corr` vs the actual next-season rating, `baseline_rmse` = carry-forward RMSE, and `n_forecasts` (total held-out transitions across all players).

**Example**

```python
from sportsdataverse.nba.nba_darko import darko_forecast_accuracy
res = darko_forecast_accuracy(rating_panel, ages_panel)
print(res.forecast_rmse, res.baseline_rmse, res.forecast_corr)

# Pass pre-fitted params to skip the global MLE step

from sportsdataverse.nba.nba_darko import fit_aging_curve, _fit_noise_params
curve = fit_aging_curve(panel, ages)
q, ob = _fit_noise_params(panel, ages, curve)
res = darko_forecast_accuracy(panel, ages, aging_curve=curve, process_var=q, obs_base=ob)
```

### decay_weights {#decay_weights}

`decay_weights(game_date: 'pl.Series', asof: 'datetime.date | None', half_life_days: 'float') -> 'np.ndarray'`

Exponential time-decay sample weights `w = 0.5 ** (days_ago / half_life)`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_date` | `Series` |  | Per-possession game dates (`pl.Date` Series), aligned row-for-row with the design the weights will be applied to. |
| `asof` | `date \| None` |  | Reference "today". `None` disables decay (all weights `1.0`). Games dated after `asof` are clamped to `days_ago = 0` (weight `1.0`); callers that want a strict as-of cutoff must filter first. |
| `half_life_days` | `float` |  | Days at which a possession's weight halves. Must be > 0. |

**Returns**

Float64 array of weights, one per row of `game_date`.

**Example**

```python
import datetime
import polars as pl
from sportsdataverse.nba.nba_rapm_variants import decay_weights

dates = pl.Series("game_date", [datetime.date(2023, 1, 1)])
w = decay_weights(dates, datetime.date(2023, 1, 31), half_life_days=30.0)
print(round(float(w[0]), 3))  # 0.5
```
