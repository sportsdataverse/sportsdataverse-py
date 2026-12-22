---
title: "Men's college basketball — additional Python functions — Models and calculators: build_net–mbb_pregame"
sidebar_label: "Models and calculators: build_net–mbb_pregame"
sidebar_position: 14
description: "Men's college basketball — additional Python functions — Models and calculators: build_net–mbb_pregame — function reference in sdv-py, the SportsDataverse Python package."
---
# Men's college basketball — additional Python functions — Models and calculators: build_net–mbb_pregame

### build_net_points {#build_net_points}

`build_net_points(player_rapm_and_poss_pct: 'LineupStatSet', ortg: 'ORtgDiagnostics', drtg: 'DRtgDiagnostics', avg_eff: 'float', scale_type: "Literal['T%', 'P%', '/G']", num_games: 'float' = 1, missing_game_adjustment: 'float' = 1) -> 'NetPoints'`

Decompose ORtg/DRtg + RAPM into a Net-Points-like breakdown.

Faithful port of `RatingUtils.buildNetPoints` (`RatingUtils.ts:1036-1234`).
Genuinely public upstream (called from `buildLeaderboards.ts`,
`PlayerImpactBreakdownTable.tsx`, and `ImpactBreakdownUtils.ts`), so
this port is public too.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `player_rapm_and_poss_pct` | `LineupStatSet` |  | The player's stat dict -- reads `off_team_poss_pct`/`def_team_poss_pct` (nullish-coalesced to `0.0`, see `_nullish`) and, when present, `off_adj_rapm`/`def_adj_rapm` (each a `{"value": float}` "Statistic"-shaped field) for the RAPM "with-or-without-you" (WOWY) deltas. |
| `ortg` | `ORtgDiagnostics` |  | An `ORtgDiagnostics` dict from `build_o_rtg` (`calc_diags=True`), typically with `adjPtsFactor`/ `adjPossFactor` overridden from their `1` default by a missing-possession correction. |
| `drtg` | `DRtgDiagnostics` |  | A `DRtgDiagnostics` dict from `build_d_rtg` (`calc_diags=True`). If it carries an `onBallDiags` key (this port's `build_d_rtg` never sets one -- see the module docstring's deferred-work note), the on-ball-adjusted branch is used instead of the base `dRtg`/`adjDRtgPlus`. |
| `avg_eff` | `float` |  | League/context average efficiency. |
| `scale_type` | `Literal['T%', 'P%', '/G']` |  | `"T%"` (scale by on-floor team-possession share, `avgEff`-adjusted possession count), `"P%"` (scale to 100 possessions), or `"/G"` (scale to per-game). |
| `num_games` | `float` | `1` | Divisor for the `"/G"` scale type. Default `1`. |
| `missing_game_adjustment` | `float` | `1` | Multiplier folded into the `"T%"` scale factor for imputed-missing-games correction. Default `1`. |

**Returns**

A `NetPoints` dict -- 20 keys, plus an optional `defNetPtsIndiv` 21st key present only when `drtg["onBallDiags"]` is set (TS-verbatim key names throughout).

**Example**

```python
from sportsdataverse.mbb.mbb_ratings import build_o_rtg, build_d_rtg, build_net_points

_, _, _, _, o_diags = build_o_rtg(player, {}, {}, 100.0, True, False)
_, _, _, _, d_diags = build_d_rtg(player, 100.0, True, False)
net_pts = build_net_points(player, o_diags, d_diags, 100.0, "T%")
print(net_pts["offNetPts"], net_pts["defNetPts"])
```

### build_o_rtg {#build_o_rtg}

`build_o_rtg(stat_set: 'LineupStatSet | None', roster_stats_by_code: 'dict[str, LineupStatSet] | None', extra_team_stat_info: 'LineupStatSet', avg_efficiency: 'float', calc_diags: 'bool', override_adjusted: 'bool') -> 'tuple[dict[str, float] | None, dict[str, float] | None, dict[str, float] | None, dict[str, float] | None, ORtgDiagnostics | None]'`

Individual offensive rating (Dean-Oliver ORtg) + diagnostics.

Faithful port of `RatingUtils.buildORtg` (`RatingUtils.ts:398-960`).
See the module docstring for the signature-vs-brief note (this mirrors
the TS 6-positional-arg / 5-tuple contract verbatim, snake_cased) and
the diagnostics-dict key-naming convention (TS-verbatim, not
snake_cased).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `stat_set` | `LineupStatSet \| None` |  | The player's `LineupStatSet` (ES-aggregation-shaped per-player doc, "IndivStatSet" upstream). `None` returns an all-`None` 5-tuple (`RatingUtils.ts:412-413`'s `if (!statSet)` -- null/undefined only). An **empty dict does NOT short-circuit** (`{}` is truthy in JS and falls through to compute upstream); in this port it falls into unguarded-division landmine 1 and raises `ZeroDivisionError` where the TS degrades to a NaN-laced degenerate result -- see the module docstring's landmine list. |
| `roster_stats_by_code` | `dict[str, LineupStatSet] \| None` |  | `{player_code: LineupStatSet}` for every player on the roster -- used for the approximate team-ORB apportionment and the per-shot-location assisted-eFG fallback. `None` is treated as `{}` (every vendored jest call passes a literal `{}`). |
| `extra_team_stat_info` | `LineupStatSet` |  | `{"total_off_to": {...}, "sum_total_off_to": {...}}` -- team-level TOV bookkeeping used to compute "unblamed" team turnovers apportioned by `off_team_poss_pct`. |
| `avg_efficiency` | `float` |  | League/context average efficiency (`100` in every vendored jest call). |
| `calc_diags` | `bool` |  | When `True`, populate the 5th tuple slot (`ORtgDiagnostics`); otherwise it is `None`. |
| `override_adjusted` | `bool` |  | When `True`, apply `_build_off_overrides` to the raw made/attempt/turnover fields before computing, and additionally recurse once (with `calc_diags=False, override_adjusted=False`) to compute the un-overridden "raw" values for the 3rd/4th tuple slots. |

**Returns**

A 5-tuple `(o_rtg, adj_o_rtg, raw_o_rtg, raw_adj_o_rtg, o_rtg_diags)`: - `o_rtg`: `{"value": ORtg}` when `TotPoss > 0`, else `None`. - `adj_o_rtg`: `{"value": Adj_ORtgPlus}` when `TotPoss > 0`, else `None`. - `raw_o_rtg`: when `calc_diags or override_adjusted`, the un-overridden `ORtg` (`None` if `override_adjusted=False`, since no un-overridden pass was computed); otherwise a special internal-recursion value `{"value": usage}` (`RatingUtils.ts:835`'s "if called internally return usage here" case). - `raw_adj_o_rtg`: the un-overridden `adj_o_rtg` (`None` when `override_adjusted=False`). - `o_rtg_diags`: the full `ORtgDiagnostics` dict (`None` unless `calc_diags=True`).

**Example**

```python
from sportsdataverse.mbb.mbb_ratings import build_o_rtg

o_rtg, adj_o_rtg, _, _, diags = build_o_rtg(
    player, {}, {"total_off_to": {"value": 0}, "sum_total_off_to": {}},
    100.0, True, False,
)
print(o_rtg["value"], diags["oRtg"])

# Override-adjusted (manual shooting-% overrides applied)

o_rtg2, adj_o_rtg2, raw_o_rtg2, raw_adj_o_rtg2, _ = build_o_rtg(
    player, {}, {"total_off_to": {"value": 0}, "sum_total_off_to": {}},
    100.0, False, True,
)
```

### build_player_context {#build_player_context}

`build_player_context(players: 'list[PlayerOnOffStats]', lineups: 'list[LineupStatSet]', players_baseline: 'dict[PlayerId, IndivStatSet]', stats_averages: 'PureStatSet', avg_efficiency: 'float', agg_value_key: 'ValueKey' = 'value', config: 'RapmConfig' = {'prior_mode': -1, 'removal_pct': 0.06, 'fixed_regression': -1}) -> 'RapmPlayerContext'`

Build the context object the RAPM matrix-solve layer consumes.

Faithful port of `RapmUtils.buildPlayerContext` (`RapmUtils.ts:427-541`).
Removes low-possession players (`config["removal_pct"]` of total
on+off possessions), flags fully-removed lineups (mutating `lineups`
in place -- see the module docstring's landmine 5), builds the
player-to-column index, and folds `build_priors` into
`prior_info`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `players` | `list[PlayerOnOffStats]` |  | The per-player on/off splits (`PlayerOnOffStats`), e.g. `mbb_lineup_stats.lineup_to_team_report(...)["players"]`. |
| `lineups` | `list[LineupStatSet]` |  | The per-lineup `LineupStatSet` docs feeding this team's aggregate (**mutated in place** -- see landmine 5). |
| `players_baseline` | `dict[PlayerId, IndivStatSet]` |  | `{player_id: IndivStatSet}` -- forwarded to `build_priors` unchanged. |
| `stats_averages` | `PureStatSet` |  | League/context average stat set -- forwarded to `build_priors` unchanged. |
| `avg_efficiency` | `float` |  | League/context average efficiency. |
| `agg_value_key` | `ValueKey` | `'value'` | `"value"` or `"old_value"` -- forwarded to `build_priors` as its `value_key` (only affects prior calculations, not the lineup-filtering/aggregation above it). |
| `config` | `RapmConfig` | `{'prior_mode': -1, 'removal_pct': 0.06, 'fixed_regression': -1}` | Removal-percent / prior-mode / regression config. Defaults to `DEFAULT_RAPM_CONFIG`; never mutated by this function (only `config["removal_pct"]`/`config["prior_mode"]` are read), matching the TS default parameter's own read-only usage. |

**Returns**

A `RapmPlayerContext`.

**Raises**

| Exception | Description |
|---|---|
| `ZeroDivisionError` | If `total_lineups` (derived from `players[0]`'s on/off possession totals) is exactly `0` -- see the module docstring's landmine 2. Not exercised by this task's oracle fixtures. |

**Example**

```python
from sportsdataverse.mbb.mbb_lineup_stats import lineup_to_team_report
from sportsdataverse.mbb.mbb_rapm import build_player_context, DEFAULT_RAPM_CONFIG

report = lineup_to_team_report({"lineups": buckets, "error_code": None})
ctx = build_player_context(
    report["players"], buckets, {}, {}, 100.0, "value", DEFAULT_RAPM_CONFIG
)
print(ctx["num_players"], ctx["team_info"]["off_poss"]["value"])

# Filtering lineups by side (the ``filtered_lineups`` closure)

off_lineups = ctx["filtered_lineups"]("off")
def_lineups = ctx["filtered_lineups"]("def")
```

### build_priors {#build_priors}

`build_priors(players_baseline: 'dict[PlayerId, IndivStatSet]', stats_averages: 'PureStatSet', avg_efficiency: 'float', col_to_player: 'list[str]', prior_mode: 'float', value_key: 'ValueKey' = 'value') -> 'RapmPriorInfo'`

Build strong/weak per-player RAPM priors for every column.

Faithful port of `RapmUtils.buildPriors` (`RapmUtils.ts:237-407`).
See the module docstring's landmine list, item 1, for the critical
Python-vs-JS `{}`-truthiness gotcha this function's implementation
deliberately avoids.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `players_baseline` | `dict[PlayerId, IndivStatSet]` |  | `{player_id: IndivStatSet}` -- the most-general per-player baseline info (in production, sourced from `mbb_ratings.build_productivity`'s output; see the module docstring's "RAPM prior source" note). |
| `stats_averages` | `PureStatSet` |  | League/context average stat set, used by the (currently dead-code, see landmine 4) `get_prior_basis` fallback and by `with_avg_or_undef`'s nil-check gate. |
| `avg_efficiency` | `float` |  | League/context average efficiency. |
| `col_to_player` | `list[str]` |  | The player ids, in column order -- `playersStrong`/ `playersWeak` are index-aligned with this list. |
| `prior_mode` | `float` |  | `-1` for adaptive mode, `-2` (or lower) for no prior, `0`-`1` for a fixed strong-prior weight. |
| `value_key` | `ValueKey` | `'value'` | `"value"` or `"old_value"` -- allows priors to be built from luck-adjusted parameters. |

**Returns**

A `RapmPriorInfo`.

**Example**

```python
from sportsdataverse.mbb.mbb_rapm import build_priors

priors = build_priors({}, {}, 100.0, ["Wiggins, Aaron"], -1)
print(priors["players_weak"][0])
```

### build_productivity {#build_productivity}

`build_productivity(o_rtg: 'float', o_adj: 'float', usage: 'float', avg_efficiency: 'float') -> 'dict[str, float]'`

Public port of `RatingUtils.buildProductivity` (`RatingUtils.ts:963-990`).

Promoted to public -- see the module docstring's "Ported
behavior" section for the promotion rationale (RAPM needs to
import this across module boundaries).

Converts `ORtg` and a few other numbers into "productivity" using Dean
Oliver's PUE ("Player Usage Efficiency") formulation, SoS-adjusted via
`o_adj = avgEfficiency / Def_SOS`. **RAPM prior source:**
`Adj_ORtgPlus` is the value RAPM uses as an individual-offense prior.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `o_rtg` | `float` |  | The player's (possibly override-adjusted) `ORtg`. |
| `o_adj` | `float` |  | `avg_efficiency / Def_SOS` -- the strength-of-schedule adjustment factor. |
| `usage` | `float` |  | `100 * TotPoss / (Team_Poss or 1)` -- the player's possession-usage percentage. |
| `avg_efficiency` | `float` |  | The league/context average efficiency (`100` in every vendored jest call). |

**Returns**

`{"Adj_ORtg": float, "Adj_ORtgPlus": float, "Usage_Bonus": float, "SoS_Bonus": float}` -- keys kept TS-verbatim (see module docstring's naming-convention note).

### build_weak_prior_from_rapm {#build_weak_prior_from_rapm}

`build_weak_prior_from_rapm(rapm_results: 'list[float]', off_or_def: 'str') -> 'list[dict[str, float]]'`

Wrap a flat RAPM-estimate vector into `playersWeak`-shaped dicts.

Faithful port of `RapmUtils.buildWeakPriorFromRapm` (`RapmUtils.ts:410-419`),
used only by `pick_ridge_regression`'s `use_recursive_weak_prior`
branch to substitute the just-computed (pre-strong-prior) RAPM values as
the *weak* prior for a follow-up `apply_weak_priors` call -- "the
recursive prior" per the upstream `/** For "recursive" prior */` comment.

**Uncovered by the oracle** -- `semiRealRapmResults.testContext.priorInfo
.useRecursiveWeakPrior` is `false`, so `RapmUtils.test.ts`'s
`"pickRidgeRegression"` test never calls this function. Ported
faithfully from TS regardless (per "TS governs"); flagged as a documented
gap rather than backed by a synthetic test, matching this module's
existing convention for other upstream-untested branches.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `rapm_results` | `list[float]` |  | A flat per-player RAPM estimate vector, e.g. `pick_ridge_regression`'s own `results_pre_prior`. |
| `off_or_def` | `str` |  | `"off"` or `"def"` -- selects the output key, `f"{off_or_def}_adj_ppp"`. |

**Returns**

One `{f"{off_or_def}_adj_ppp": rapm}` dict per input element, index-aligned with `rapm_results`.

**Example**

```python
from sportsdataverse.mbb.mbb_rapm import build_weak_prior_from_rapm

weak_prior = build_weak_prior_from_rapm([5.0, 4.5], "off")
print(weak_prior[0])  # {"off_adj_ppp": 5.0}
```

### calc_collinearity_diag {#calc_collinearity_diag}

`calc_collinearity_diag(weight_matrix: 'NDArray[np.float64]', ctx: 'RapmPlayerContext') -> 'RapmPreProcDiagnostics'`

Multi-collinearity diagnostic between the players in an off/def design matrix.

Faithful port of `RapmUtils.calcCollinearityDiag` (`RapmUtils.ts:1629-1760`).
Runs an SVD of `weight_matrix`, builds condition indices ("lineup
combos") from the ratio of the largest to each singular value, and a
variance-decomposition-proportions ("VDP") matrix identifying which
players load onto which collinear combo -- the classic Belsley-Kuh-Welsch
collinearity-diagnostics recipe (see the upstream comment's
[colldiag.m](https://github.com/brian-lau/colldiag/blob/master/colldiag.m)
citation). Also builds a plain Pearson player/player correlation matrix
(`_calc_player_correlations`) and folds it into a possession
-weighted `adaptive_correl_weights` summary per player.

**`numpy.linalg.svd(weight_matrix, full_matrices=False)` replaces
`svd-js`'s `SVD(weightMatrix, false)`.** Both are the standard
Golub-Kahan-Reinsch decomposition (`A = U @ diag(S) @ Vᵀ`); numpy's
`Vh` return value already *is* `Vᵀ` (what the TS code separately
computes via `transpose(matrix(v))`), so this port skips that
transpose. The TS code (and this port) never reads `u`/the first SVD
return -- only `q`/`S` (singular values) and `v`/`Vᵀ`. Singular
-vector **sign is immaterial here**: every place `V` is used
(`phiMatrix`/`phi_matrix`) squares each entry (`val * val`), and a
per-singular-value sign flip on `U`/`V` together is a valid SVD
regardless -- so any `U`/`V` sign convention difference between
`svd-js` and LAPACK (numpy's backend) cannot change this function's
output. **Singular-value ordering is likewise immaterial**: both this
port and the TS source explicitly re-sort `q` (ascending, carrying the
original index along) before using it, so whichever order either SVD
implementation returns values in, the final result only depends on the
*values themselves* (up to the explicit resort), not on numpy's native
descending convention vs whatever order `svd-js` happens to return.

**`correl_matrix`/`poss_correl_matrix` stay `numpy.ndarray`** (see
the module docstring for why an `ndarray` here does not break deep `==`
comparisons).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `weight_matrix` | `NDArray[float64]` |  | An off/def design matrix, shape `(num_lineups, ctx["num_players"])` (e.g. `calc_player_weights`'s first return value, or a hand-built matrix for isolated testing). |
| `ctx` | `RapmPlayerContext` |  | A `RapmPlayerContext`. `ctx["num_players"]` sizes every per-player structure; `ctx["col_to_player"]` keys `player_combos`. |

**Returns**

A `RapmPreProcDiagnostics`.

**Raises**

| Exception | Description |
|---|---|
| `numpy.linalg.LinAlgError` | If the SVD fails to converge (not reachable via either oracle fixture). |

**Example**

```python
from sportsdataverse.mbb.mbb_rapm import calc_collinearity_diag, calc_player_weights

off_weights, _ = calc_player_weights(ctx)
diag = calc_collinearity_diag(off_weights, ctx)
print(diag["lineup_combos"][0])  # the worst-conditioned combo
```

### calc_lineup_outputs {#calc_lineup_outputs}

`calc_lineup_outputs(field: 'str', off_offset: 'float', def_offset: 'float', ctx: 'RapmPlayerContext', adaptive_correl_weights: 'list[float] | None' = None, use_old_val_if_possible: 'tuple[bool, bool]' = (False, False)) -> 'list[NDArray[np.float64]]'`

Build the off/def target vectors the RAPM design matrices are fit against.

Faithful port of `RapmUtils.calcLineupOutputs` (`RapmUtils.ts:598-751`).
For each filtered lineup, computes a possession-weighted residual: the
lineup's own stat value, plus any global luck adjustment, minus the
accumulated "prior offset" contributed by every player on the lineup
(a strong-prior blend for kept players -- see `_get_strong_weight`
-- or a fixed baseline contribution for removed players).

Upstream keeps this as a plain `Array<Array<number>>` (*not* a mathjs
`Matrix`, unlike `calc_player_weights`'s `offWeights`/
`defWeights` -- `RapmUtils.test.ts`'s own `tidyResults` helper for
this function has a visibly different shape, see the classification map
in `tests/fixtures/hoop_explorer/README.md`). This port still
materializes both output vectors as `numpy.ndarray` for consistency
with `calc_player_weights` at the same dict -> array boundary --
the ridge-regression solve consumes both as arrays regardless of
the upstream distinction.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `field` | `str` |  | The stat suffix to read off each lineup, e.g. `"adj_ppp"` (read as `{prefix}_{field}`, e.g. `"off_adj_ppp"`). |
| `off_offset` | `float` |  | The D1-average offensive value for `field` (the regression's starting/baseline value on the RHS). |
| `def_offset` | `float` |  | The D1-average defensive value for `field`. |
| `ctx` | `RapmPlayerContext` |  | A `RapmPlayerContext`, e.g. from `build_player_context`. |
| `adaptive_correl_weights` | `list[float] \| None` | `None` | Optional per-player adaptive-correlation weights (index-aligned with `ctx["col_to_player"]`), used as the strong-prior blend fallback when `ctx["prior_info"] ["strong_weight"] < 0` -- see `_get_strong_weight`. |
| `use_old_val_if_possible` | `tuple[bool, bool]` | `(False, False)` | `(use_old_val_for_off, use_old_val_for_def)` -- whether to prefer each lineup/team stat's luck-adjusted `old_value` over its raw `value` when present. This is the luck-adjustment hook, an **inherited coverage gap**: the vendored oracle fixture has `old_value == value` on every field (via `insertOldValues`), so neither jest nor this port's replay test ever observes this flag change the resulting numbers -- only that passing it doesn't crash. See the module docstring's coverage-gap note. |

**Returns**

`[off_outputs, def_outputs]` -- two 1-D `numpy.ndarray` target vectors, index-aligned with `ctx["filtered_lineups"]("off"/"def")` (plus one extra element each when `ctx["unbias_weight"] > 0`, an "unbiasing observation" target -- always unreached in production, same as `calc_player_weights`'s extra row).

**Example**

```python
from sportsdataverse.mbb.mbb_rapm import calc_lineup_outputs

off_outputs, def_outputs = calc_lineup_outputs(
    "adj_ppp", 100.0, 100.0, ctx
)
print(off_outputs.shape)  # (num_off_lineups,)

# Luck-adjusted variant (reads ``old_value`` where present)

off_luck, def_luck = calc_lineup_outputs(
    "adj_ppp", 100.0, 100.0, ctx, use_old_val_if_possible=(True, True)
)
```

### calc_player_weights {#calc_player_weights}

`calc_player_weights(ctx: 'RapmPlayerContext') -> 'list[NDArray[np.float64]]'`

Build the off/def player-weight (design) matrices for the RAPM solve.

Faithful port of `RapmUtils.calcPlayerWeights` (`RapmUtils.ts:544-595`).
One row per (filtered) lineup, one column per remaining player; each
filled cell is `sqrt(lineup_possessions / total_side_possessions)` --
the possession-weighted design-matrix entry the ridge regression solves against. This is the first function in the module where a
`dict`-shaped `RapmPlayerContext` gets materialized into a
`numpy.ndarray` -- see the module docstring's "dict -> `numpy.ndarray`
boundary" note.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `ctx` | `RapmPlayerContext` |  | A `RapmPlayerContext`, e.g. from `build_player_context`. |

**Returns**

`[off_weights, def_weights]` -- two `numpy.ndarray` matrices of shape `(num_{off,def}_lineups [+1 if ctx["unbias_weight"] > 0], ctx["num_players"])`. The optional extra row (only emitted when `ctx["unbias_weight"] > 0` -- always `0.0` in production per `build_player_context`'s hardcoded local, but settable directly on the returned context dict, as the oracle test does) holds each column's `unbias_weight`-scaled sum-of-squares, an "unbiasing observation" row (`RapmUtils.ts:578-593`).

**Example**

```python
from sportsdataverse.mbb.mbb_rapm import calc_player_weights

off_weights, def_weights = calc_player_weights(ctx)
print(off_weights.shape)  # (num_off_lineups, num_players)
```

### calc_slow_pseudo_inverse {#calc_slow_pseudo_inverse}

`calc_slow_pseudo_inverse(player_weight_matrix: 'NDArray[np.float64]', ridge_lambda: 'float', ctx: 'RapmPlayerContext') -> 'NDArray[np.float64]'`

Per-parameter variance terms for the ridge-regression standard errors.

Faithful port of the private `RapmUtils.calcSlowPseudoInverse`
(`RapmUtils.ts:1544-1557`): the same `(XᵀX + ridge_lambda·I)⁻¹` as
`slow_regression`'s `bottomInv`, but this function returns the
square root of its diagonal instead of the full solver matrix -- the
`paramErrs` term consumed by the standard-error formula (see
`calculate_sd_rapm`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `player_weight_matrix` | `NDArray[float64]` |  | The off/def design matrix, same shape as `slow_regression`'s. |
| `ridge_lambda` | `float` |  | The Tikhonov regularization strength (must match the `ridge_lambda` used to build the corresponding `slow_regression` solver, for the SEs to be meaningful). |
| `ctx` | `RapmPlayerContext` |  | A `RapmPlayerContext` -- only `ctx["num_players"]` is read. |

**Returns**

A length-`num_players` array, `sqrt(diag((XᵀX + λI)⁻¹))`.

**Example**

```python
from sportsdataverse.mbb.mbb_rapm import calc_slow_pseudo_inverse

param_errs = calc_slow_pseudo_inverse(x, 1.0, ctx)
```

### calculate_predicted_out {#calculate_predicted_out}

`calculate_predicted_out(player_weight_matrix: 'NDArray[np.float64]', regressed_players: 'list[float]', ctx: 'RapmPlayerContext') -> 'NDArray[np.float64]'`

Predict per-lineup outputs from fitted per-player RAPM values.

Faithful port of `RapmUtils.calculatePredictedOut` (`RapmUtils.ts:1559-1567`).
`ctx` is accepted for signature parity with the TS source but unused in
the body (ported verbatim -- upstream's own `ctx` param is likewise
dead in this function).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `player_weight_matrix` | `NDArray[float64]` |  | The off/def design matrix, shape `(num_lineups, num_players)`. |
| `regressed_players` | `list[float]` |  | The fitted per-player values (e.g. the final, strong-prior-blended RAPM from the `pickRidgeRegression`, or a raw `calculate_rapm` output), length `num_players`. |
| `ctx` | `RapmPlayerContext` |  | A `RapmPlayerContext` (unused). |

**Returns**

The predicted per-lineup value, length `num_lineups` -- feed into `calculate_residual_error` alongside the actual lineup outputs.

**Example**

```python
from sportsdataverse.mbb.mbb_rapm import calculate_predicted_out

predicted = calculate_predicted_out(x, [0.875, 1.375], ctx)
```

### calculate_rapm {#calculate_rapm}

`calculate_rapm(regression_matrix: 'NDArray[np.float64]', player_outputs: 'list[float]') -> 'NDArray[np.float64]'`

Apply a regression solver matrix to a target-outputs vector.

Faithful port of `RapmUtils.calculateRapm` (`RapmUtils.ts:772-775`).
Note the TS signature carries no `ctx` parameter (unlike its solve-layer
siblings) -- ported verbatim, param-for-param.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `regression_matrix` | `NDArray[float64]` |  | The `(num_players, num_lineups)` solver from `slow_regression`. |
| `player_outputs` | `list[float]` |  | The per-lineup target vector, length `num_lineups` (e.g. `calc_lineup_outputs`'s `off_outputs`/`def_outputs`). |

**Returns**

The per-player RAPM estimate, length `num_players`.

**Example**

```python
from sportsdataverse.mbb.mbb_rapm import calculate_rapm

rapm = calculate_rapm(solver, [1.0, 2.0, 3.0])
print(rapm.shape)  # (num_players,)
```

### calculate_residual_error {#calculate_residual_error}

`calculate_residual_error(player_outs: 'list[float]', regressed_outs: 'list[float]', ctx: 'RapmPlayerContext') -> 'float'`

Sum of squared residuals between actual and predicted lineup outputs.

Faithful port of `RapmUtils.calculateResidualError` (`RapmUtils.ts:1569-1579`).
`ctx` is accepted for signature parity but unused in the body (dead
upstream too).

**NaN/shape regime (landmine 7):** TS zips the two arrays via lodash
.zip` (pads the shorter side with `undefined`, so a length
mismatch silently contributes `NaN` to the running sum via
`undefined - number`) then reduces with plain `+`. This port instead
subtracts the two as `numpy` arrays: a length mismatch **raises**
`ValueError` (numpy broadcast rules), rather than the TS silent-NaN
behavior -- not reachable via either language's own call sites (both
arguments are always index-aligned to the same lineup count in
production), so this is a divergence in dead territory, not a fixed bug.
A `NaN` *value already present* inside either input (as opposed to a
length mismatch) propagates through the `numpy` subtraction/sum
exactly as it would through the JS arithmetic (both regimes:
numpy-propagate).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `player_outs` | `list[float]` |  | The actual per-lineup target values (e.g. `calc_lineup_outputs`'s output). |
| `regressed_outs` | `list[float]` |  | The predicted per-lineup values (e.g. `calculate_predicted_out`'s output). |
| `ctx` | `RapmPlayerContext` |  | A `RapmPlayerContext` (unused). |

**Returns**

`sum((player_outs[i] - regressed_outs[i]) ** 2)` -- the `errSq` term consumed by `calculate_sd_rapm`.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `player_outs` and `regressed_outs` have different lengths -- see landmine 7 above. |

**Example**

```python
from sportsdataverse.mbb.mbb_rapm import calculate_residual_error

err_sq = calculate_residual_error([1.0, 2.0, 3.0], [0.875, 1.375, 2.25], ctx)
```

### calculate_sd_rapm {#calculate_sd_rapm}

`calculate_sd_rapm(param_errs: 'NDArray[np.float64]', err_sq: 'float', num_lineups: 'int', num_players: 'int') -> 'NDArray[np.float64]'`

Per-player RAPM standard errors.

Faithful port of the inline `sdRapm` computation in
`RapmUtils.pickRidgeRegression` (`RapmUtils.ts:1373-1390`, not itself
a named TS function -- promoted to a standalone, independently testable
helper here since the brief calls out the formula explicitly).
Cites [arXiv:1509.09169](https://arxiv.org/pdf/1509.09169.pdf).

**Two NaN/error regimes (landmines 8-9):**

8. `dof_inv = 1.0 / (num_lineups - num_players)` -- if
   `num_lineups == num_players` exactly, JS silently produces
   `Infinity` (float division by zero); this port instead **raises**
   `ZeroDivisionError` (Python float division by zero), matching this
   module's already-established landmine-2 convention (unguarded
   division, Python-raises vs JS-Infinity/NaN). Not reachable via the
   oracle fixtures (`num_off_lineups`/`num_def_lineups` always
   comfortably exceed `num_players` there).
9. `sqrt(sqrt(param_errs) * err_sq * dof_inv)` -- a negative
   `param_errs` entry (only possible if `XᵀX + λI` isn't actually
   positive-definite, e.g. `ridge_lambda < 0`) silently
   **numpy-propagates** to `NaN` (matching JS `Math.sqrt(negative)
   -> NaN`, with a `RuntimeWarning` rather than a raise) -- both
   language regimes agree here, unlike landmine 8.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `param_errs` | `NDArray[float64]` |  | Per-player variance terms from `calc_slow_pseudo_inverse`, length `num_players`. |
| `err_sq` | `float` |  | The residual sum of squares from `calculate_residual_error`. |
| `num_lineups` | `int` |  | `ctx["num_off_lineups"]` or `ctx["num_def_lineups"]` (whichever side `param_errs`/`err_sq` were computed for). |
| `num_players` | `int` |  | `ctx["num_players"]`. |

**Returns**

A length-`num_players` array of per-player RAPM standard errors.

**Raises**

| Exception | Description |
|---|---|
| `ZeroDivisionError` | If `num_lineups == num_players` -- see landmine 8 above. |

**Example**

```python
from sportsdataverse.mbb.mbb_rapm import calculate_sd_rapm

sd_rapm = calculate_sd_rapm(param_errs, err_sq, num_lineups=3, num_players=2)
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

### fit_shrinkage_k {#fit_shrinkage_k}

`fit_shrinkage_k(scored: 'pl.DataFrame', *, seed: 'int' = 0) -> 'float'`

Fit the talent shrinkage `k` split-half (see module docstring).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `scored` | `DataFrame` |  | `mbb_shot_quality` output. |
| `seed` | `int` | `0` | Split seed (deterministic fit). |

**Returns**

The `k` in `[1, 5000]` minimizing `talent_split_mse`.

**Example**

```python
from sportsdataverse.mbb.mbb_shooter_talent import fit_shrinkage_k
k = fit_shrinkage_k(scored)
```

### get_constants {#get_constants}

`get_constants(league: 'str') -> 'LeagueConstants'`

Return the `LeagueConstants` for a league.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `league` | `str` |  | Either `"mens"` or `"womens"`. |

**Returns**

The league's `LeagueConstants`.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league` is not a known key of `LEAGUE_CONSTANTS`. |

**Example**

```python
from sportsdataverse.mbb.mbb_prediction_constants import get_constants
get_constants("mens").hfa
```

### get_player_value_constants {#get_player_value_constants}

`get_player_value_constants(league: 'str') -> 'PlayerValueConstants'`

Return the `PlayerValueConstants` for a league.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `league` | `str` |  | `"mens"` or `"womens"`. |

**Returns**

The league's `PlayerValueConstants`.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league` is not a known key. |

**Example**

```python
from sportsdataverse.mbb.mbb_player_value_constants import get_player_value_constants
get_player_value_constants("mens").bundle_prefix
```

### in_game_features {#in_game_features}

`in_game_features(pbp: 'pl.DataFrame', pregame_home_prob: 'float') -> 'pl.DataFrame'`

Per-play in-game win-probability features from a `load_mbb_pbp` frame.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | Play-by-play frame with `start_game_seconds_remaining`, `home_score`, `away_score`, `team_id` (event team), `home_team_id`, `type_text`, `scoring_play` and `shooting_play` (the `load_mbb_pbp` schema), in play order. |
| `pregame_home_prob` | `float` |  | The pregame home win probability (e.g. from `win_prob_from_margin`), encoded as a constant logit column. Clipped to `[1e-6, 1 - 1e-6]` so a saturated CDF (exact 0/1) cannot crash the logit. |

**Returns**

One row per input play: `score_diff` (home - away), `sec_left` (clipped at 0 -- overtime plays count as 0 seconds left; the game page gives overtime plays the period clock first), `sqrt_sec_left`, `pregame_logit`, `home_has_ball` (`Int8`; the event team is the home team; dead-ball / unknown-team plays are 0), `margin_per_sqrt_sec` (`score_diff / sqrt(sec_left + 1)`), `sqrt_sec_left_60` (`sqrt(max(sec_left, 60))`) and `home_possession` (`Int8`: who has the ball after the play, `1` home, `-1` away, `0` unknown; `0` on every row when `type_text`, `scoring_play` or `shooting_play` is missing). The NBA / WNBA columns (`sportsdataverse.nba.nba_game_predict.in_game_features`) plus `home_possession`, which the college model reads in place of `home_has_ball` (the event team of a made basket gives up the ball).

| col_name | type | description |
|---|---|---|
| `score_diff` | Float64 | Home score minus away score at the play. On shootout plays (e.g., NHL) it is forced to 0 so every shootout row reads as tied. |
| `sec_left` | Float64 |  |
| `sqrt_sec_left` | Float64 |  |
| `pregame_logit` | Float64 | Log-odds, log(p / (1 - p)), of the pregame home win probability supplied to the feature builder. It is the same constant on every play as a pregame anchor feature. |
| `home_has_ball` | Int64 |  |
| `margin_per_sqrt_sec` | Float64 | Score margin over the time left, score_diff / sqrt(sec_left + 1): a fixed lead grows as the clock runs down. The basketball in-game boosters read the final minute only through this column. |
| `sqrt_sec_left_60` | Float64 | Square root of the seconds left, floored at one minute (sqrt(max(sec_left, 60))): the clock the basketball in-game boosters read outside the final minute. |
| `home_possession` | Int8 | Who has the ball after the play: 1 home, -1 away, 0 unknown. A rebound or steal gives the ball to the play's team, a made field goal or turnover to the other team, and a free throw to the other team only when it ends the trip (after a same-team free throw or made field goal; otherwise the shooter keeps it); a missed field goal, jump ball, dead-ball rebound, period end or game end makes it unknown, and other plays keep it. A play with no team (null or 0) sets no side. College only: the college in-game boosters read it in place of home_has_ball. 0 on every row without type_text, scoring_play and shooting_play. |

**Example**

```python
from sportsdataverse.mbb.mbb_game_predict import in_game_features
from sportsdataverse.mbb.mbb_loaders import load_mbb_pbp
pbp = load_mbb_pbp([2024]).filter(pl.col("game_id") == 401638643)
feats = in_game_features(pbp, 0.62)
```

### inject_rapm_into_players {#inject_rapm_into_players}

`inject_rapm_into_players(players: 'list[PlayerOnOffStats]', off_rapm_input: 'RapmProcessingInputs', def_rapm_input: 'RapmProcessingInputs', stats_averages: 'PureStatSet', ctx: 'RapmPlayerContext', adaptive_correl_weights: 'list[float] | None', read_value_keys: 'tuple[ValueKey, ValueKey]' = ('value', 'value'), write_value_key: 'ValueKey' = 'value') -> 'None'`

Write `pick_ridge_regression`'s RAPM predictions back onto each player.

Faithful port of `RapmUtils.injectRapmIntoPlayers` (`RapmUtils.ts:781-916`).
For every `onOffReportReplacement` field (minus the possession/title/
separator/`adj_opp` housekeeping keys -- see landmine 11 for the exact,
faithfully-ported omit-key quirk), re-derives that field's off/def target
vectors via `calc_lineup_outputs`, applies each side's
`calculate_rapm` solver, blends in the strong prior (mirroring
`pick_ridge_regression`'s own blend, except for `adj_ppp` which
reuses `off_rapm_input["rapm_adj_ppp"]`/`def_rapm_input["rapm_adj_ppp"]`
directly rather than recomputing), then writes `{playerId}.rapm[field]
= {write_value_key: result, "override": ...}` onto every player not in
`ctx["removed_players"]`.

**NOTE (upstream comment, verbatim): when `write_value_key ==
"old_value"`, this must be called *after* an initial `write_value_key
== "value"` call on the same `players` list** -- the `old_value`
pass .merge`s (`_lodash_merge`) its results into each player's
*existing* `rapm` dict rather than replacing it, so a player's
`rapm["field"]` ends up carrying both a `value` (from the first
call) and an `old_value` (from the second) side by side.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `players` | `list[PlayerOnOffStats]` |  | The players to write RAPM results onto (mutated in place -- each qualifying player gets a `"rapm"` key set/merged). |
| `off_rapm_input` | `RapmProcessingInputs` |  | `pick_ridge_regression`'s offensive output. |
| `def_rapm_input` | `RapmProcessingInputs` |  | `pick_ridge_regression`'s defensive output. |
| `stats_averages` | `PureStatSet` |  | League/context average stat set -- consulted for each field's off/def offset before `ctx["team_info"]`. |
| `ctx` | `RapmPlayerContext` |  | A `RapmPlayerContext` (the same one `pick_ridge_regression` was called with). |
| `adaptive_correl_weights` | `list[float] \| None` |  | Optional per-player adaptive-correlation weights, forwarded to `calc_lineup_outputs` / `_get_strong_weight` exactly as `pick_ridge_regression` does. |
| `read_value_keys` | `tuple[ValueKey, ValueKey]` | `('value', 'value')` | `(off_key, def_key)` -- which key (`"value"`/`"old_value"`) to prefer when reading `stats_averages`/`ctx["team_info"]` offsets and when calling `calc_lineup_outputs` (forwarded as its `use_old_val_if_possible` flag). |
| `write_value_key` | `ValueKey` | `'value'` | `"value"` or `"old_value"` -- which key each written field carries its result under. |

**Raises**

| Exception | Description |
|---|---|
| `TypeError` | If a player in `players` is absent from both `ctx["removed_players"]` and `ctx["player_to_col"]` -- see landmine 12 (a Python-vs-JS divergence in genuinely dead territory for the oracle). |

**Example**

```python
from sportsdataverse.mbb.mbb_rapm import inject_rapm_into_players

inject_rapm_into_players(players, off_results, def_results, {}, ctx, None)
print(players[0]["rapm"]["off_adj_ppp"])  # {"value": ..., "override": None}

# Luck-adjusted two-call sequence (``"value"`` first, THEN ``"old_value"``)

inject_rapm_into_players(
    players, off_results, def_results, {}, ctx, None, ("value", "old_value"), "value"
)
inject_rapm_into_players(
    players, off_results, def_results, {}, ctx, None, ("old_value", "old_value"), "old_value"
)
```

### kmeans_fit {#kmeans_fit}

`kmeans_fit(X: 'np.ndarray', k: 'int', seed: 'int', n_init: 'int' = 10, max_iter: 'int' = 100) -> "'tuple[np.ndarray, np.ndarray]'"`

Seeded Lloyd's KMeans, best-of-`n_init` by inertia.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `X` | `ndarray` |  | Feature matrix `(n, d)` (standardize first). |
| `k` | `int` |  | Number of clusters. |
| `seed` | `int` |  | RNG seed (deterministic output). |
| `n_init` | `int` | `10` | Independent restarts. |
| `max_iter` | `int` | `100` | Lloyd iterations per restart. |

**Returns**

`(centers[k, d], labels[n])`.

**Example**

```python
centers, labels = kmeans_fit(Z, k=8, seed=0)
```

### laplacian_adj_em {#laplacian_adj_em}

`laplacian_adj_em(team: 'np.ndarray', opp: 'np.ndarray', margin: 'np.ndarray', n: 'int') -> 'tuple[np.ndarray, np.ndarray]'`

AdjEM of every team from the graph-Laplacian form of the fixed point.

With `margin = off_eff - def_eff - home_term` per (game, team) row, the fixed
point `adj_em_t = mean(margin + adj_em_opp)` is `L @ adj_em = b` with `L` the
schedule graph's Laplacian (games per team on the diagonal, minus games against each
opponent off it) and `b` each team's summed margins. `L` is singular once per
connected group of teams; each group's level is pinned at a games-weighted mean of zero,
where the fixed point leaves it when every game has its two mirrored rows (a group that
splits into two sides, such as two teams that only played each other, makes the fixed point
oscillate; this route still returns the pinned solution).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `team` | `ndarray` |  | Row team index (0..n-1). |
| `opp` | `ndarray` |  | Row opponent index. |
| `margin` | `ndarray` |  | `off_eff - def_eff - home_term` per row. |
| `n` | `int` |  | Number of teams. |

**Returns**

`(adj_em, played)`: AdjEM per team, and a mask of the teams with a game (a team with none gets 0 and `played` False).

### load_artifact {#load_artifact}

`load_artifact(name: 'str') -> 'dict'`

Read a bundled player-value artifact (`mbb/models/<name>.json`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `name` | `str` |  | Artifact stem, e.g. `"mbb_box_bpm"`. |

**Returns**

The parsed JSON dict.

**Example**

```python
from sportsdataverse.mbb.mbb_player_value_constants import load_artifact
art = load_artifact("mbb_box_bpm")
```

### load_preseason_prior {#load_preseason_prior}

`load_preseason_prior(season: 'int', schedule: 'pl.DataFrame', *, league: 'str' = 'mens') -> 'pl.DataFrame'`

The preseason prior for `season` from the previous season's released schedule and team box.

`sportsdataverse.mbb.mbb_college_season.season_prior` over the previous season's
release, for this season's Division I teams: the prior the season sim blends in
(`~sportsdataverse.mbb.mbb_prediction_constants.PRESEASON_PRIOR`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int` |  | The season being rated. |
| `schedule` | `DataFrame` |  | That season's ESPN schedule (`load_mbb_schedule` / `load_wbb_schedule` rows); its Division I teams get a prior. |
| `league` | `str` | `'mens'` | `"mens"` / `"womens"`. |

**Returns**

`PRIOR_SCHEMA` rows, empty when the previous season is not released (no prior).

| col_name | type | description |
|---|---|---|
| `season` | Int64 | The season the prior is for (named by its end year). |
| `team_id` | String | ESPN team id of a Division I team this season. |
| `off_dev` | Float64 | The prior's offense, points per 100 possessions above the prior season's league average; last season's final AdjO deviation times the regression factor, or half the new-team default for a program new to Division I. |
| `def_dev` | Float64 | The prior's defense, points per 100 allowed above the prior season's league average (lower is better); last season's final AdjD deviation times the regression factor, or minus half the new-team default. |
| `prior_avg` | Float64 | The prior season's league-average efficiency, the ratings' baseline before this season has a game. |
| `new_team` | Boolean | True when the team was not Division I last season and starts at the new-team quantile of last season's AdjEM. |

**Example**

```python
from sportsdataverse.mbb.mbb_loaders import load_mbb_schedule
from sportsdataverse.mbb.mbb_team_ratings import load_preseason_prior
prior = load_preseason_prior(2026, load_mbb_schedule([2026]))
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

### logistic_fit {#logistic_fit}

`logistic_fit(X: 'np.ndarray', y: 'np.ndarray', lam: 'float' = 1.0) -> 'np.ndarray'`

L2-penalized logistic regression via L-BFGS (intercept unpenalized).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `X` | `ndarray` |  | Feature matrix `(n, d)`. |
| `y` | `ndarray` |  | Binary outcomes (0/1). |
| `lam` | `float` | `1.0` | L2 penalty on the non-intercept coefficients. |

**Returns**

Coefficient vector of length `d + 1` (intercept first).

**Example**

```python
coef = logistic_fit(X, drafted, lam=1.0)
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

### main_schedule_group {#main_schedule_group}

`main_schedule_group(game_eff: 'pl.DataFrame') -> 'pl.DataFrame'`

Each season's games among its largest group of teams linked by the schedule.

Teams with no chain of games to the rest (a few small schools in a full season, most of the field
in its first days) have no rating on the same scale, and `adjustment_ledger` refuses a
season that holds them. A game always lies inside one group, so the teams kept keep all of theirs.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_eff` | `DataFrame` |  | Output of `~sportsdataverse.mbb.mbb_team_ratings.raw_game_efficiency`. |

**Returns**

`game_eff` without the rows of the smaller groups, in its original order. Groups of equal size are broken by the lowest `team_id`.

**Example**

```python
from sportsdataverse.mbb.mbb_adjustment_ledger import adjustment_ledger, main_schedule_group
from sportsdataverse.mbb.mbb_team_ratings import raw_game_efficiency
ledger = adjustment_ledger(main_schedule_group(raw_game_efficiency(sched, box)))
```

### mbb_adjustment_ledger {#mbb_adjustment_ledger}

`mbb_adjustment_ledger(seasons: 'int | list[int]', *, league: 'str' = 'mens', loo: 'bool' = True, main_group: 'bool' = False, team_names: 'bool' = False, return_as_pandas: 'bool' = False) -> 'Union[pl.DataFrame, pd.DataFrame]'`

Load a season's schedule and team box and build its `adjustment_ledger`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | A season (e.g. `2025` = 2024-25) or list of seasons. |
| `league` | `str` | `'mens'` | `"mens"` / `"womens"`. |
| `loo` | `bool` | `True` | Fill `loo_influence` (a few seconds per men's season). |
| `main_group` | `bool` | `False` | Rate only each season's main schedule group (`main_schedule_group`). Some seasons hold a few teams with no schedule link to the rest and raise without it. |
| `team_names` | `bool` | `False` | Append the display names `team` and `opponent` from the schedule. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per (season, game_id, team_id) in `LEDGER_SCHEMA`, plus `team` and `opponent` with `team_names=True` (null where the schedule has no name).

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (2025 = 2024-25). |
| `game_id` | String | ESPN game id (text). |
| `date` | Date | Calendar day the game was played (ESPN's game_date), the key an as-of cutoff compares against. |
| `team_id` | String | ESPN team id (text) of the team this row describes. |
| `opp_team_id` | String | ESPN team id (text) of its opponent. |
| `is_home` | Boolean | True when the team is the home side. |
| `neutral_site` | Boolean | True for a neutral-site game (no home edge). |
| `poss` | Float64 | Possessions in the game (box estimate averaged over both teams). |
| `off_eff` | Float64 | Points scored per 100 possessions in the game. |
| `def_eff` | Float64 | Points allowed per 100 possessions in the game. |
| `league_avg` | Float64 | The season's mean off_eff over every game row: the solver's baseline. |
| `home_term` | Float64 | Home edge on the net rating for this row: +hfa at home, -hfa away, 0 neutral (split +-hfa/2 between the offense and defense terms). |
| `opp_adj_o` | Float64 | The opponent's season adjusted offensive efficiency (adj_o) at the fixed point. |
| `opp_adj_d` | Float64 | The opponent's season adjusted defensive efficiency (adj_d) at the fixed point. |
| `opp_adj_em` | Float64 | The opponent's season adjusted efficiency margin (adj_em). |
| `game_adj_o` | Float64 | The game's offensive term: off_eff - (opp_adj_d - league_avg) - home_term / 2. The team's adj_o is the mean of these over its games. |
| `game_adj_d` | Float64 | The game's defensive term: def_eff - (opp_adj_o - league_avg) + home_term / 2. The team's adj_d is the mean over its games. |
| `game_adj_em` | Float64 | game_adj_o - game_adj_d = (off_eff - def_eff) + opp_adj_em - home_term: the game's term in the season adj_em. |
| `games` | Int64 | The team's games in the season (the solver's count). |
| `weight` | Float64 | The game's weight in the team's season rating: 1 / games. |
| `contribution_o` | Float64 | game_adj_o * weight: per team these sum to adj_o (to 1e-6). |
| `contribution_d` | Float64 | game_adj_d * weight: per team these sum to adj_d (to 1e-6). |
| `contribution_em` | Float64 | game_adj_em * weight: per team these sum to adj_em (to 1e-6). |
| `adj_o` | Float64 | The team's season adjusted offensive efficiency (no preseason prior), solved to 1e-12; mbb_team_ratings stops at 1e-4, so it can differ by about 4e-4. |
| `adj_d` | Float64 | The team's season adjusted defensive efficiency (no preseason prior), on the same basis as adj_o (lower is better). |
| `adj_em` | Float64 | adj_o - adj_d: the team's season adjusted efficiency margin. |
| `loo_influence` | Float64 | How far the team's adj_em would move without this game: adj_em minus the adj_em of a rerun without it (exact, from the graph-Laplacian form). Null for a team whose only game it is. |

**Example**

```python
from sportsdataverse.mbb.mbb_adjustment_ledger import mbb_adjustment_ledger
ledger = mbb_adjustment_ledger(2025, team_names=True)
ledger.filter(pl.col("team_id") == "248").sort("loo_influence")

# The published tables, already built

from sportsdataverse.mbb import load_mbb_team_adjustment_ledger
ledger = load_mbb_team_adjustment_ledger(2025)
```

### mbb_box_bpm {#mbb_box_bpm}

`mbb_box_bpm(seasons: "'Union[int, list[int]]'", *, league: 'str' = 'mens', return_as_pandas: 'bool' = False) -> "'Union[pl.DataFrame, pd.DataFrame]'"`

Per-player-season box Plus/Minus (offense, defense, total).

Aggregates the season's player boxscores, scores the per-100 features
through the bundled team-constrained coefficients, and applies the BPM
team adjustment so each team's minutes-weighted player scores sum to its
adjusted efficiency margin (points per 100 possessions above league
average; positive = good on both ends).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `Union[int, list[int]]` |  | A season (e.g. `2025`) or list of seasons. |
| `league` | `str` | `'mens'` | `"mens"` or `"womens"` (selects the bundled artifact). |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per (player_id, season, team_id): `player_id:Utf8, player, season, team_id:Utf8, min, box_obpm, box_dbpm, box_bpm`. Empty input returns the schema with zero rows.

| col_name | type | description |
|---|---|---|
| `player_id` | String | Unique player identifier. |
| `player` | String | Player name. |
| `season` | Int64 | Season year. |
| `team_id` | String | Unique team identifier. |
| `min` | Float64 | Minutes played. |
| `box_obpm` | Float64 | Offensive box Plus/Minus: estimated points per 100 possessions the player adds on offense above league average. It is computed from the player's season per-100 box-score rates scored through bundled coefficients, then shifted by a uniform team constant. That constant makes the team's minutes-weighted player scores sum to its adjusted offensive efficiency above the season mean. |
| `box_dbpm` | Float64 | Defensive box Plus/Minus: estimated points per 100 possessions the player saves on defense relative to league average, with positive meaning better defense. It is the player's box-score-model score plus a team constant. That constant makes the minutes-weighted team sum equal the team's adjusted defensive efficiency edge over the season mean. |
| `box_bpm` | Float64 | Total box Plus/Minus: the sum of box_obpm and box_dbpm, in points per 100 possessions above league average (positive = good). Rows are sorted by this value within each season. |

**Example**

```python
from sportsdataverse.mbb import mbb_box_bpm
bpm = mbb_box_bpm(2025)

# Pipeline next step (one line)

bpm.filter(pl.col("min") >= 400).sort("box_bpm", descending=True).head(15)
```

### mbb_bracket_sim {#mbb_bracket_sim}

`mbb_bracket_sim(seeded_field: 'pl.DataFrame', ratings: 'pl.DataFrame', *, n_sims: 'int' = 10000, seed: 'int' = 0, league: 'str' = 'mens', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Single-elimination Monte Carlo over a bracket-ordered field.

Rows of `seeded_field` are bracket slots: adjacent rows meet in round 1
and winners of adjacent games meet next round (the standard fold). All
games are neutral-site. Round columns are named from the END of a 64-team
bracket (`champion` back to `reach_r32`); with a smaller field the
early columns are 1.0 for everyone (trivially reached).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seeded_field` | `DataFrame` |  | Bracket-ordered rows with `team_id` (and typically `seed` for reference). |
| `ratings` | `DataFrame` |  | One row per team: `team_id, adj_em`. |
| `n_sims` | `int` | `10000` | Number of simulated brackets. |
| `seed` | `int` | `0` | Seed for `numpy.random.default_rng`. |
| `league` | `str` | `'mens'` | `"mens"` or `"womens"`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per field team: `team_id, seed?, reach_r32, reach_s16, reach_e8, reach_f4, reach_final, champion` (probabilities).

No returns table is published for this function: no capture: it needs a bracket-ordered field whose size is a power of two, and no package function returns one.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If the field size is not a power of two. |
| `KeyError` | If a field team is missing from `ratings`. |

**Example**

```python
from sportsdataverse.mbb.mbb_season_sim import mbb_bracket_sim
odds = mbb_bracket_sim(field_64, ratings, n_sims=20000, seed=42)
```

### mbb_draft_projection {#mbb_draft_projection}

`mbb_draft_projection(seasons: "'Union[int, list[int]]'", *, league: 'str' = 'mens', return_as_pandas: 'bool' = False) -> "'Union[pl.DataFrame, pd.DataFrame]'"`

Draft probability, projected pick, and pro tier per player-season.

`draft_prob` is the probability of being selected in the draft
immediately following the college season; `projected_pick` is the
expected overall pick conditional on being drafted (lower = better);
`pro_tier` buckets the pick through the bundled tier edges.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `Union[int, list[int]]` |  | A season (e.g. `2025`, feeding the June 2025 draft) or list of seasons. |
| `league` | `str` | `'mens'` | `"mens"` or `"womens"` (selects the bundled artifact; womens = WNBA draft). |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per qualifying player-season: `player_id:Utf8, player, season, team_id:Utf8, draft_prob, projected_pick, pro_tier`. Empty input returns the schema with zero rows.

| col_name | type | description |
|---|---|---|
| `player_id` | String | Unique player identifier. |
| `player` | String | Player name. |
| `season` | Int64 | Season year. |
| `team_id` | String | Unique team identifier. |
| `draft_prob` | Float64 | Modeled probability (0 to 1) that the player is selected in the draft immediately following this college season, from a logistic model on the player's season box-score profile. |
| `projected_pick` | Float64 | Expected overall draft pick conditional on being drafted, floored at 1; lower is better. |
| `pro_tier` | String | Projected professional tier label, assigned by bucketing projected_pick through the bundled model's tier edges. |

**Example**

```python
from sportsdataverse.mbb import mbb_draft_projection
board = mbb_draft_projection(2025)

# Pipeline next step (one line)

board.sort("draft_prob", descending=True).head(30)
```

### mbb_in_game_win_prob {#mbb_in_game_win_prob}

`mbb_in_game_win_prob(pbp: 'pl.DataFrame', pregame_home_prob: 'float', *, league: 'str' = 'mens', return_as_pandas: 'bool' = False) -> 'Union[pl.DataFrame, pd.DataFrame]'`

Per-play home win probability from the bundled in-game model.

Scores `in_game_features` through the committed artifact
(`sportsdataverse/mbb/models/mbb_in_game_wp.ubj` men's,
`wbb_in_game_wp.ubj` women's): a shallow monotone-constrained xgboost
booster fit by `tools/models/mbb_prediction/train_in_game_wp.py` on
2022, 2023 and 2025, held out on 2026 (2024, the pregame constants' fit
season and the confirmation season, is in neither). It is the NBA / WNBA model's contract, except that
the college booster reads `home_possession` (who has the ball) in place of `home_has_ball`: within
the final minute the clock reaches the model only through
`margin_per_sqrt_sec`, so at a fixed lead and possession the probability moves toward
the leader as time runs out. This is the raw model output: it never
applies the game result (`nba_game_page.score_win_prob` settles a
finished game's last play).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | Play-by-play for ONE game in the `load_mbb_pbp` schema (`start_game_seconds_remaining`, `home_score`, `away_score`, `team_id`, `home_team_id`, `type_text`, `scoring_play`, `shooting_play`), in play order. Without any of the three play columns `home_possession` is 0 (unknown) on every row, with a `UserWarning`. |
| `pregame_home_prob` | `float` |  | Pregame home win probability (e.g. from `win_prob_from_margin`). |
| `league` | `str` | `'mens'` | `"mens"` or `"womens"` (selects the bundled artifact). |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per play: the `in_game_features` columns plus `home_win_prob`.

| col_name | type | description |
|---|---|---|
| `score_diff` | Float64 | Home score minus away score on the play (home_score - away_score), stored as a float; positive values mean the home team leads. |
| `sec_left` | Float64 | Game seconds remaining at the start of the play (start_game_seconds_remaining), clipped at 0, so overtime plays count as 0 seconds left. |
| `sqrt_sec_left` | Float64 | Square root of sec_left, the game seconds remaining clipped at 0. |
| `pregame_logit` | Float64 | Log-odds of the pregame home win probability passed to the function, clipped to [1e-6, 1 - 1e-6] before the logit; the same constant on every row of the game. |
| `home_has_ball` | Int64 | Int flag that is 1 when the play's event team is the home team and 0 otherwise; dead-ball and unknown-team plays are 0. The college model reads home_possession in its place. |
| `margin_per_sqrt_sec` | Float64 | Score margin over the time left, score_diff / sqrt(sec_left + 1): a fixed lead grows as the clock runs down. The basketball in-game boosters read the final minute only through this column. |
| `sqrt_sec_left_60` | Float64 | Square root of the seconds left, floored at one minute (sqrt(max(sec_left, 60))): the clock the basketball in-game boosters read outside the final minute. |
| `home_possession` | Int8 | Who has the ball after the play: 1 home, -1 away, 0 unknown. A rebound or steal gives the ball to the play's team, a made field goal or turnover to the other team, and a free throw to the other team only when it ends the trip (after a same-team free throw or made field goal; otherwise the shooter keeps it); a missed field goal, jump ball, dead-ball rebound, period end or game end makes it unknown, and other plays keep it. A play with no team (null or 0) sets no side. College only: the college in-game boosters read it in place of home_has_ball. 0 on every row without type_text, scoring_play and shooting_play. |
| `home_win_prob` | Float64 | Model-estimated probability (0 to 1) that the home team wins, scored for each play by the bundled in-game model; this is raw model output and is not set to the final result on a finished game's last play. |

**Raises**

| Exception | Description |
|---|---|
| `ImportError` | If the bundled artifact is an xgboost tree (`.ubj`) and `xgboost` is not installed (`pip install sportsdataverse[models]`). |

**Example**

```python
import polars as pl
from sportsdataverse.mbb.mbb_game_predict import mbb_in_game_win_prob
from sportsdataverse.mbb.mbb_loaders import load_mbb_pbp
pbp = load_mbb_pbp([2024]).filter(pl.col("game_id") == 401638643)
wp = mbb_in_game_win_prob(pbp, 0.62)
```

### mbb_predict_games {#mbb_predict_games}

`mbb_predict_games(games: 'pl.DataFrame', ratings: 'pl.DataFrame', *, league: 'str' = 'mens', return_as_pandas: 'bool' = False) -> 'Union[pl.DataFrame, pd.DataFrame]'`

Vectorized pregame predictions for a schedule of games.

Joins the ratings frame twice (home / away) and applies the closed-form
`predict_margin` / `win_prob_from_margin` /
`predict_total` math column-wise.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `games` | `DataFrame` |  | One row per game with `game_id`, `home_team_id`, `away_team_id` and optionally `neutral_site` (missing column means every game is a true home game). ESPN's `home_id` / `away_id` (what the package schedules ship) are accepted, and the team ids are cast to the dtype of `ratings['team_id']` (an integer id becomes text, never through a float). |
| `ratings` | `DataFrame` |  | One row per team with `team_id, adj_o, adj_d, adj_em, adj_tempo` (the `mbb_team_ratings` output for one season / as-of date). Pass the whole league: the season's average tempo in `exp_total` is the mean of these ratings, weighted by `games` (without that column, or with fewer than five teams, the league constant). |
| `league` | `str` | `'mens'` | `"mens"` or `"womens"`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per input game (`home_team_id` / `away_team_id` in the ratings' id dtype, also when the input named them `home_id` / `away_id`): `game_id, home_team_id, away_team_id, exp_margin, home_win_prob, exp_total`. Games whose teams are missing from `ratings` carry nulls.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | Unique game identifier. |
| `home_team_id` | String | Unique identifier for the home team. |
| `away_team_id` | String | Unique identifier for the away team. |
| `exp_margin` | Float64 | Predicted home margin in points: the home-minus-away adj_em gap times the league's fitted scale, plus the home edge unless the game is at a neutral site. |
| `home_win_prob` | Float64 | Predicted chance the home team wins: the normal CDF of exp_margin over the league's margin standard deviation. |
| `exp_total` | Float64 | Predicted combined points: each side's adj_o averaged with the opponent's defense, times the expected possessions (adj_tempo of the two teams multiplied, over the season's average as of the ratings, times the average game length). |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a team id has no safe cast to `ratings['team_id']`'s dtype, or if `ratings` has duplicate `team_id` rows (e.g. multiple seasons passed at once). |

**Example**

```python
from sportsdataverse.mbb.mbb_game_predict import mbb_predict_games
from sportsdataverse.mbb.mbb_team_ratings import mbb_team_ratings
preds = mbb_predict_games(games, mbb_team_ratings([2024]))
```

### mbb_pregame_projections {#mbb_pregame_projections}

`mbb_pregame_projections(season: 'int', *, league: 'str' = 'mens', prior_games: 'float | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Rated pregame projection for every ESPN game of a college season, as of each game's date.

The number the game page's pregame card prints: the closed form on each team's adjusted
efficiency margin before the game, with the preseason prior blended in; see the module
docstring for the model and the as-of boundary.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int` |  | The season, named by the year it ends (`2027` is 2026-27). |
| `league` | `str` | `'mens'` | `"mens"` (MBB) or `"womens"` (WBB). |
| `prior_games` | `float \| None` | `None` | The prior's weight in games; `None` (default) takes the fitted weight (4 men, 3 women), `0` turns the blend off. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per game of the ESPN schedule release (scheduled games included): `season`, `game_id`, `game_date`, `as_of_date` (the ratings use completed games dated strictly before it), `home_team_id` / `away_team_id` (ESPN ids, Utf8, the `mbb_ratings` key), `neutral_site`, each side's `rating` (AdjEM with the prior), `rank` (dense, 1 best), `games` and `rating_raw` (AdjEM without the prior), `prior_games`, `hfa` (points, 0 at a neutral site), `exp_home_margin` (points) and `rated_home_prob`.

| col_name | type | description |
|---|---|---|
| `season` | Int32 | Season, named by the year it ends (2027 is 2026-27; the WNBA season is its calendar year). |
| `game_id` | Int32 | ESPN game id (Int32). |
| `game_date` | Date | Game date (ESPN schedule). |
| `as_of_date` | Date | The ratings use the completed games dated strictly before this date: the game's date, or the day after the last completed game for a game not yet reached. |
| `home_team_id` | String | ESPN home team id (Utf8, the mbb_ratings / wbb_ratings team_id key). |
| `away_team_id` | String | ESPN away team id (Utf8). |
| `neutral_site` | Boolean | Neutral-site flag; a neutral game gets no home term. |
| `home_rating` | Float64 | Home team's adjusted efficiency margin before the game with the preseason prior blended in (AdjEM, points per 100 over an average opponent); its prior alone before its first game. |
| `away_rating` | Float64 | Away team's adjusted efficiency margin before the game, on the same basis. |
| `home_rank` | Int64 | Dense rank of home_rating among the teams rated as of the date (1 = best). |
| `away_rank` | Int64 | Dense rank of away_rating among the teams rated as of the date. |
| `home_games` | Int64 | Home team's games behind its rating (0 before its first game). |
| `away_games` | Int64 | Away team's games behind its rating. |
| `home_rating_raw` | Float64 | Home team's AdjEM before the game without the prior: the season-to-date mbb_ratings number. |
| `away_rating_raw` | Float64 | Away team's AdjEM before the game without the prior. |
| `prior_games` | Float64 | The preseason prior's weight in games (4 men, 3 women); 0 when the blend is off or the previous season is not released. |
| `hfa` | Float64 | Home-court term in points (the league's fitted hfa), 0 at a neutral site. |
| `exp_home_margin` | Float64 | Expected home margin in points, the producer's closed form on the two ratings (positive favors the home team). |
| `rated_home_prob` | Float64 | Pregame home win probability, Phi(k * exp_home_margin / margin_sd) with the league's fitted margin_sd and its pre-registered temperature k (PREGAME_PROB_CALIBRATION: 1.0 men, the closed form; 1.1603 women, fit on 2015-2020 and 2022-2025 and held out on 2026); null when a side has no rating. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league` is not `"mens"` or `"womens"`. |

**Example**

```python
from sportsdataverse.mbb.mbb_pregame_projection import mbb_pregame_projections
out = mbb_pregame_projections(2026)
out.select("game_id", "game_date", "exp_home_margin", "rated_home_prob").head()

# Women's, with no blend

mbb_pregame_projections(2026, league="womens", prior_games=0)
```
