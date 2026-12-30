---
title: "NBA — additional Python functions — Models and calculators: nba_expected–nba_predict"
sidebar_label: "Models and calculators: nba_expected–nba_predict"
sidebar_position: 17
description: "NBA — additional Python functions — Models and calculators: nba_expected–nba_predict — function reference in sdv-py, the SportsDataverse Python package."
---
# NBA — additional Python functions — Models and calculators: nba_expected–nba_predict

### nba_expected_turnovers {#nba_expected_turnovers}

`nba_expected_turnovers(season: 'str', *, league_id: 'str' = '00', base: 'pl.DataFrame | None' = None, player_mix: 'pl.DataFrame | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Expected TOV + residual ball-security skill from Synergy play-type mix.

`lg_to_rate_t` = poss-weighted league mean of `turnover_freq` for play
type `t`; `expected_tov = scale · Σ_t poss_t · lg_to_rate_t`;
`ball_security_skill = 100·(expected_tov − tov)/poss` (fewer turnovers
than expected ⇒ positive skill -- sign flipped vs. the foul-drawing model).

`scale = Σ actual tov / Σ raw type-mix estimate` is derived from the
fetched season itself (covers players below Synergy's per-type
classification threshold) so `Σ expected_tov ≡ Σ tov` holds exactly.
Swapping each player's own `turnover_freq` in for the league rate
reconstructs their real season TOV almost exactly (slope ~1.03, Spearman
~0.97 on the 2023-24 oracle corpus) -- confirming the column semantics are
correct. The *expected* (league-rate) version necessarily explains less
variance than *actual* (turnover-avoidance is a more individual,
less play-type-bound skill than foul-drawing), so its calibration slope
runs lower than model (3)'s -- see the oracle gate for the observed floor.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `str` |  | Season string, e.g. `"2023-24"`. |
| `league_id` | `str` | `'00'` | `"00"` NBA (default), `"10"` WNBA, `"20"` G-League. |
| `base` | `DataFrame \| None` | `None` | Injected `nba_stats_leaguedashplayerstats` (`Base` measure) frame: `player_id`, `tov`, `poss` (bypasses the live fetch). |
| `player_mix` | `DataFrame \| None` | `None` | Injected Synergy player-level offensive mix: `player_id`, `play_type`, `poss`, `turnover_freq`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per player: `player_id` (Int64), `poss`/`tov`/ `expected_tov`/`ball_security_skill` (Float64). Zero-row frame with this schema when the inputs are empty (sparse-coverage leagues never raise).

No returns table is published for this function: no capture: it reads stats.nba.com, which answers HTTP 403 to the datacenter IP the docs are built on; the function works from a residential IP.

**Example**

```python
from sportsdataverse.nba import nba_expected_turnovers
t = nba_expected_turnovers("2023-24")
print(t.sort("ball_security_skill", descending=True).head(10))

# Injected offline (oracle / test) path

t = nba_expected_turnovers("2023-24", base=base_df, player_mix=mix_df)

# Pipeline next step

t.filter(pl.col("poss") >= 200).sort("ball_security_skill", descending=True)
```

### nba_four_factor_rapm {#nba_four_factor_rapm}

`nba_four_factor_rapm(possessions: 'pl.DataFrame', *, alphas: 'np.ndarray | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Four-factor RAPM: four independent ridge fits (efg/ftr/orbd/tov) on the SAME design.

Each factor is regressed on the identical offense/defense design matrix,
differing only in the per-possession response (`_FACTOR_RESPONSES`).
Output mirrors the oracle's `RA_*__Off/__Def` layout. **DECISION 5/6/7**
govern the response definitions.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `possessions` | `DataFrame` |  | Possession+lineup frame carrying team-level `fg2m, fg3m, ftm, oreb, tov` and the ten lineup columns. Must also carry a `points` column -- `~sportsdataverse.nba.nba_rapm.build_rapm_design` (invoked internally) requires it unconditionally even though none of the four factor responses use it. `offense_team_id` is NOT required here (unlike `nba_la_rapm`): none of the four factor responses need the offense-only shooter join. |
| `alphas` | `ndarray \| None` | `None` | Optional RidgeCV alpha grid override, shared by all four factor fits. `None` (default) auto-selects `oracle_rapm_alphas` evaluated at the possession count -- the operative WP2 oracle schedule. |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of polars. |

**Returns**

Frame with `FOUR_FACTOR_SCHEMA` — `{factor}__off` / `{factor}__def` columns per factor, plus possession counts. Empty input → zero-row frame.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `efg__off` | Float64 | Offensive shooting RAPM: the player's estimated effect on his team's points from field goals, per 100 possessions, from a ridge regression; higher is better. It is fit on field-goal points, not on effective field-goal percentage itself. |
| `efg__def` | Float64 | Defensive shooting RAPM: the player's estimated effect on opponents' points from field goals, per 100 possessions, from a ridge regression, signed so that positive means the opponent scores fewer. It is fit on field-goal points, not on effective field-goal percentage itself. |
| `ftr__off` | Float64 | Offensive free-throw RAPM: the player's estimated effect on his team's made free throws, per 100 possessions, from a ridge regression; higher is better. It is fit on free throws made, not on free-throw rate (FTA/FGA). |
| `ftr__def` | Float64 | Defensive free-throw RAPM: the player's estimated effect on opponents' made free throws, per 100 possessions, from a ridge regression, signed so that positive means the opponent makes fewer. It is fit on free throws made, not on free-throw rate (FTA/FGA). |
| `orbd__off` | Float64 | Ridge-regression (RAPM) estimate of the player's offensive impact on the offensive-rebounding factor response, given as the coefficient × 100 (per 100 possessions); higher means a better offensive effect. |
| `orbd__def` | Float64 | Ridge-regression (RAPM) estimate of the player's defensive impact on opponents' offensive-rebounding factor response, given as the negated coefficient × 100 (per 100 possessions); positive means the player limits opponent offensive rebounds. |
| `tov__off` | Float64 | Ridge-regression (RAPM) estimate of the player's offensive impact on turnovers, fit on the negated turnover response and given as the coefficient × 100 (per 100 possessions); higher is better, so turnover-prone players score lower. |
| `tov__def` | Float64 | Ridge-regression (RAPM) estimate of the player's defensive impact on opponent turnovers, per 100 possessions, signed so that higher is better; a higher value means the player forces more takeaways. |
| `off_poss` | Int64 | Number of possessions in the fitted sample on which the player was on the court on offense, taken as the column sum of the design matrix's offense columns. |
| `def_poss` | Int64 | Number of possessions in the fitted sample on which the player was on the court on defense, taken as the column sum of the design matrix's defense columns. |

**Example**

```python
from sportsdataverse.nba.nba_rapm_variants import nba_four_factor_rapm
ff = nba_four_factor_rapm(season_poss)
print(ff.sort("efg__off", descending=True).head())
```

### nba_in_game_win_prob {#nba_in_game_win_prob}

`nba_in_game_win_prob(pbp: 'pl.DataFrame', pregame_home_prob: 'float', *, league_id: 'str' = '00', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Per-play home win probability from the bundled in-game model.

Scores `in_game_features` through the committed artifact, fit by
`tools/models/nba_prediction/train_in_game_wp.py`. The NBA's
(`sportsdataverse/nba/models/nba_in_game_wp.json`) is a logistic formula in the lead, the clock and the
pregame number (fit on 2013-2023 and 2025, held out on 2026); possession is returned but not read. The
WNBA's (`wnba_in_game_wp.ubj`) is a shallow monotone-constrained xgboost booster (2021-2024, held out on
2025). Within the final minute both move toward the leader as time runs out at a fixed lead. This is the raw
model output: it never applies the game result. `nba_game_page.score_win_prob` sets the
last play of a finished game to the result, and that settle step is small now but
not always zero (the WNBA booster saturates near 0.99 for a lead of 5 or more).

Gate note: the plan's concurrent oracle (stats.nba.com
`winprobabilitypbp` HOME_PCT) is a dead endpoint, so this model is
validated ONLY on realized-outcome calibration, not against a native WP
feed. See the fixtures README + SDD ledger.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | Play-by-play for ONE game in the `load_nba_pbp` schema (`start_game_seconds_remaining`, `home_score`, `away_score`, `team_id`, `home_team_id`). |
| `pregame_home_prob` | `float` |  | Pregame home win probability (e.g. from `win_prob_from_margin`). |
| `league_id` | `str` | `'00'` | `"00"` NBA / `"10"` WNBA / `"20"` G-League (selects the bundled artifact). |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per play: the `in_game_features` columns plus `home_win_prob`. For the NBA it is null on a play with no score or clock.

| col_name | type | description |
|---|---|---|
| `score_diff` | Float64 | Home score minus away score at the play, in points; positive when the home team leads. |
| `sec_left` | Float64 | Seconds remaining in regulation at the start of the play, taken from start_game_seconds_remaining and clipped at 0, so overtime plays count as 0 seconds left. |
| `sqrt_sec_left` | Float64 | Square root of sec_left, the seconds remaining in regulation (overtime counts as 0). |
| `pregame_logit` | Float64 | Log-odds of the pregame home win probability passed to the function, clipped to [1e-6, 1 - 1e-6] before the logit; the same constant on every row of the game. |
| `home_has_ball` | Int64 | 1 when the play's event team is the home team, else 0; dead-ball plays and plays with no team are 0. |
| `margin_per_sqrt_sec` | Float64 | Score margin over the time left, score_diff / sqrt(sec_left + 1): a fixed lead grows as the clock runs down. The basketball in-game boosters read the final minute only through this column. |
| `sqrt_sec_left_60` | Float64 | Square root of the seconds left, floored at one minute (sqrt(max(sec_left, 60))): the clock the basketball in-game boosters read outside the final minute. |
| `home_win_prob` | Float64 | Model-estimated probability (0 to 1) that the home team wins, scored per play from the bundled in-game model. This is the raw model output and does not apply the final game result. |

**Raises**

| Exception | Description |
|---|---|
| `ImportError` | If the bundled artifact is an xgboost `.ubj` (the WNBA's) and `xgboost` is not installed. |

**Example**

```python
from sportsdataverse.nba.nba_game_predict import nba_in_game_win_prob
from sportsdataverse.nba.nba_loaders import load_nba_pbp
pbp = load_nba_pbp([2024]).filter(pl.col("game_id") == 401585828)
wp = nba_in_game_win_prob(pbp, 0.62)
```

### nba_la_rapm {#nba_la_rapm}

`nba_la_rapm(possessions: 'pl.DataFrame', shooting: 'pl.DataFrame', player_rates: 'dict[int, tuple[float, float]] | None' = None, *, alphas: 'np.ndarray | None' = None, fg3_k: 'float' = 100.0, ft_k: 'float' = 50.0, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Luck-adjusted RAPM: ridge on an expected-points response (high-variance shooting regressed).

Replaces realized 3-point and free-throw outcomes with the shooter's shrunk
expected value (`luck_adjusted_response`); 2-pt makes stay realized.
**DECISION 2/3/4** govern the response recipe and shrinkage constants.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `possessions` | `DataFrame` |  | Possession+lineup frame with team-level `fg2m` and the ten lineup columns; join keys `game_id` + `possession_number` + `offense_team_id` (the last is required by `luck_adjusted_response`'s defense-shooter leak filter). Must also carry a `points` column even though the LA response (`la_points`) supersedes it for fitting -- `~sportsdataverse.nba.nba_rapm.build_rapm_design` (invoked internally via `_prepare`) requires it unconditionally. |
| `shooting` | `DataFrame` |  | Per-(possession, shooter) frame from `build_possession_shooting`. |
| `player_rates` | `dict[int, tuple[float, float]] \| None` | `None` | Optional `{player_id: (p3, pft)}` override; `None` → shrink from `shooting`. |
| `alphas` | `ndarray \| None` | `None` | Optional RidgeCV alpha grid override. `None` (default) auto-selects `oracle_rapm_alphas` evaluated at the possession count -- the operative WP2 oracle schedule (`cv=` `ORACLE_RAPM_CV` always; there is no plain-schedule mode). |
| `fg3_k` | `float` | `100.0` | 3-point shrinkage pseudo-count, forwarded to `luck_adjusted_response` when `player_rates` is `None`. |
| `ft_k` | `float` | `50.0` | Free-throw shrinkage pseudo-count, forwarded to `luck_adjusted_response` when `player_rates` is `None`. |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of polars. |

**Returns**

Frame with `LA_RAPM_SCHEMA`. Empty input → zero-row frame.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `o_la_rapm` | Float64 | Offensive luck-adjusted RAPM: the player's ridge-regression offensive coefficient scaled to points per 100 possessions, fit on an expected-points response where realized 3-point and free-throw outcomes are replaced by the shooter's shrunk expected value. |
| `d_la_rapm` | Float64 | Defensive luck-adjusted RAPM in points per 100 possessions, the negated ridge defensive coefficient times 100, so positive values mean the player's lineups allowed fewer expected points. |
| `la_rapm` | Float64 | Total luck-adjusted RAPM in points per 100 possessions, the sum of o_la_rapm and d_la_rapm. |
| `off_poss` | Int64 | Number of offensive possessions the player was on the floor for in the fitted possession sample. |
| `def_poss` | Int64 | Number of defensive possessions the player was on the floor for in the fitted possession sample. |

**Example**

```python
from sportsdataverse.nba.nba_rapm_variants import nba_la_rapm
df = nba_la_rapm(season_poss, season_shooting)
print(df.sort("la_rapm", descending=True).head())

# Planted-truth shooter rates (e.g. for testing)

df = nba_la_rapm(season_poss, season_shooting, {7: (0.4, 0.8)})
```

### nba_matchup_drapm {#nba_matchup_drapm}

`nba_matchup_drapm(season: 'str', *, league_id: 'str' = '00', matchups: 'pl.DataFrame | None' = None, config: 'PlaytypeConfig | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Matchup-based defensive RAPM (offense-quality-controlled).

Fits `points_allowed_per_100 ~ defender_FE + offense_FE` via
`~sklearn.linear_model.RidgeCV` (weighted by matchup possessions),
reusing the shipped RAPM ridge machinery on the
`build_matchup_drapm_design` two-way-FE design.

**Sign + scale:** the design target `y` is already points-allowed *per 100*
matchup possessions (`100 * player_pts / partial_poss`), so the defender
coefficient is already on the per-100 scale -- `matchup_drapm =
-(beta_defender - mean_beta_defender)` (centered, NO extra ×100, unlike
`~sportsdataverse.nba.nba_rapm.nba_rapm` whose `y` is per-*possession*
and needs the ×100). Sign is negated so higher = better defense (fewer points
allowed), matching the `d_rapm` convention. Typical magnitudes are a few to
low-double-digit points per 100 vs the league defender average.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `str` |  | Season string, e.g. `"2023-24"`. |
| `league_id` | `str` | `'00'` | `"00"` NBA (default), `"10"` WNBA, `"20"` G-League. |
| `matchups` | `DataFrame \| None` | `None` | Injected `nba_stats_leagueseasonmatchups`-shaped frame (bypasses the live fetch -- used for tests / oracle fixtures). |
| `config` | `PlaytypeConfig \| None` | `None` | `~sportsdataverse.nba.nba_playtype_constants.PlaytypeConfig`; defaults to a fresh instance (`ridge_alphas` = the shared RAPM grid, `min_matchup_poss` = 25.0 inclusion floor). |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per defender: `player_id` (Int64), `matchup_drapm` (Float64, points-allowed-per-100 estimate, higher = better defense), `matchup_poss` (Float64, total matchup possessions guarded). Returns a zero-row frame with this schema when the upstream fetch/injection is empty or no row survives the `min_matchup_poss` floor (sparse-coverage leagues never raise).

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `matchup_drapm` | Float64 | Matchup-based defensive RAPM: the defender's ridge-regression coefficient on points allowed per 100 matchup possessions, controlling for offensive-player quality. It is centered on the league defender average and sign-flipped so higher means better defense (fewer points allowed). |
| `matchup_poss` | Float64 | Total matchup possessions the defender guarded, summed over the defender's matchup pairings kept in the fit after the minimum-possession floor; these possessions also weight the regression. |

**Example**

```python
from sportsdataverse.nba import nba_matchup_drapm
d = nba_matchup_drapm("2023-24")
print(d.sort("matchup_drapm", descending=True).head(10))

# Injected offline (oracle / test) path

d = nba_matchup_drapm("2023-24", matchups=matchups_df)

# Pipeline next step

d.filter(pl.col("matchup_poss") >= 200).sort("matchup_drapm", descending=True)
```

### nba_multiseason_rapm {#nba_multiseason_rapm}

`nba_multiseason_rapm(possessions: 'pl.DataFrame', *, seasons: 'Sequence[int] | None' = None, alpha: 'float | None' = None, league_id: 'str | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Multi-season RAPM: one plain ridge fit over the possessions of several seasons pooled.

Every possession counts equally, whatever its season, and the fit uses plain RAPM's fixed league
penalty (`~sportsdataverse.nba.nba_rapm.rapm_penalty`). That penalty is the per-possession
noise variance over the prior variance of a player's coefficient, so it does not depend on how
many seasons are pooled; a longer window shrinks each player less because he has more
possessions. For recency weighting inside a window use `nba_decay_rapm`.

Gated against an external 8-season RAPM (2019-20 through 2026-27, regular season, published
2026-11-02; an oracle for validation only, not redistributed) by `tools/gate_multiseason_rapm.py` on
2026-11-18: over those 1,687,155 regular-season possessions every one of its 1,224 players
matches on `player_id`. Spearman against its total is 0.967 for the 488 players with at
least 10,000 possessions (0.975 at 30,000, 0.911 over all 1,224), offense 0.953, defense 0.954,
and the spread is 0.90 of the oracle's (std ratio at 10,000 possessions). Per-season decay weights
(0.9 to 0.7 a season) lowered every one of these, so the window is unweighted.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `possessions` | `DataFrame` |  | Possession+lineup rows of one or more seasons (`off_player_1..5`, `def_player_1..5`, `points`, see `~sportsdataverse.nba.nba_rapm.build_rapm_design`) with an integer `season` column, as the `nba_stats_possessions` release stamps it (the end year). Filter the season type (regular season, playoffs) before calling. |
| `seasons` | `Sequence[int] \| None` | `None` | The `season` values to pool. `None` (default) pools every row. |
| `alpha` | `float \| None` | `None` | A ridge penalty to fit at instead of the league's (positive). |
| `league_id` | `str \| None` | `None` | `"00"` / `"10"` / `"20"`, the league whose penalty is used; `None` reads it from the `game_id` prefix (`~sportsdataverse.nba.nba_rapm.rapm_penalty`). |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of polars. |

**Returns**

Frame with `MULTISEASON_RAPM_SCHEMA`, sorted by `player_id`. `off_poss` / `def_poss` are summed over the window and `n_seasons` counts the seasons a player has a possession in. Empty input, or a `seasons` that matches no row, gives a zero-row frame.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA stats person id. |
| `o_multiseason_rapm` | Float64 | Offensive RAPM per 100 possessions from one ridge fit over every possession of the pooled seasons, all weighted equally, at the league fixed penalty (RAPM_PENALTY) unless alpha= is given. |
| `d_multiseason_rapm` | Float64 | Defensive RAPM per 100 possessions over the pooled seasons, negated from the raw points-allowed coefficient so positive = good defense. |
| `multiseason_rapm` | Float64 | o_multiseason_rapm + d_multiseason_rapm. |
| `off_poss` | Int64 | Offensive possessions in the window, summed over the pooled seasons. |
| `def_poss` | Int64 | Defensive possessions in the window, summed over the pooled seasons. |
| `n_seasons` | Int64 | Number of pooled seasons in which the player has at least one possession. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | *possessions* has rows but no `season` column, or *alpha* is not positive. |

**Example**

```python
import polars as pl
from sportsdataverse.nba.nba_loaders import load_nba_stats_possessions, load_nba_stats_schedules
from sportsdataverse.nba.nba_rapm_variants import nba_multiseason_rapm

starts = range(2019, 2027)
rs = load_nba_stats_schedules(starts).filter(pl.col("season_type") == "regular-season")
poss = load_nba_stats_possessions(starts).join(rs.select("game_id"), on="game_id", how="semi")
df = nba_multiseason_rapm(poss)
print(df.filter(pl.col("off_poss") >= 10_000).sort("multiseason_rapm", descending=True).head())
```

### nba_player_impact_context {#nba_player_impact_context}

`nba_player_impact_context(impact: 'pl.DataFrame', *, league_id: 'str' = '00', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Append `<m>_n`, `<m>_rank` and `<m>_pct` to a `player_impact` table.

Ranks are computed within `(season, season_type)` over the players whose `<m>_n` reaches
the metric's gate (module docstring); a playoff run rarely reaches the regular-season gates,
so most playoff ranks are null. A row's rank and percentile are also null when its metric is
null or non-finite, when its `season` or `season_type` is null, when fewer than
`~sportsdataverse._common.league_context.MIN_COHORT_PLAYERS` players qualify in the
group, or when every qualifying value in the group is equal. Nothing is dropped, and running
it on its own output gives the same frame.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `impact` | `DataFrame` |  | A `player_impact` table: `season`, `season_type`, `off_poss`, `def_poss` and the 16 metrics of `IMPACT_RANKED`, one row per player, season and season type. |
| `league_id` | `str` | `'00'` | `"00"` NBA or `"10"` WNBA, which picks the sample gates. |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of polars. |

**Returns**

`impact` with `<m>_n` (Int64), then `<m>_rank` and `<m>_pct` (Float64) appended for every metric of `IMPACT_RANKED`, in that order.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `player_name` | String | Player name. |
| `team_id` | Int64 | Unique team identifier. |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
| `teams` | String | Nested list of member-team membership spans. |
| `season` | Int64 | Season year. |
| `season_type` | String | Season type (1=pre-season, 2=regular season, 3=postseason, 4=off-season for ESPN; or string label for WNBA Stats). |
| `o_rapm` | Float64 | Offensive regularized adjusted plus-minus per 100 possessions from the single-season ridge fit over possession-level lineup indicators, at the fixed NBA penalty described under rapm; positive means the player raised their team's scoring rate while on offense. |
| `d_rapm` | Float64 | Defensive regularized adjusted plus-minus per 100 possessions, negated from the raw points-allowed coefficient so a positive value marks a defender who suppresses opponent scoring; fit at the fixed NBA penalty described under rapm. |
| `rapm` | Float64 | Total regularized adjusted plus-minus per 100 possessions, exactly the sum of o_rapm and d_rapm. The ridge penalty is one fixed NBA value (2,683, sportsdataverse.nba.nba_rapm.RAPM_PENALTY) in every season and season type, so the scale compares across seasons (regular-season sd 1.53 to 1.99 per 100 over players with 400 possessions, 1997-2026; a shorter season, such as the 1999 lockout (1.53), shrinks harder, so part of a spread difference is sample size). Seasons published before November 2026 were fit at a per-season RidgeCV pick (1,931 or 5,179 in the regular season, up to 37,276 in the playoffs), and their spread jumps with it (sd 1.15 to 2.34): do not compare those values across seasons or with values fit at the fixed penalty. |
| `off_poss` | Int64 | Number of possessions the player was on the floor on offense, the count of design-matrix rows carrying their offensive indicator and therefore the offensive-side sample size behind o_rapm. |
| `def_poss` | Int64 | Number of possessions the player was on the floor on defense, the sample size behind d_rapm; it tracks off_poss almost exactly because substitutions rarely split an offense-defense pair. |
| `o_adj_rapm` | Float64 | Offensive prior-informed RAPM per 100 possessions: the ridge fit shrunk toward the player's box-score (SPM) prior. In releases fit with sportsdataverse-py #1137 or later it is relative to an average player, up to any offset the SPM prior carries (possession-weighted league mean near 0: 2025-26 +0.32). A player with no prior (a rookie, or no previous-season SPM) is shrunk toward 0 instead. Releases fit before #1137, whatever their build date, fit no intercept, so the league's points per possession leaked into every coefficient: o_adj_rapm averaged about +12.03 and d_adj_rapm -10.84 (2025-26), a thinly-used player kept less of that offset, and only their sum, adj_rapm, read on a common scale. |
| `d_adj_rapm` | Float64 | Defensive prior-informed RAPM per 100 possessions, positive for a defender who lowers opponent scoring. In releases fit with sportsdataverse-py #1137 or later it is relative to an average player, up to any offset the SPM prior carries (possession-weighted league mean near 0: 2025-26 +0.06). Releases fit before #1137, whatever their build date, averaged about -10.84 here (see o_adj_rapm). |
| `adj_rapm` | Float64 | Total prior-informed RAPM per 100 possessions, exactly the sum of o_adj_rapm and d_adj_rapm. Releases fit with sportsdataverse-py #1137 or later fit the ridge with an unpenalized intercept; releases fit before it (whatever their build date) fit none, which leaned this total toward heavy-minute players. Releases fit with #1150 or later also use one ridge penalty per league (NBA 3,728, WNBA 2,683) and the SPM prior doubled (nba_adj_rapm.ADJ_RAPM_PENALTY / ADJ_RAPM_PRIOR_SCALE); earlier ones took a per-season RidgeCV pick, whose spread collapsed in some seasons (WNBA 2004 sd 0.64 against plain RAPM's 1.47). |
| `ospm` | Float64 | Offensive statistical plus-minus per 100 possessions: the player's per-100 box-score feature vector scored through ridge coefficients trained on that season's o_rapm target. |
| `dspm` | Float64 | Defensive statistical plus-minus per 100 possessions from the same box-score feature vector scored through coefficients trained on the d_rapm target. |
| `spm` | Float64 | Total statistical plus-minus per 100 possessions, exactly the sum of ospm and dspm. |
| `min` | Float64 | Minutes played. |
| `gp` | Int64 | Games played. |
| `obpm` | Float64 | Offensive box plus-minus per 100 possessions for this season and season type only, team-adjusted on its own so a team's minute-weighted obpm is its offensive rating minus the league's, divided by 5 (a traded player counted with their first team; league minute-weighted mean near 0). Releases fit before sportsdataverse-py #1148 put the whole team adjustment here (regular-season league minute-weighted mean about -2.9). |
| `dbpm` | Float64 | Defensive box plus-minus per 100 possessions for this season and season type only: bpm minus obpm, so a team's minute-weighted dbpm is (the league's offensive rating minus its defensive rating) / 5, positive for a good defense (league minute-weighted mean near 0). Releases fit before sportsdataverse-py #1148 left it unadjusted (regular-season league minute-weighted mean about +2.9, mostly positive). |
| `bpm` | Float64 | Box plus-minus (BPM 2.0) per 100 possessions for this season and season type only, not a career value: the box-score estimate of total impact. The team adjustment makes a team's minute-weighted bpm its net rating per 100 divided by 5 (the five %Min slots sum to the net rating; a traded player's minutes count with the first team they appear for in the logs). Releases fit before sportsdataverse-py #1148 targeted the full net rating, five times BPM 2.0's team mean. |
| `war` | Float64 | Wins above replacement, computed as (rapm minus a replacement level of -2.0 per 100) times total possessions divided by 100, divided by a points-per-win constant calibrated each season by regressing team wins on full-season point margin. |
| `boban_filtered_skill` | Float64 | BOBAN Kalman-filtered skill estimate at the end of the player's observed multi-season RAPM panel, i.e. their current-form rating after aging drift and possession-weighted observation noise. |
| `boban_projected_rating` | Float64 | One-season-ahead BOBAN forecast, the filtered skill plus the empirical aging-curve drift at the player's last observed age; both season_type rows of a player-season carry the same value because the projection is not playoff-specific. |
| `boban_projected_sd` | Float64 | Standard deviation of the one-season-ahead BOBAN forecast, the square root of the filtered state variance plus the Kalman process variance; it sits at roughly 10.19 for a player with only one season in the panel, whose diffuse prior variance was never updated. |
| `darko_filtered_skill` | Float64 | Deprecated alias of boban_filtered_skill, kept for one release; use that column. |
| `darko_projected_rating` | Float64 | Deprecated alias of boban_projected_rating, kept for one release; use that column. |
| `darko_projected_sd` | Float64 | Deprecated alias of boban_projected_sd, kept for one release; use that column. |
| `o_rapm_n` | Int64 | Possessions o_rapm is measured over: off_poss, their offensive possessions. o_rapm_rank and o_rapm_pct are set only when it reaches the league's gate (1,700 NBA, 610 WNBA), the sample at which a player's on-court rating of the same side is half signal (sportsdataverse._common.rate_gates.ON_OFF_MIN_N); a regularized or box rating is less noisy, so the gate is conservative. |
| `d_rapm_n` | Int64 | Possessions d_rapm is measured over: def_poss, their defensive possessions. d_rapm_rank and d_rapm_pct are set only when it reaches the league's gate (1,600 NBA, 1,200 WNBA), the sample at which a player's on-court rating of the same side is half signal (sportsdataverse._common.rate_gates.ON_OFF_MIN_N); a regularized or box rating is less noisy, so the gate is conservative. |
| `rapm_n` | Int64 | Possessions rapm is measured over: off_poss + def_poss, their possessions at both ends. rapm_rank and rapm_pct are set only when it reaches the league's gate (3,100 NBA, 1,600 WNBA), the sample at which a player's on-court rating of the same side is half signal (sportsdataverse._common.rate_gates.ON_OFF_MIN_N); a regularized or box rating is less noisy, so the gate is conservative. |
| `o_adj_rapm_n` | Int64 | Possessions o_adj_rapm is measured over: off_poss, their offensive possessions. o_adj_rapm_rank and o_adj_rapm_pct are set only when it reaches the league's gate (1,700 NBA, 610 WNBA), the sample at which a player's on-court rating of the same side is half signal (sportsdataverse._common.rate_gates.ON_OFF_MIN_N); a regularized or box rating is less noisy, so the gate is conservative. |
| `d_adj_rapm_n` | Int64 | Possessions d_adj_rapm is measured over: def_poss, their defensive possessions. d_adj_rapm_rank and d_adj_rapm_pct are set only when it reaches the league's gate (1,600 NBA, 1,200 WNBA), the sample at which a player's on-court rating of the same side is half signal (sportsdataverse._common.rate_gates.ON_OFF_MIN_N); a regularized or box rating is less noisy, so the gate is conservative. |
| `adj_rapm_n` | Int64 | Possessions adj_rapm is measured over: off_poss + def_poss, their possessions at both ends. adj_rapm_rank and adj_rapm_pct are set only when it reaches the league's gate (3,100 NBA, 1,600 WNBA), the sample at which a player's on-court rating of the same side is half signal (sportsdataverse._common.rate_gates.ON_OFF_MIN_N); a regularized or box rating is less noisy, so the gate is conservative. |
| `ospm_n` | Int64 | Possessions ospm is measured over: off_poss, their offensive possessions. ospm_rank and ospm_pct are set only when it reaches the league's gate (1,700 NBA, 610 WNBA), the sample at which a player's on-court rating of the same side is half signal (sportsdataverse._common.rate_gates.ON_OFF_MIN_N); a regularized or box rating is less noisy, so the gate is conservative. |
| `dspm_n` | Int64 | Possessions dspm is measured over: def_poss, their defensive possessions. dspm_rank and dspm_pct are set only when it reaches the league's gate (1,600 NBA, 1,200 WNBA), the sample at which a player's on-court rating of the same side is half signal (sportsdataverse._common.rate_gates.ON_OFF_MIN_N); a regularized or box rating is less noisy, so the gate is conservative. |
| `spm_n` | Int64 | Possessions spm is measured over: off_poss + def_poss, their possessions at both ends. spm_rank and spm_pct are set only when it reaches the league's gate (3,100 NBA, 1,600 WNBA), the sample at which a player's on-court rating of the same side is half signal (sportsdataverse._common.rate_gates.ON_OFF_MIN_N); a regularized or box rating is less noisy, so the gate is conservative. |
| `obpm_n` | Int64 | Possessions obpm is measured over: off_poss, their offensive possessions. obpm_rank and obpm_pct are set only when it reaches the league's gate (1,700 NBA, 610 WNBA), the sample at which a player's on-court rating of the same side is half signal (sportsdataverse._common.rate_gates.ON_OFF_MIN_N); a regularized or box rating is less noisy, so the gate is conservative. |
| `dbpm_n` | Int64 | Possessions dbpm is measured over: def_poss, their defensive possessions. dbpm_rank and dbpm_pct are set only when it reaches the league's gate (1,600 NBA, 1,200 WNBA), the sample at which a player's on-court rating of the same side is half signal (sportsdataverse._common.rate_gates.ON_OFF_MIN_N); a regularized or box rating is less noisy, so the gate is conservative. |
| `bpm_n` | Int64 | Possessions bpm is measured over: off_poss + def_poss, their possessions at both ends. bpm_rank and bpm_pct are set only when it reaches the league's gate (3,100 NBA, 1,600 WNBA), the sample at which a player's on-court rating of the same side is half signal (sportsdataverse._common.rate_gates.ON_OFF_MIN_N); a regularized or box rating is less noisy, so the gate is conservative. |
| `war_n` | Int64 | Possessions behind war: off_poss + def_poss. war is a count, not a rate, so its rank has no sample gate. |
| `boban_filtered_skill_n` | Int64 | Possessions behind boban_filtered_skill: off_poss + def_poss, this season's possessions at both ends. The boban filtered skill is a multi-season Kalman estimate with no single-side sample, so it takes the net on-court gate, the closest existing one: boban_filtered_skill_rank and boban_filtered_skill_pct are set only when this reaches the league's gate (3,100 NBA, 1,600 WNBA). Conservative, since the filter also carries earlier seasons. |
| `boban_projected_rating_n` | Int64 | Possessions behind boban_projected_rating: off_poss + def_poss, this season's possessions at both ends. The boban next-season projection is a multi-season Kalman estimate with no single-side sample, so it takes the net on-court gate, the closest existing one: boban_projected_rating_rank and boban_projected_rating_pct are set only when this reaches the league's gate (3,100 NBA, 1,600 WNBA). Conservative, since the filter also carries earlier seasons. |
| `boban_projected_sd_n` | Int64 | Possessions behind boban_projected_sd: off_poss + def_poss, this season's possessions at both ends. The boban projection's standard deviation is a multi-season Kalman estimate with no single-side sample, so it takes the net on-court gate, the closest existing one: boban_projected_sd_rank and boban_projected_sd_pct are set only when this reaches the league's gate (3,100 NBA, 1,600 WNBA). Conservative, since the filter also carries earlier seasons. |
| `o_rapm_rank` | Float64 | Rank of o_rapm among the season and season type's ranked players, 1 = best (higher is better), ties averaged; null when o_rapm_n is under the league's gate (1,700 NBA, 610 WNBA), and null when its season or season_type is null, in a group of fewer than 10 ranked players, or when every ranked value in the group is equal. Regular-season gates: a playoff run rarely reaches one. |
| `d_rapm_rank` | Float64 | Rank of d_rapm among the season and season type's ranked players, 1 = best (higher is better), ties averaged; null when d_rapm_n is under the league's gate (1,600 NBA, 1,200 WNBA), and null when its season or season_type is null, in a group of fewer than 10 ranked players, or when every ranked value in the group is equal. Regular-season gates: a playoff run rarely reaches one. |
| `rapm_rank` | Float64 | Rank of rapm among the season and season type's ranked players, 1 = best (higher is better), ties averaged; null when rapm_n is under the league's gate (3,100 NBA, 1,600 WNBA), and null when its season or season_type is null, in a group of fewer than 10 ranked players, or when every ranked value in the group is equal. Regular-season gates: a playoff run rarely reaches one. |
| `o_adj_rapm_rank` | Float64 | Rank of o_adj_rapm among the season and season type's ranked players, 1 = best (higher is better), ties averaged; null when o_adj_rapm_n is under the league's gate (1,700 NBA, 610 WNBA), and null when its season or season_type is null, in a group of fewer than 10 ranked players, or when every ranked value in the group is equal. Regular-season gates: a playoff run rarely reaches one. |
| `d_adj_rapm_rank` | Float64 | Rank of d_adj_rapm among the season and season type's ranked players, 1 = best (higher is better), ties averaged; null when d_adj_rapm_n is under the league's gate (1,600 NBA, 1,200 WNBA), and null when its season or season_type is null, in a group of fewer than 10 ranked players, or when every ranked value in the group is equal. Regular-season gates: a playoff run rarely reaches one. |
| `adj_rapm_rank` | Float64 | Rank of adj_rapm among the season and season type's ranked players, 1 = best (higher is better), ties averaged; null when adj_rapm_n is under the league's gate (3,100 NBA, 1,600 WNBA), and null when its season or season_type is null, in a group of fewer than 10 ranked players, or when every ranked value in the group is equal. Regular-season gates: a playoff run rarely reaches one. |
| `ospm_rank` | Float64 | Rank of ospm among the season and season type's ranked players, 1 = best (higher is better), ties averaged; null when ospm_n is under the league's gate (1,700 NBA, 610 WNBA), and null when its season or season_type is null, in a group of fewer than 10 ranked players, or when every ranked value in the group is equal. Regular-season gates: a playoff run rarely reaches one. |
| `dspm_rank` | Float64 | Rank of dspm among the season and season type's ranked players, 1 = best (higher is better), ties averaged; null when dspm_n is under the league's gate (1,600 NBA, 1,200 WNBA), and null when its season or season_type is null, in a group of fewer than 10 ranked players, or when every ranked value in the group is equal. Regular-season gates: a playoff run rarely reaches one. |
| `spm_rank` | Float64 | Rank of spm among the season and season type's ranked players, 1 = best (higher is better), ties averaged; null when spm_n is under the league's gate (3,100 NBA, 1,600 WNBA), and null when its season or season_type is null, in a group of fewer than 10 ranked players, or when every ranked value in the group is equal. Regular-season gates: a playoff run rarely reaches one. |
| `obpm_rank` | Float64 | Rank of obpm among the season and season type's ranked players, 1 = best (higher is better), ties averaged; null when obpm_n is under the league's gate (1,700 NBA, 610 WNBA), and null when its season or season_type is null, in a group of fewer than 10 ranked players, or when every ranked value in the group is equal. Regular-season gates: a playoff run rarely reaches one. |
| `dbpm_rank` | Float64 | Rank of dbpm among the season and season type's ranked players, 1 = best (higher is better), ties averaged; null when dbpm_n is under the league's gate (1,600 NBA, 1,200 WNBA), and null when its season or season_type is null, in a group of fewer than 10 ranked players, or when every ranked value in the group is equal. Regular-season gates: a playoff run rarely reaches one. |
| `bpm_rank` | Float64 | Rank of bpm among the season and season type's ranked players, 1 = best (higher is better), ties averaged; null when bpm_n is under the league's gate (3,100 NBA, 1,600 WNBA), and null when its season or season_type is null, in a group of fewer than 10 ranked players, or when every ranked value in the group is equal. Regular-season gates: a playoff run rarely reaches one. |
| `war_rank` | Float64 | Rank of war among the season and season type's ranked players, 1 = best (higher is better), ties averaged; ungated (every player with a finite war qualifies), null when its season or season_type is null, in a group of fewer than 10 ranked players, or when every ranked value in the group is equal. |
| `boban_filtered_skill_rank` | Float64 | Rank of boban_filtered_skill among the season and season type's ranked players, 1 = best (higher is better), ties averaged; null when boban_filtered_skill_n is under the league's gate (3,100 NBA, 1,600 WNBA), when season or season_type is null, in a group of fewer than 10 ranked players, or when every ranked value is equal. |
| `boban_projected_rating_rank` | Float64 | Rank of boban_projected_rating among the season and season type's ranked players, 1 = best (higher is better), ties averaged; null when boban_projected_rating_n is under the league's gate (3,100 NBA, 1,600 WNBA), when season or season_type is null, in a group of fewer than 10 ranked players, or when every ranked value is equal. |
| `boban_projected_sd_rank` | Float64 | Rank of boban_projected_sd among the season and season type's ranked players, ASCENDING: 1 = the smallest sd, the most certain projection; ties averaged; null when boban_projected_sd_n is under the league's gate (3,100 NBA, 1,600 WNBA), when season or season_type is null, in a group of fewer than 10 ranked players, or when every ranked value is equal. |
| `o_rapm_pct` | Float64 | Percentile of o_rapm_rank, 100 * (n + 1 - rank) / (n + 1) over the n ranked players of the season and season type; null where the rank is. |
| `d_rapm_pct` | Float64 | Percentile of d_rapm_rank, 100 * (n + 1 - rank) / (n + 1) over the n ranked players of the season and season type; null where the rank is. |
| `rapm_pct` | Float64 | Percentile of rapm_rank, 100 * (n + 1 - rank) / (n + 1) over the n ranked players of the season and season type; null where the rank is. |
| `o_adj_rapm_pct` | Float64 | Percentile of o_adj_rapm_rank, 100 * (n + 1 - rank) / (n + 1) over the n ranked players of the season and season type; null where the rank is. |
| `d_adj_rapm_pct` | Float64 | Percentile of d_adj_rapm_rank, 100 * (n + 1 - rank) / (n + 1) over the n ranked players of the season and season type; null where the rank is. |
| `adj_rapm_pct` | Float64 | Percentile of adj_rapm_rank, 100 * (n + 1 - rank) / (n + 1) over the n ranked players of the season and season type; null where the rank is. |
| `ospm_pct` | Float64 | Percentile of ospm_rank, 100 * (n + 1 - rank) / (n + 1) over the n ranked players of the season and season type; null where the rank is. |
| `dspm_pct` | Float64 | Percentile of dspm_rank, 100 * (n + 1 - rank) / (n + 1) over the n ranked players of the season and season type; null where the rank is. |
| `spm_pct` | Float64 | Percentile of spm_rank, 100 * (n + 1 - rank) / (n + 1) over the n ranked players of the season and season type; null where the rank is. |
| `obpm_pct` | Float64 | Percentile of obpm_rank, 100 * (n + 1 - rank) / (n + 1) over the n ranked players of the season and season type; null where the rank is. |
| `dbpm_pct` | Float64 | Percentile of dbpm_rank, 100 * (n + 1 - rank) / (n + 1) over the n ranked players of the season and season type; null where the rank is. |
| `bpm_pct` | Float64 | Percentile of bpm_rank, 100 * (n + 1 - rank) / (n + 1) over the n ranked players of the season and season type; null where the rank is. |
| `war_pct` | Float64 | Percentile of war_rank, 100 * (n + 1 - rank) / (n + 1) over the n ranked players of the season and season type; null where the rank is. |
| `boban_filtered_skill_pct` | Float64 | Percentile of boban_filtered_skill_rank, 100 * (n + 1 - rank) / (n + 1) over the n ranked players of the season and season type; null where the rank is. |
| `boban_projected_rating_pct` | Float64 | Percentile of boban_projected_rating_rank, 100 * (n + 1 - rank) / (n + 1) over the n ranked players of the season and season type; null where the rank is. |
| `boban_projected_sd_pct` | Float64 | Percentile of boban_projected_sd_rank, 100 * (n + 1 - rank) / (n + 1): high means a more certain projection (a smaller sd), not a larger one; null where the rank is. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league_id` is not `"00"` or `"10"`. |
| `KeyError` | If a metric, `season`, `season_type`, `off_poss` or `def_poss` is missing. |

**Example**

```python
from sportsdataverse.nba import load_nba_player_impact, nba_player_impact_context
ranked = nba_player_impact_context(load_nba_player_impact(2026))
ranked.sort("adj_rapm_rank").select("player_name", "adj_rapm", "adj_rapm_rank", "adj_rapm_pct").head()
```

### nba_player_impact_league_averages {#nba_player_impact_league_averages}

`nba_player_impact_league_averages(impact: 'pl.DataFrame', *, league_id: 'str' = '00', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

The league-average rows of a `player_impact` table, one block per season type.

The football F1 rows of `~sportsdataverse._common.league_context.league_averages` over
the players who pass each metric's sample gate, so `n` is that metric's qualified cohort:
the players with a finite value and enough possessions. It is reported even where
`nba_player_impact_context` leaves the ranks null (fewer than 10 qualifiers, or all
equal). `category` is `player_impact_` plus the `season_type` lowercased with spaces as
underscores: `player_impact_regular_season` and `player_impact_playoffs` for the releases'
two season types. `qualifier_min` is null (the gates differ by metric).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `impact` | `DataFrame` |  | A `player_impact` table, as `nba_player_impact_context` takes. |
| `league_id` | `str` | `'00'` | `"00"` NBA or `"10"` WNBA: the `level` label and the sample gates. |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of polars. |

**Returns**

One row per `(season, season type, metric)` in `~sportsdataverse._common.league_context.LEAGUE_AVERAGES_SCHEMA`; an empty input returns that schema with zero rows.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season of the league-average row, as the END year the player_impact table stamps (2026 = 2025-26). |
| `level` | String | Population the row describes: nba or wnba (the league_id passed). |
| `entity` | String | Kind of row summarized: always player for the impact table. |
| `category` | String | Table and season type the row summarizes: player_impact_regular_season or player_impact_playoffs. |
| `metric` | String | Impact metric the row summarizes, one of the 13 ranked columns (o_rapm through war). |
| `mean` | Float64 | Unweighted mean of the metric over the season type's ranked players, those whose <metric>_n reaches its sample gate. |
| `median` | Float64 | Median of the metric over the same ranked players as mean. |
| `sd` | Float64 | Sample standard deviation (ddof 1) of the metric over the same ranked players; null with one player. |
| `n` | Int64 | Number of ranked players with a finite value: the n of the <metric>_pct formula, not the possession count <metric>_n. |
| `qualifier_min` | Float64 | Always null here: each metric has its own possession gate rather than one table-wide threshold. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league_id` is not `"00"` or `"10"`. |
| `KeyError` | If a metric, `season`, `off_poss` or `def_poss` is missing. |

**Example**

```python
from sportsdataverse.nba import load_nba_player_impact, nba_player_impact_league_averages
nba_player_impact_league_averages(load_nba_player_impact(2026))
```

### nba_player_stats_advanced_context {#nba_player_stats_advanced_context}

`nba_player_stats_advanced_context(adv: 'pl.DataFrame', *, league_id: 'str' = '00', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Replace `player_stats_advanced`'s API ranks of the rated measures with gated producer ranks.

For each measure of `ADVANCED_RANKED`, `<m>_rank` becomes the rank among the players of
its `(season, season_type, per_mode)` whose `poss` reaches `advanced_min_poss`, and
`<m>_pct` is appended (module docstring). A row's rank and percentile are null when it is
under the gate, when its value is null or non-finite, when a group key is null, when fewer than
`~sportsdataverse._common.league_context.MIN_COHORT_PLAYERS` players qualify or every
qualifying value is equal. Nothing is dropped, and running it on its own output gives the same
frame.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `adv` | `DataFrame` |  | A `player_stats_advanced` table (`load_nba_stats_leaguedash("player_stats_advanced")` / `load_wnba_stats_leaguedash`): `season`, `season_type`, `per_mode`, `poss` and the measures of `ADVANCED_RANKED`. |
| `league_id` | `str` | `'00'` | `"00"` NBA or `"10"` WNBA, which picks the gate. |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of polars. |

**Returns**

`adv` with each ranked measure's `<m>_rank` replaced in place (Float64; ties share the average rank) and its `<m>_pct` (Float64) appended, in `ADVANCED_RANKED` order.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `player_name` | String | Player name. |
| `nickname` | String | Team or athlete nickname. |
| `team_id` | Int64 | Unique team identifier. |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `age` | Float64 | Player age (in years). |
| `gp` | Int64 | Games played. |
| `w` | Int64 | Wins. |
| `l` | Int64 | Losses. |
| `w_pct` | Float64 | Wins percentage (0-1 decimal). |
| `min` | Float64 | Minutes played. |
| `e_off_rating` | Float64 | Estimated offensive rating: points produced per 100 possessions on the stats API's estimated-possession formula. |
| `off_rating` | Float64 | Offensive rating: points scored per 100 possessions while the player is on the floor. |
| `sp_work_off_rating` | Float64 | The stats API's SP_WORK copy of off_rating (the same measure under its alternate column set). |
| `e_def_rating` | Float64 | Estimated defensive rating: points allowed per 100 possessions on the estimated-possession formula. |
| `def_rating` | Float64 | Defensive rating: points allowed per 100 possessions while the player is on the floor. |
| `sp_work_def_rating` | Float64 | The stats API's SP_WORK copy of def_rating (the same measure under its alternate column set). |
| `e_net_rating` | Float64 | Estimated net rating: e_off_rating minus e_def_rating. |
| `net_rating` | Float64 | Net rating (off rating - def rating). |
| `sp_work_net_rating` | Float64 | The stats API's SP_WORK copy of net_rating (the same measure under its alternate column set). |
| `ast_pct` | Float64 | Assist percentage. |
| `ast_to` | Float64 | Assist-to-turnover ratio: assists divided by turnovers. |
| `ast_ratio` | Float64 | Assist ratio: assists per 100 possessions the player used, on the per-100 scale. |
| `oreb_pct` | Float64 | Offensive rebound percentage: share of available offensive rebounds the player grabbed while on the floor, as a decimal. |
| `dreb_pct` | Float64 | Defensive rebound percentage: share of available defensive rebounds the player grabbed while on the floor, as a decimal. |
| `reb_pct` | Float64 | Rebound percentage: share of all available rebounds the player grabbed while on the floor, as a decimal. |
| `tm_tov_pct` | Float64 | Turnover percentage: turnovers per 100 possessions the player used, on the per-100 scale (9.7 means 9.7 per 100, not 0.097). |
| `e_tov_pct` | Float64 | Estimated turnover percentage on the stats API's estimated-possession formula, on the per-100 scale like tm_tov_pct. |
| `efg_pct` | Float64 | Effective field-goal percentage, (fgm + 0.5 * fg3m) / fga, as a decimal. |
| `ts_pct` | Float64 | True shooting percentage (0-1). |
| `usg_pct` | Float64 | Usage percentage: share of the team's possessions the player used while on the floor, as a decimal (0.169 is 16.9%). |
| `e_usg_pct` | Float64 | Estimated usage percentage on the stats API's estimated-possession formula, as a decimal like usg_pct. |
| `e_pace` | Float64 | Estimated pace: possessions per regulation game on the estimated-possession formula. |
| `pace` | Float64 | Possessions per 48 minutes. |
| `pace_per40` | Float64 | Pace per40. |
| `sp_work_pace` | Float64 | The stats API's SP_WORK copy of pace (the same measure under its alternate column set). |
| `pie` | Float64 | Player Impact Estimate (0-1). |
| `poss` | Int64 | Poss. |
| `fgm` | Int64 | Field goals made. |
| `fga` | Int64 | Field goal attempts. |
| `fgm_pg` | Float64 | Field goals made per game. |
| `fga_pg` | Float64 | Field goals attempted per game. |
| `fg_pct` | Float64 | Field goal percentage (0-1). |
| `gp_rank` | Int64 | The stats API's own rank of gp in the original stats API response (1 is the leader), kept as delivered: the function neither reranks it against the frame it is given nor gates it, unlike the producer ranks of the rated measures. |
| `w_rank` | Int64 | The stats API's own rank of w in the original stats API response (1 is the leader), kept as delivered: the function neither reranks it against the frame it is given nor gates it, unlike the producer ranks of the rated measures. |
| `l_rank` | Int64 | The stats API's own rank of l in the original stats API response (1 is the leader), kept as delivered: the function neither reranks it against the frame it is given nor gates it, unlike the producer ranks of the rated measures. |
| `w_pct_rank` | Int64 | The stats API's own rank of w_pct in the original stats API response (1 is the leader), kept as delivered: the function neither reranks it against the frame it is given nor gates it, unlike the producer ranks of the rated measures. |
| `min_rank` | Int64 | The stats API's own rank of min in the original stats API response (1 is the leader), kept as delivered: the function neither reranks it against the frame it is given nor gates it, unlike the producer ranks of the rated measures. |
| `e_off_rating_rank` | Int64 | The stats API's own rank of e_off_rating in the original stats API response (1 is the leader), kept as delivered: the function neither reranks it against the frame it is given nor gates it, unlike the producer ranks of the rated measures. |
| `off_rating_rank` | Float64 | Producer rank of off_rating (highest first) within season, season_type and per_mode, among players with poss of at least 1,550 (WNBA 800); null under the gate. Replaces the API's rank, which ranked every player. |
| `sp_work_off_rating_rank` | Int64 | The stats API's own rank of sp_work_off_rating in the original stats API response (1 is the leader), kept as delivered: the function neither reranks it against the frame it is given nor gates it, unlike the producer ranks of the rated measures. |
| `e_def_rating_rank` | Int64 | The stats API's own rank of e_def_rating in the original stats API response (1 is the leader), kept as delivered: the function neither reranks it against the frame it is given nor gates it, unlike the producer ranks of the rated measures. |
| `def_rating_rank` | Float64 | Producer rank of def_rating (lowest first) within season, season_type and per_mode, among players with poss of at least 1,550 (WNBA 800); null under the gate. Replaces the API's rank, which ranked every player. |
| `sp_work_def_rating_rank` | Int64 | The stats API's own rank of sp_work_def_rating in the original stats API response (1 is the leader), kept as delivered: the function neither reranks it against the frame it is given nor gates it, unlike the producer ranks of the rated measures. |
| `e_net_rating_rank` | Int64 | The stats API's own rank of e_net_rating in the original stats API response (1 is the leader), kept as delivered: the function neither reranks it against the frame it is given nor gates it, unlike the producer ranks of the rated measures. |
| `net_rating_rank` | Float64 | Producer rank of net_rating (highest first) within season, season_type and per_mode, among players with poss of at least 1,550 (WNBA 800); null under the gate. Replaces the API's rank, which ranked every player. |
| `sp_work_net_rating_rank` | Int64 | The stats API's own rank of sp_work_net_rating in the original stats API response (1 is the leader), kept as delivered: the function neither reranks it against the frame it is given nor gates it, unlike the producer ranks of the rated measures. |
| `ast_pct_rank` | Float64 | Producer rank of ast_pct (highest first) within season, season_type and per_mode, among players with poss of at least 1,550 (WNBA 800); null under the gate. Replaces the API's rank, which ranked every player. |
| `ast_to_rank` | Float64 | Producer rank of ast_to (highest first) within season, season_type and per_mode, among players with poss of at least 1,550 (WNBA 800); null under the gate. Replaces the API's rank, which ranked every player. |
| `ast_ratio_rank` | Int64 | The stats API's own rank of ast_ratio in the original stats API response (1 is the leader), kept as delivered: the function neither reranks it against the frame it is given nor gates it, unlike the producer ranks of the rated measures. |
| `oreb_pct_rank` | Float64 | Producer rank of oreb_pct (highest first) within season, season_type and per_mode, among players with poss of at least 1,550 (WNBA 800); null under the gate. Replaces the API's rank, which ranked every player. |
| `dreb_pct_rank` | Float64 | Producer rank of dreb_pct (highest first) within season, season_type and per_mode, among players with poss of at least 1,550 (WNBA 800); null under the gate. Replaces the API's rank, which ranked every player. |
| `reb_pct_rank` | Float64 | Producer rank of reb_pct (highest first) within season, season_type and per_mode, among players with poss of at least 1,550 (WNBA 800); null under the gate. Replaces the API's rank, which ranked every player. |
| `tm_tov_pct_rank` | Float64 | Producer rank of tm_tov_pct (lowest first) within season, season_type and per_mode, among players with poss of at least 1,550 (WNBA 800); null under the gate. Replaces the API's rank, which ranked every player. |
| `e_tov_pct_rank` | Int64 | The stats API's own rank of e_tov_pct in the original stats API response (1 is the leader), kept as delivered: the function neither reranks it against the frame it is given nor gates it, unlike the producer ranks of the rated measures. |
| `efg_pct_rank` | Float64 | Producer rank of efg_pct (highest first) within season, season_type and per_mode, among players with poss of at least 1,550 (WNBA 800); null under the gate. Replaces the API's rank, which ranked every player. |
| `ts_pct_rank` | Float64 | Producer rank of ts_pct (highest first) within season, season_type and per_mode, among players with poss of at least 1,550 (WNBA 800); null under the gate. Replaces the API's rank, which ranked every player. |
| `usg_pct_rank` | Float64 | Producer rank of usg_pct (heaviest usage first) within season, season_type and per_mode, among players with poss of at least 1,550 (WNBA 800); null under the gate. Replaces the API's rank, which ranked every player. |
| `e_usg_pct_rank` | Int64 | The stats API's own rank of e_usg_pct in the original stats API response (1 is the leader), kept as delivered: the function neither reranks it against the frame it is given nor gates it, unlike the producer ranks of the rated measures. |
| `e_pace_rank` | Int64 | The stats API's own rank of e_pace in the original stats API response (1 is the leader), kept as delivered: the function neither reranks it against the frame it is given nor gates it, unlike the producer ranks of the rated measures. |
| `pace_rank` | Int64 | The stats API's own rank of pace in the original stats API response (1 is the leader), kept as delivered: the function neither reranks it against the frame it is given nor gates it, unlike the producer ranks of the rated measures. |
| `sp_work_pace_rank` | Int64 | The stats API's own rank of sp_work_pace in the original stats API response (1 is the leader), kept as delivered: the function neither reranks it against the frame it is given nor gates it, unlike the producer ranks of the rated measures. |
| `pie_rank` | Float64 | Producer rank of pie (highest first) within season, season_type and per_mode, among players with poss of at least 1,550 (WNBA 800); null under the gate. Replaces the API's rank, which ranked every player. |
| `fgm_rank` | Int64 | The stats API's own rank of fgm in the original stats API response (1 is the leader), kept as delivered: the function neither reranks it against the frame it is given nor gates it, unlike the producer ranks of the rated measures. |
| `fga_rank` | Int64 | The stats API's own rank of fga in the original stats API response (1 is the leader), kept as delivered: the function neither reranks it against the frame it is given nor gates it, unlike the producer ranks of the rated measures. |
| `fgm_pg_rank` | Int64 | The stats API's own rank of fgm_pg in the original stats API response (1 is the leader), kept as delivered: the function neither reranks it against the frame it is given nor gates it, unlike the producer ranks of the rated measures. |
| `fga_pg_rank` | Int64 | The stats API's own rank of fga_pg in the original stats API response (1 is the leader), kept as delivered: the function neither reranks it against the frame it is given nor gates it, unlike the producer ranks of the rated measures. |
| `fg_pct_rank` | Int64 | The stats API's own rank of fg_pct in the original stats API response (1 is the leader), kept as delivered: the function neither reranks it against the frame it is given nor gates it, unlike the producer ranks of the rated measures. |
| `team_count` | Int64 | Number of teams the player's row covers (the stats API's TEAM_COUNT; more than 1 after a trade). |
| `season` | Int64 | Season year. |
| `league_id` | String | League identifier ('10' = WNBA). |
| `season_type` | String | Season type (1=pre-season, 2=regular season, 3=postseason, 4=off-season for ESPN; or string label for WNBA Stats). |
| `per_mode` | String | The stats API PerMode the row was requested with; the producer ranks are computed within each mode. |
| `off_rating_pct` | Float64 | Percentile of off_rating among the same ranked players: 100 * (n + 1 - rank) / (n + 1); null where the rank is. |
| `def_rating_pct` | Float64 | Percentile of def_rating among the same ranked players: 100 * (n + 1 - rank) / (n + 1); null where the rank is. |
| `net_rating_pct` | Float64 | Percentile of net_rating among the same ranked players: 100 * (n + 1 - rank) / (n + 1); null where the rank is. |
| `ast_pct_pct` | Float64 | Percentile of ast_pct among the same ranked players: 100 * (n + 1 - rank) / (n + 1); null where the rank is. |
| `ast_to_pct` | Float64 | Percentile of ast_to among the same ranked players: 100 * (n + 1 - rank) / (n + 1); null where the rank is. |
| `oreb_pct_pct` | Float64 | Percentile of oreb_pct among the same ranked players: 100 * (n + 1 - rank) / (n + 1); null where the rank is. |
| `dreb_pct_pct` | Float64 | Percentile of dreb_pct among the same ranked players: 100 * (n + 1 - rank) / (n + 1); null where the rank is. |
| `reb_pct_pct` | Float64 | Percentile of reb_pct among the same ranked players: 100 * (n + 1 - rank) / (n + 1); null where the rank is. |
| `tm_tov_pct_pct` | Float64 | Percentile of tm_tov_pct among the same ranked players: 100 * (n + 1 - rank) / (n + 1); null where the rank is. |
| `efg_pct_pct` | Float64 | Percentile of efg_pct among the same ranked players: 100 * (n + 1 - rank) / (n + 1); null where the rank is. |
| `ts_pct_pct` | Float64 | Percentile of ts_pct among the same ranked players: 100 * (n + 1 - rank) / (n + 1); null where the rank is. |
| `usg_pct_pct` | Float64 | Percentile of usg_pct among the same ranked players: 100 * (n + 1 - rank) / (n + 1); null where the rank is. |
| `pie_pct` | Float64 | Percentile of pie among the same ranked players: 100 * (n + 1 - rank) / (n + 1); null where the rank is. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league_id` is not `"00"` or `"10"`. |
| `KeyError` | If a measure, `season`, `season_type`, `per_mode` or `poss` is missing. |

**Example**

```python
import polars as pl
from sportsdataverse.nba import load_nba_stats_leaguedash, nba_player_stats_advanced_context
adv = nba_player_stats_advanced_context(load_nba_stats_leaguedash("player_stats_advanced", seasons=2026))
adv.filter(pl.col("season_type") == "Regular Season").sort("ts_pct_rank").select(
    "player_name", "poss", "ts_pct", "ts_pct_rank", "ts_pct_pct"
).head()
```

### nba_predict_games {#nba_predict_games}

`nba_predict_games(games: 'pl.DataFrame', ratings: 'pl.DataFrame', *, league_id: 'str' = '00', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Vectorized pregame predictions for a schedule of games.

Joins the ratings frame twice (home/away) and applies the closed-form
`predict_margin` / `win_prob_from_margin` / `predict_total`
math column-wise.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `games` | `DataFrame` |  | One row per game with `game_id`, `home_team_id`, `away_team_id` and optionally `neutral_site` (missing column means every game is a true home game). ESPN's `home_id` / `away_id` (what the package schedules ship) are accepted, and the team ids are cast to the dtype of `ratings['team_id']` (an integer id becomes text, never through a float). |
| `ratings` | `DataFrame` |  | One row per team with `team_id, adj_off_rtg, adj_def_rtg, adj_net_rtg, adj_pace` (the `~sportsdataverse.nba.nba_team_ratings.nba_team_ratings` output for one season/as-of date). Pass the whole league: the season's average pace in `exp_total` is the mean of these ratings, weighted by `games` (without that column, or with fewer than five teams, the league constant). |
| `league_id` | `str` | `'00'` | `"00"`/`"10"`/`"20"`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per input game (`home_team_id` / `away_team_id` in the ratings' id dtype, also when the input named them `home_id` / `away_id`): `game_id, home_team_id, away_team_id, exp_margin, home_win_prob, exp_total`. Games whose teams are missing from `ratings` carry nulls.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | Unique game identifier. |
| `home_team_id` | String | Unique identifier for the home team. |
| `away_team_id` | String | Unique identifier for the away team. |
| `exp_margin` | Float64 | Predicted home margin in points: the home-minus-away adj_net_rtg gap times the two teams' adj_pace multiplied over a fixed league divisor (99.5 NBA, 95 WNBA; not the average exp_total uses), per 100, plus the home edge unless the game is at a neutral site. |
| `home_win_prob` | Float64 | Predicted chance the home team wins: the normal CDF of exp_margin over the league's margin standard deviation. |
| `exp_total` | Float64 | Predicted combined points: each side's adj_off_rtg averaged with the opponent's defense, times the expected possessions (adj_pace of the two teams multiplied, over the season's average as of the ratings, times the average game length). |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a team id has no safe cast to `ratings['team_id']`'s dtype, or if `ratings` has duplicate `team_id` rows (e.g. multiple seasons passed at once). |

**Example**

```python
from sportsdataverse.nba.nba_game_predict import nba_predict_games
from sportsdataverse.nba.nba_team_ratings import nba_team_ratings
preds = nba_predict_games(games, nba_team_ratings(2024))
```
