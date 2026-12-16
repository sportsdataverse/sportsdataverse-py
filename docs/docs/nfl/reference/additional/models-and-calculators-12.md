---
title: "NFL — additional Python functions — Models and calculators: opponent_adjusted–touchback_yardline"
sidebar_label: "Models and calculators: opponent_adjusted–touchback_yardline"
sidebar_position: 29
description: "NFL — additional Python functions — Models and calculators: opponent_adjusted–touchback_yardline — function reference in sdv-py, the SportsDataverse Python package."
---
# NFL — additional Python functions — Models and calculators: opponent_adjusted–touchback_yardline

### opponent_adjusted_ridge {#opponent_adjusted_ridge}

`opponent_adjusted_ridge(plays: 'pl.DataFrame', *, off_col: 'str', def_col: 'str', home_col: 'str', resp_col: 'str', lam: 'float', penalize_home: 'bool | float' = False, hfa_col: 'str | None' = None, weight_col: 'str | None' = None, home_prior: 'float' = 0.0) -> 'tuple[pl.DataFrame, float, float]'`

Ridge-regress `resp_col` on offense + defense team indicators + HFA.

League-agnostic (column names are arguments): builds the full offense/defense-indicator +
intercept + home design and solves the ridge normal equations `beta = (X'WX + lam*R)^-1
X'Wy`. Only team coefficients are penalized; the intercept (and, unless `penalize_home`,
the home term) is free. Moved (T7.2) from `sportsdataverse.nfl.nfl_ratings`. Callers: NFL
ratings, CFB adjusted EPA (via `hfa_col`) and basketball team strength (via `weight_col`);
`cfb_ratings` uses the different `dropped_level_ridge`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `plays` | `DataFrame` |  | One row per play. Rows with a null `off_col` / `def_col` / `resp_col` must be filtered by the caller. |
| `off_col` | `str` |  | Column naming the offense (possession) team. |
| `def_col` | `str` |  | Column naming the defense team. |
| `home_col` | `str` |  | Column naming the home team (HFA indicator is `off_col == home_col`). |
| `resp_col` | `str` |  | Numeric response column (e.g. `epa`). |
| `lam` | `float` |  | Ridge penalty applied to the team coefficients. |
| `penalize_home` | `bool \| float` | `False` | Also penalize the home-field coefficient (default False): True by `lam`, a number by that penalty, pulling it toward `home_prior`. |
| `hfa_col` | `str \| None` | `None` | Numeric column used as the home regressor as-is (e.g. CFB's `+1` home offense / `0` neutral site / `-1` away), in place of the `off_col == home_col` indicator, which then goes unused. Must not contain nulls (raises `ValueError`). |
| `weight_col` | `str \| None` | `None` | Optional per-row weight `W` (each finite and > 0, else `ValueError`): a row standing for that many identical rows, with `resp_col` their mean, gives the uncollapsed fit's coefficients. |
| `home_prior` | `float` | `0.0` | The value a penalized home coefficient shrinks toward (default 0; with no home contrast it is the returned home coefficient). |

**Returns**

A `(frame, intercept, home_coef)` tuple: `frame` has one row per team (`team_id` Utf8, `off_coef` / `def_coef` Float64); `intercept` is the league baseline; `home_coef` the fitted HFA in response units. Zero-row frame + `(0.0, 0.0)` on empty input.

**Example**

```python
from sportsdataverse.nfl.nfl_ratings import opponent_adjusted_ridge
frame, intercept, hfa = opponent_adjusted_ridge(
    plays, off_col="posteam", def_col="defteam",
    home_col="home_team", resp_col="epa", lam=200.0,
)
frame.sort("off_coef", descending=True).head()
```

### pressure_pairs {#pressure_pairs}

`pressure_pairs(pbp: 'pl.DataFrame') -> 'pl.DataFrame'`

Per (season, off_team, def_team) dropbacks + pressures (matchup grid).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | nflverse play-by-play with `season`, `posteam`, `defteam` and the dropback / pressure flags. |

**Returns**

One row per (`season`, `off_team`, `def_team`) matchup, with `dropbacks` and `pressures` (Int64), sorted by season and teams. A zero-row frame with that schema when the input has no dropbacks.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season of the matchup aggregate. |
| `off_team` | String | Offense team abbreviation. |
| `def_team` | String | Defense team abbreviation. |
| `dropbacks` | Int64 | Offense dropbacks in the matchup. |
| `pressures` | Int64 | Sacks plus QB hits in the matchup. |

### special_teams_ratings {#special_teams_ratings}

`special_teams_ratings(plays: 'pl.DataFrame', *, config: 'RatingsConfig | None' = None) -> 'pl.DataFrame'`

One row per team: opponent-adjusted special-teams EPA per play.

Reuses `opponent_adjusted_ridge` (no forked solver) restricted to
`special == 1` plays with `resp_col="epa"`; `adj_st_epa` is the
`off_coef` (the special-teams unit acting as "offense" on the play).
Teams appearing anywhere in `plays` but on no special-teams play get
the documented neutral fill `adj_st_epa = 0.0`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `plays` | `DataFrame` |  | An `load_nfl_pbp`-schema frame carrying `posteam`, `defteam`, `home_team`, `epa`, `special`. Not pre-filtered -- this function selects the ST plays itself. |
| `config` | `RatingsConfig \| None` | `None` | Tuning knobs (only `ridge_lambda` is consulted); defaults to `RatingsConfig`. |

**Returns**

One row per `team_id` (Utf8) with `adj_st_epa` (Float64). Zero-row, correctly-typed when `plays` is empty.

| col_name | type | description |
|---|---|---|
| `team_id` | String | Team abbreviation taken from the play-by-play posteam column; the table has one row per team that appears as the possession team anywhere in the input plays. |
| `adj_st_epa` | Float64 | Opponent-adjusted special-teams EPA per play. It is the team's ridge-regression coefficient when acting as the possession team on special-teams plays (special == 1), adjusted for opponent and home field. It is 0.0 for teams with no special-teams plays. |

**Example**

```python
from sportsdataverse.nfl.nfl_ratings import special_teams_ratings
st = special_teams_ratings(pbp)
st.sort("adj_st_epa", descending=True).head()
```

### team_pressure_rates {#team_pressure_rates}

`team_pressure_rates(pbp: 'pl.DataFrame') -> 'pl.DataFrame'`

Per (season, team) raw pressure rates, both sides of the ball.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | nflverse-format pbp with `season` / `posteam` / `defteam` / `qb_dropback` / `sack` / `qb_hit`. |

**Returns**

Per `(season, team)`: `dropbacks_off`, `pressures_allowed`, `pressure_rate_allowed`, `dropbacks_def`, `pressures_generated`, `pressure_rate_generated`. Empty input yields a zero-row frame.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season of the aggregate. |
| `team` | String | Team abbreviation. |
| `dropbacks_off` | Int64 | Offensive dropbacks (qb_dropback plays). |
| `pressures_allowed` | Int64 | Sacks plus QB hits allowed on the team's own dropbacks. |
| `pressure_rate_allowed` | Float64 | pressures_allowed / dropbacks_off. |
| `dropbacks_def` | Int64 | Opponent dropbacks faced on defense. |
| `pressures_generated` | Int64 | Sacks plus QB hits generated against opponent dropbacks. |
| `pressure_rate_generated` | Float64 | pressures_generated / dropbacks_def. |

**Example**

```python
from sportsdataverse.nfl import load_nfl_pbp
from sportsdataverse.nfl.nfl_line_grades import team_pressure_rates
rates = team_pressure_rates(load_nfl_pbp([2023]))
print(rates.sort("pressure_rate_generated", descending=True).head())
```

### touchback_yardline_expr {#touchback_yardline_expr}

`touchback_yardline_expr(season: 'pl.Expr') -> 'pl.Expr'`

Polars form of `touchback_yardline` for a `season` column expression.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `Expr` |  | Integer season expression (`pl.col("season")`). |

**Returns**

An `Int64` expression of the touchback yards-to-endzone per row.

**Example**

```python
import polars as pl
from sportsdataverse.nfl.model_vars import touchback_yardline_expr

df = pl.DataFrame({"season": [2015, 2016, 2024, 2025]})
print(df.select(touchback_yardline_expr(pl.col("season"))).to_series().to_list())
```
