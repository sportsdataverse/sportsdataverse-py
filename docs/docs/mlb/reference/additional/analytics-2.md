---
title: "MLB — additional Python functions — Analytics: siera_like–x_era"
sidebar_label: "Analytics: siera_like–x_era"
sidebar_position: 9
description: "MLB — additional Python functions — Analytics: siera_like–x_era — function reference in sdv-py, the SportsDataverse Python package."
---
# MLB — additional Python functions — Analytics: siera_like–x_era

### siera_like {#siera_like}

`siera_like(pitches: 'pl.DataFrame', season: 'int', *, season_type: 'str' = 'regular', return_as_pandas: 'bool' = False) -> "'Union[pl.DataFrame, pd.DataFrame]'"`

SIERA-like ERA estimator from K%/BB%/GB% (**experimental / provisional**).

Evaluates the published SIERA functional form with
`mlb_pitching_constants.siera_coef`, which are **SEEDED literature
placeholders** (not yet OLS-fitted — the Task-4.2 next-season-ERA fit has
not landed). Treat the output as directionally indicative, not a calibrated
ERA; use `x_era` (oracle-gated vs Savant's xERA) for a fitted number.
The frame is first cut to one season type by Savant's `game_type`, as in
`x_era`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pitches` | `DataFrame` |  | Raw pitch frame carrying `pitcher`, `events`, `game_type` and (optionally) `bb_type`. |
| `season` | `int` |  | Season year (unused in the formula itself, carried through for join convenience with `x_era`). |
| `season_type` | `str` | `'regular'` | `"regular"` (default, `game_type == "R"`) or `"postseason"` (`game_type` in `F`/`D`/`L`/`W`). |
| `return_as_pandas` | `bool` | `False` | When `True`, return a `pandas.DataFrame`. |

**Returns**

`pitcher`, `season`, `k_pct`, `bb_pct`, `gb_pct`, `siera_like` over the chosen season type's plate appearances only. Empty input, or input with no rows of that season type, returns a zero-row frame with this schema.

| col_name | type | description |
|---|---|---|
| `pitcher` | Int64 | MLB Advanced Media (MLBAM) id for the pitcher. |
| `season` | Int64 | Season year (carried through for join convenience with x_era). |
| `k_pct` | Float64 | Strikeout rate (strikeouts / batters faced). |
| `bb_pct` | Float64 | Walk rate (walks + HBP / batters faced). |
| `gb_pct` | Float64 | Ground-ball rate among batted balls. |
| `siera_like` | Float64 | SIERA-like ERA estimate from the fitted K%/BB%/GB% OLS coefficients. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `season_type` is unknown, or `pitches` has rows but no `game_type` column. |

**Example**

```python
from sportsdataverse.mlb.mlb_pitch_era import siera_like
out = siera_like(raw_pitches, 2024)
print(out.sort("siera_like").head())
```

### tto_penalty_table {#tto_penalty_table}

`tto_penalty_table(feats: 'pl.DataFrame', *, return_as_pandas: 'bool' = False) -> "'Union[pl.DataFrame, pd.DataFrame]'"`

Observed mean run value by times-through-order, with the penalty vs TTO=1.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `feats` | `DataFrame` |  | Output of `sportsdataverse.mlb.mlb_pitch_features.add_sequence_features` (needs `times_through_order` and `run_value`). |
| `return_as_pandas` | `bool` | `False` | When `True`, return a `pandas.DataFrame`. |

**Returns**

`times_through_order`, `mean_run_value`, `penalty_vs_first` (`mean_run_value` minus the TTO=1 mean run value), `n`. Empty input returns a zero-row frame with this schema.

| col_name | type | description |
|---|---|---|
| `times_through_order` | Int64 | Times through the batting order (1-3). |
| `mean_run_value` | Float64 | Mean observed run value for pitches at this TTO level. |
| `penalty_vs_first` | Float64 | mean_run_value minus the TTO=1 mean run value. |
| `n` | Int64 | Number of pitches observed at this TTO level. |

**Example**

```python
from sportsdataverse.mlb.mlb_pitch_features import pitch_features, add_sequence_features
from sportsdataverse.mlb.mlb_pitch_fatigue import tto_penalty_table
feats = add_sequence_features(pitch_features(raw_pitches))
out = tto_penalty_table(feats)
print(out.sort("times_through_order"))
```

### x_era {#x_era}

`x_era(pitches: 'pl.DataFrame', season: 'int', *, season_type: 'str' = 'regular', return_as_pandas: 'bool' = False) -> "'Union[pl.DataFrame, pd.DataFrame]'"`

Parametric xERA from Statcast expected wOBA allowed.

The frame is first cut to one season type by Savant's `game_type`
(`sportsdataverse.mlb.mlb_hitting_constants.filter_season_type`), so
spring training, exhibition and All-Star batted balls never count. Nothing
is fit: a `season_type="postseason"` table converts postseason expected
wOBA allowed to the ERA scale with the same regular-season league
baselines (league ERA, league wOBA, wOBA scale, PA per 9) as the regular
table, so the two are on one scale.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pitches` | `DataFrame` |  | Raw (or feature-substrate) pitch frame carrying `pitcher`, `estimated_woba_using_speedangle` and `game_type`. |
| `season` | `int` |  | Season year (selects the league baseline via `sportsdataverse.mlb.mlb_pitching_constants.get_baselines`). |
| `season_type` | `str` | `'regular'` | `"regular"` (default, `game_type == "R"`) or `"postseason"` (`game_type` in `F`/`D`/`L`/`W`). |
| `return_as_pandas` | `bool` | `False` | When `True`, return a `pandas.DataFrame`. |

**Returns**

`pitcher`, `season`, `x_woba`, `x_era` over the chosen season type's batted balls only. Empty input, or input with no rows of that season type, returns a zero-row frame with this schema.

| col_name | type | description |
|---|---|---|
| `pitcher` | Int64 | Whether the position is a pitcher. |
| `season` | Int64 | Season year. |
| `x_woba` | Float64 | Expected wOBA allowed, the mean of Statcast estimated_woba_using_speedangle over the pitcher's pitches that carry one (batted balls). |
| `x_era` | Float64 | Parametric xERA, league ERA + (x_woba - league wOBA) / wOBA scale * PA per 9, from the season's league baselines. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `season_type` is unknown, or `pitches` has rows but no `game_type` column. |

**Example**

```python
from sportsdataverse.mlb.mlb_pitch_era import x_era
out = x_era(raw_pitches, 2024)
print(out.sort("x_era").head())
```
