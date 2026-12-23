---
title: "College football — additional Python functions — Models and calculators: calculate_fourth–cfb_predict"
sidebar_label: "Models and calculators: calculate_fourth–cfb_predict"
sidebar_position: 10
description: "College football — additional Python functions — Models and calculators: calculate_fourth–cfb_predict — function reference in sdv-py, the SportsDataverse Python package."
---
# College football — additional Python functions — Models and calculators: calculate_fourth–cfb_predict

### calculate_fourth_down {#calculate_fourth_down}

`calculate_fourth_down(df: 'pl.DataFrame', *, season: 'int | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | _pd.DataFrame'`

Fourth-down conversion model output for each row.

Mirrors the shape of `sportsdataverse.nfl`'s calculators. Rows may come
from a play-by-play frame or be typed by hand to ask a hypothetical; only
the model card's declared columns are required, and extra columns pass
through untouched.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `df` | `DataFrame` |  | Frame carrying `down`, `distance`, `yards_to_goal`, `posteam_total`, `posteam_spread`, plus either a `season` column or the `season` argument when the model consumes an era feature. |
| `season` | `int \| None` | `None` | Season used to derive era columns when `df` has none. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

`df` with `fd_conversion_prob` (probability the gain reaches `distance`) and `fd_expected_yards` appended. Input columns are preserved, so chaining two calculators is lossless.

| col_name | type | description |
|---|---|---|
| `fd_conversion_prob` | Float64 | Probability that the modeled gain reaches the distance needed to convert on fourth down. |
| `fd_expected_yards` | Float64 | Mean gain in yards across the fourth-down model’s predicted gain distribution. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | When a declared feature is missing; the message names each absent column and the model that wanted it. |

**Example**

```python
from sportsdataverse.cfb import calculate_fourth_down
calculate_fourth_down(df, season=2024)
```

### calculate_qbr {#calculate_qbr}

`calculate_qbr(df: 'pl.DataFrame', *, season: 'int | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | _pd.DataFrame'`

Model QBR for each row.

Mirrors the shape of `sportsdataverse.nfl`'s calculators. Rows may come
from a play-by-play frame or be typed by hand to ask a hypothetical; only
the model card's declared columns are required, and extra columns pass
through untouched.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `df` | `DataFrame` |  | Frame carrying `qbr_epa`, `sack_epa`, `pass_epa`, `rush_epa`, `pen_epa`, plus either a `season` column or the `season` argument when the model consumes an era feature. |
| `season` | `int \| None` | `None` | Season used to derive era columns when `df` has none. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

`df` with a `qbr` column appended. Input columns are preserved, so chaining two calculators is lossless.

| col_name | type | description |
|---|---|---|
| `qbr` | Float64 | Model estimate of quarterback rating for this row. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | When a declared feature is missing; the message names each absent column and the model that wanted it. |

**Example**

```python
from sportsdataverse.cfb import calculate_qbr
calculate_qbr(df, season=2024)
```

### calculate_two_point_probability {#calculate_two_point_probability}

`calculate_two_point_probability(df: 'pl.DataFrame', *, season: 'int | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | _pd.DataFrame'`

Two-point conversion success probability.

Mirrors the shape of `sportsdataverse.nfl`'s calculators. Rows may come
from a play-by-play frame or be typed by hand to ask a hypothetical; only
the model card's declared columns are required, and extra columns pass
through untouched.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `df` | `DataFrame` |  | Frame carrying `posteam_spread`, `posteam_total` and `pos_score_diff`, the scoring team's margin after the touchdown and before the try. A play-by-play frame (one with `pos_score_diff_start`) is scored as `cfb_pbp` scores `prob_2pt`: `pos_score_diff_start + 6` on an offensive touchdown (`(pass_td \| rush_td) & offense_score_play`), else `pos_score_diff_start`, which is all it reads when those columns are absent. Its own `pos_score_diff`, the scoreboard after the play with the try in it, is not read. |
| `season` | `int \| None` | `None` | Unused by this model (it consumes no era feature); accepted so every calculator shares one signature. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

`df` with a `two_pt_prob` column appended. Input columns are preserved, so chaining two calculators is lossless.

| col_name | type | description |
|---|---|---|
| `two_pt_prob` | Float64 | Estimated probability of converting a two-point try. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | When a declared feature is missing; the message names each absent column and the model that wanted it. |

**Example**

```python
from sportsdataverse.cfb import calculate_two_point_probability
calculate_two_point_probability(df)
```

### calculate_win_probability {#calculate_win_probability}

`calculate_win_probability(df: 'pl.DataFrame', *, season: 'int | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | _pd.DataFrame'`

Win probability for each row.

Selects the booster the way the pipeline does: `wp_spread` when the frame
carries a `spread_time` column, `wp_naive` otherwise. The naive model is
the spread model minus that single feature, so which one applies is decided
by whether the caller has spread information at all.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `df` | `DataFrame` |  | Frame carrying the win-probability features. Include `spread_time` to use the spread model. |
| `season` | `int \| None` | `None` | Unused by these models; accepted for signature consistency. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

`df` with a `wp` column appended.

| col_name | type | description |
|---|---|---|
| `wp` | Float64 | Estimated win probability for the team in possession. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | When a declared feature is missing; the message names the model actually selected, so a caller can tell which contract failed. |

**Example**

```python
from sportsdataverse.cfb import calculate_win_probability
calculate_win_probability(pbp)
```

### calculate_wpa {#calculate_wpa}

`calculate_wpa(df: 'pl.DataFrame', *, season: 'int | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | _pd.DataFrame'`

Win probability added: the change in WP across a play.

Recomputes `wp` when it is absent. Requires `wp_end` for the same reason
`calculate_epa` requires `ep_end`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `df` | `DataFrame` |  | Frame with the WP features and a `wp_end` column. |
| `season` | `int \| None` | `None` | Unused by these models; accepted for signature consistency. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

`df` with `wp` (if it was absent) and `wpa` appended.

| col_name | type | description |
|---|---|---|
| `wpa` | Float64 | Win probability after the play minus win probability before it. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | When `wp_end` is missing, or a WP feature is. |

**Example**

```python
from sportsdataverse.cfb import calculate_wpa
calculate_wpa(pbp)
```

### calculate_xpass {#calculate_xpass}

`calculate_xpass(df: 'pl.DataFrame', *, season: 'int | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | _pd.DataFrame'`

Expected pass probability for each row.

Mirrors the shape of `sportsdataverse.nfl`'s calculators. Rows may come
from a play-by-play frame or be typed by hand to ask a hypothetical; only
the model card's declared columns are required, and extra columns pass
through untouched.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `df` | `DataFrame` |  | Frame carrying `down`, `distance`, `yards_to_goal`, `pos_score_diff`, `TimeSecsRem`, `period`, plus either a `season` column or the `season` argument when the model consumes an era feature. |
| `season` | `int \| None` | `None` | Season used to derive era columns when `df` has none. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

`df` with an `xpass` column (probability the play is a pass) appended. Input columns are preserved, so chaining two calculators is lossless.

| col_name | type | description |
|---|---|---|
| `xpass` | Float64 | Estimated probability of a pass attempt given the game state. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | When a declared feature is missing; the message names each absent column and the model that wanted it. |

**Example**

```python
from sportsdataverse.cfb import calculate_xpass
calculate_xpass(df, season=2024)
```

### cfb_adjusted_breakdowns {#cfb_adjusted_breakdowns}

`cfb_adjusted_breakdowns(plays: 'pl.DataFrame | pd.DataFrame', *, metrics: 'Sequence[str] | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Season opponent-adjusted team breakdowns, shrunk toward the league mean for display.

Each breakdown is a slice of the plays `cfb_adjusted_epa` scores (the pass and rush plays that are not
garbage time by the score-margin rule) and a response: EPA, the EPA success flag or the EPA explosive flag. The
slice goes through the same opponent fit as `cfb_adjusted_epa` with that response in place of EPA, then the
displayed value is shrunk toward the league mean by `n / (n + k)` (see the module docstring). Breakdowns whose
adjustment did not improve their reliability are published as the raw value with the same shrinkage and a null
`_adj`. In-sample and descriptive: the fit uses the whole season.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `plays` | `DataFrame \| DataFrame` |  | A cfbfastR-schema play-by-play frame (polars or pandas) with the columns `cfb_adjusted_epa` reads, plus the ones each requested breakdown slices on: `EPA_success` (or `epa_success`), `EPA_explosive`, `start.down` (or `down`), `standard_down`, `passing_down`, `period`, `pass` and `rush`. One season at a time. |
| `metrics` | `Sequence[str] \| None` | `None` | Breakdown names to return, in that order (default: every published one). Each name covers both sides that are published for it. |
| `return_as_pandas` | `bool` | `False` | Return a pandas `DataFrame` instead of polars. |

**Returns**

One row per team rated in any requested breakdown: `team_id`, `pos_team`, then for each published breakdown and side (`off` = the team's offense, `def` = its defense) `<metric>_<side>_raw`, `_adj` (null when the breakdown is published raw), `_shrunk` (the display value), `_n` (plays) and `_rank` (on `_shrunk`; offense highest first, defense lowest first). A team needs two or more games with plays on both sides of the slice to be rated in it. No rows when every play is garbage time.

| col_name | type | description |
|---|---|---|
| `team_id` | String | Team ESPN id (character join key). |
| `pos_team` | String | Team name as ESPN spells it in the play-by-play. |
| `epa_all_off_raw` | Float64 | Raw EPA per play the offense gained on all downs (pass and rush plays outside garbage time). |
| `epa_all_off_adj` | Float64 | Opponent-adjusted EPA per play the offense gained on all downs (league mean plus the team's mean per-game residual against its opponents' fitted strength). |
| `epa_all_off_shrunk` | Float64 | Display value: the adjusted EPA per play the offense gained on all downs, shrunk toward the league mean by n / (n + 222.5). |
| `epa_all_off_n` | Int64 | Plays behind the offense values: its plays on all downs outside garbage time, pass and rush only (the n in the shrinkage). |
| `epa_all_off_rank` | Float64 | Rank of epa_all_off_shrunk (highest = 1, ties averaged). |
| `epa_all_def_raw` | Float64 | Raw EPA per play the defense allowed on all downs (pass and rush plays outside garbage time). |
| `epa_all_def_adj` | Float64 | Opponent-adjusted EPA per play the defense allowed on all downs (league mean plus the team's mean per-game residual against its opponents' fitted strength). |
| `epa_all_def_shrunk` | Float64 | Display value: the adjusted EPA per play the defense allowed on all downs, shrunk toward the league mean by n / (n + 244.2). |
| `epa_all_def_n` | Int64 | Plays behind the defense values: its plays on all downs outside garbage time, pass and rush only (the n in the shrinkage). |
| `epa_all_def_rank` | Float64 | Rank of epa_all_def_shrunk (lowest = 1, ties averaged). |
| `success_all_off_raw` | Float64 | Raw success rate (share of plays with positive EPA) the offense gained on all downs (pass and rush plays outside garbage time). |
| `success_all_off_adj` | Float64 | Opponent-adjusted success rate (share of plays with positive EPA) the offense gained on all downs (league mean plus the team's mean per-game residual against its opponents' fitted strength). |
| `success_all_off_shrunk` | Float64 | Display value: the adjusted success rate (share of plays with positive EPA) the offense gained on all downs, shrunk toward the league mean by n / (n + 199.4). |
| `success_all_off_n` | Int64 | Plays behind the offense values: its plays on all downs outside garbage time, pass and rush only (the n in the shrinkage). |
| `success_all_off_rank` | Float64 | Rank of success_all_off_shrunk (highest = 1, ties averaged). |
| `success_all_def_raw` | Float64 | Raw success rate (share of plays with positive EPA) the defense allowed on all downs (pass and rush plays outside garbage time). |
| `success_all_def_adj` | Float64 | Opponent-adjusted success rate (share of plays with positive EPA) the defense allowed on all downs (league mean plus the team's mean per-game residual against its opponents' fitted strength). |
| `success_all_def_shrunk` | Float64 | Display value: the adjusted success rate (share of plays with positive EPA) the defense allowed on all downs, shrunk toward the league mean by n / (n + 229.4). |
| `success_all_def_n` | Int64 | Plays behind the defense values: its plays on all downs outside garbage time, pass and rush only (the n in the shrinkage). |
| `success_all_def_rank` | Float64 | Rank of success_all_def_shrunk (lowest = 1, ties averaged). |
| `epa_early_down_off_raw` | Float64 | Raw EPA per play the offense gained on first and second downs (pass and rush plays outside garbage time). |
| `epa_early_down_off_adj` | Float64 | Opponent-adjusted EPA per play the offense gained on first and second downs (league mean plus the team's mean per-game residual against its opponents' fitted strength). |
| `epa_early_down_off_shrunk` | Float64 | Display value: the adjusted EPA per play the offense gained on first and second downs, shrunk toward the league mean by n / (n + 205.8). |
| `epa_early_down_off_n` | Int64 | Plays behind the offense values: its plays on first and second downs outside garbage time, pass and rush only (the n in the shrinkage). |
| `epa_early_down_off_rank` | Float64 | Rank of epa_early_down_off_shrunk (highest = 1, ties averaged). |
| `epa_early_down_def_raw` | Float64 | Raw EPA per play the defense allowed on first and second downs (pass and rush plays outside garbage time). |
| `epa_early_down_def_adj` | Float64 | Opponent-adjusted EPA per play the defense allowed on first and second downs (league mean plus the team's mean per-game residual against its opponents' fitted strength). |
| `epa_early_down_def_shrunk` | Float64 | Display value: the adjusted EPA per play the defense allowed on first and second downs, shrunk toward the league mean by n / (n + 233.3). |
| `epa_early_down_def_n` | Int64 | Plays behind the defense values: its plays on first and second downs outside garbage time, pass and rush only (the n in the shrinkage). |
| `epa_early_down_def_rank` | Float64 | Rank of epa_early_down_def_shrunk (lowest = 1, ties averaged). |
| `epa_standard_down_off_raw` | Float64 | Raw EPA per play the offense gained on standard downs (pass and rush plays outside garbage time). |
| `epa_standard_down_off_adj` | Float64 | Opponent-adjusted EPA per play the offense gained on standard downs (league mean plus the team's mean per-game residual against its opponents' fitted strength). |
| `epa_standard_down_off_shrunk` | Float64 | Display value: the adjusted EPA per play the offense gained on standard downs, shrunk toward the league mean by n / (n + 252.8). |
| `epa_standard_down_off_n` | Int64 | Plays behind the offense values: its plays on standard downs outside garbage time, pass and rush only (the n in the shrinkage). |
| `epa_standard_down_off_rank` | Float64 | Rank of epa_standard_down_off_shrunk (highest = 1, ties averaged). |
| `epa_standard_down_def_raw` | Float64 | Raw EPA per play the defense allowed on standard downs (pass and rush plays outside garbage time). |
| `epa_standard_down_def_adj` | Float64 | Opponent-adjusted EPA per play the defense allowed on standard downs (league mean plus the team's mean per-game residual against its opponents' fitted strength). |
| `epa_standard_down_def_shrunk` | Float64 | Display value: the adjusted EPA per play the defense allowed on standard downs, shrunk toward the league mean by n / (n + 233.7). |
| `epa_standard_down_def_n` | Int64 | Plays behind the defense values: its plays on standard downs outside garbage time, pass and rush only (the n in the shrinkage). |
| `epa_standard_down_def_rank` | Float64 | Rank of epa_standard_down_def_shrunk (lowest = 1, ties averaged). |
| `epa_first_half_off_raw` | Float64 | Raw EPA per play the offense gained on first-half plays (pass and rush plays outside garbage time). |
| `epa_first_half_off_adj` | Float64 | Always null: EPA per play on first-half plays for the offense is published raw: the opponent adjustment did not pass the pre-registered reliability rule. |
| `epa_first_half_off_shrunk` | Float64 | Display value: the raw EPA per play the offense gained on first-half plays, shrunk toward the league mean by n / (n + 216.5). |
| `epa_first_half_off_n` | Int64 | Plays behind the offense values: its first-half plays outside garbage time, pass and rush only (the n in the shrinkage). |
| `epa_first_half_off_rank` | Float64 | Rank of epa_first_half_off_shrunk (highest = 1, ties averaged). |
| `epa_first_half_def_raw` | Float64 | Raw EPA per play the defense allowed on first-half plays (pass and rush plays outside garbage time). |
| `epa_first_half_def_adj` | Float64 | Always null: EPA per play on first-half plays for the defense is published raw: the opponent adjustment did not pass the pre-registered reliability rule. |
| `epa_first_half_def_shrunk` | Float64 | Display value: the raw EPA per play the defense allowed on first-half plays, shrunk toward the league mean by n / (n + 280.3). |
| `epa_first_half_def_n` | Int64 | Plays behind the defense values: its first-half plays outside garbage time, pass and rush only (the n in the shrinkage). |
| `epa_first_half_def_rank` | Float64 | Rank of epa_first_half_def_shrunk (lowest = 1, ties averaged). |
| `epa_pass_off_raw` | Float64 | Raw EPA per play the offense gained on pass plays outside garbage time. |
| `epa_pass_off_adj` | Float64 | Always null: EPA per play on pass plays for the offense is published raw: the opponent adjustment did not pass the pre-registered reliability rule. |
| `epa_pass_off_shrunk` | Float64 | Display value: the raw EPA per play the offense gained on pass plays, shrunk toward the league mean by n / (n + 183.4). |
| `epa_pass_off_n` | Int64 | Plays behind the offense values: its pass plays outside garbage time (the n in the shrinkage). |
| `epa_pass_off_rank` | Float64 | Rank of epa_pass_off_shrunk (highest = 1, ties averaged). |
| `success_pass_off_raw` | Float64 | Raw success rate (share of plays with positive EPA) the offense gained on pass plays outside garbage time. |
| `success_pass_off_adj` | Float64 | Opponent-adjusted success rate (share of plays with positive EPA) the offense gained on pass plays (league mean plus the team's mean per-game residual against its opponents' fitted strength). |
| `success_pass_off_shrunk` | Float64 | Display value: the adjusted success rate (share of plays with positive EPA) the offense gained on pass plays, shrunk toward the league mean by n / (n + 133). |
| `success_pass_off_n` | Int64 | Plays behind the offense values: its pass plays outside garbage time (the n in the shrinkage). |
| `success_pass_off_rank` | Float64 | Rank of success_pass_off_shrunk (highest = 1, ties averaged). |
| `epa_rush_off_raw` | Float64 | Raw EPA per play the offense gained on rush plays outside garbage time. |
| `epa_rush_off_adj` | Float64 | Always null: EPA per play on rush plays for the offense is published raw: the opponent adjustment did not pass the pre-registered reliability rule. |
| `epa_rush_off_shrunk` | Float64 | Display value: the raw EPA per play the offense gained on rush plays, shrunk toward the league mean by n / (n + 293.1). |
| `epa_rush_off_n` | Int64 | Plays behind the offense values: its rush plays outside garbage time (the n in the shrinkage). |
| `epa_rush_off_rank` | Float64 | Rank of epa_rush_off_shrunk (highest = 1, ties averaged). |
| `epa_rush_def_raw` | Float64 | Raw EPA per play the defense allowed on rush plays outside garbage time. |
| `epa_rush_def_adj` | Float64 | Always null: EPA per play on rush plays for the defense is published raw: the opponent adjustment did not pass the pre-registered reliability rule. |
| `epa_rush_def_shrunk` | Float64 | Display value: the raw EPA per play the defense allowed on rush plays, shrunk toward the league mean by n / (n + 275.9). |
| `epa_rush_def_n` | Int64 | Plays behind the defense values: its rush plays outside garbage time (the n in the shrinkage). |
| `epa_rush_def_rank` | Float64 | Rank of epa_rush_def_shrunk (lowest = 1, ties averaged). |
| `success_rush_off_raw` | Float64 | Raw success rate (share of plays with positive EPA) the offense gained on rush plays outside garbage time. |
| `success_rush_off_adj` | Float64 | Opponent-adjusted success rate (share of plays with positive EPA) the offense gained on rush plays (league mean plus the team's mean per-game residual against its opponents' fitted strength). |
| `success_rush_off_shrunk` | Float64 | Display value: the adjusted success rate (share of plays with positive EPA) the offense gained on rush plays, shrunk toward the league mean by n / (n + 210). |
| `success_rush_off_n` | Int64 | Plays behind the offense values: its rush plays outside garbage time (the n in the shrinkage). |
| `success_rush_off_rank` | Float64 | Rank of success_rush_off_shrunk (highest = 1, ties averaged). |
| `success_rush_def_raw` | Float64 | Raw success rate (share of plays with positive EPA) the defense allowed on rush plays outside garbage time. |
| `success_rush_def_adj` | Float64 | Opponent-adjusted success rate (share of plays with positive EPA) the defense allowed on rush plays (league mean plus the team's mean per-game residual against its opponents' fitted strength). |
| `success_rush_def_shrunk` | Float64 | Display value: the adjusted success rate (share of plays with positive EPA) the defense allowed on rush plays, shrunk toward the league mean by n / (n + 169). |
| `success_rush_def_n` | Int64 | Plays behind the defense values: its rush plays outside garbage time (the n in the shrinkage). |
| `success_rush_def_rank` | Float64 | Rank of success_rush_def_shrunk (lowest = 1, ties averaged). |
| `epa_pass_def_raw` | Float64 | Raw EPA per play the defense allowed on pass plays outside garbage time. |
| `epa_pass_def_adj` | Float64 | Always null: EPA per play on pass plays for the defense is published raw: the opponent adjustment did not pass the pre-registered reliability rule. |
| `epa_pass_def_shrunk` | Float64 | Display value: the raw EPA per play the defense allowed on pass plays, shrunk toward the league mean by n / (n + 387.6). |
| `epa_pass_def_n` | Int64 | Plays behind the defense values: its pass plays outside garbage time (the n in the shrinkage). |
| `epa_pass_def_rank` | Float64 | Rank of epa_pass_def_shrunk (lowest = 1, ties averaged). |
| `success_pass_def_raw` | Float64 | Raw success rate (share of plays with positive EPA) the defense allowed on pass plays outside garbage time. |
| `success_pass_def_adj` | Float64 | Always null: success rate (share of plays with positive EPA) on pass plays for the defense is published raw: the opponent adjustment did not pass the pre-registered reliability rule. |
| `success_pass_def_shrunk` | Float64 | Display value: the raw success rate (share of plays with positive EPA) the defense allowed on pass plays, shrunk toward the league mean by n / (n + 335.2). |
| `success_pass_def_n` | Int64 | Plays behind the defense values: its pass plays outside garbage time (the n in the shrinkage). |
| `success_pass_def_rank` | Float64 | Rank of success_pass_def_shrunk (lowest = 1, ties averaged). |
| `epa_passing_down_off_raw` | Float64 | Raw EPA per play the offense gained on passing downs (pass and rush plays outside garbage time). |
| `epa_passing_down_off_adj` | Float64 | Always null: EPA per play on passing downs for the offense is published raw: the opponent adjustment did not pass the pre-registered reliability rule. |
| `epa_passing_down_off_shrunk` | Float64 | Display value: the raw EPA per play the offense gained on passing downs, shrunk toward the league mean by n / (n + 245.3). |
| `epa_passing_down_off_n` | Int64 | Plays behind the offense values: its plays on passing downs outside garbage time, pass and rush only (the n in the shrinkage). |
| `epa_passing_down_off_rank` | Float64 | Rank of epa_passing_down_off_shrunk (highest = 1, ties averaged). |
| `epa_q1_off_raw` | Float64 | Raw EPA per play the offense gained on first-quarter plays (pass and rush plays outside garbage time). |
| `epa_q1_off_adj` | Float64 | Always null: EPA per play on first-quarter plays for the offense is published raw: the opponent adjustment did not pass the pre-registered reliability rule. |
| `epa_q1_off_shrunk` | Float64 | Display value: the raw EPA per play the offense gained on first-quarter plays, shrunk toward the league mean by n / (n + 165.2). |
| `epa_q1_off_n` | Int64 | Plays behind the offense values: its first-quarter plays outside garbage time, pass and rush only (the n in the shrinkage). |
| `epa_q1_off_rank` | Float64 | Rank of epa_q1_off_shrunk (highest = 1, ties averaged). |
| `explosive_rate_off_raw` | Float64 | Raw explosive-play rate (pass EPA at least 2.4, rush EPA at least 1.8) the offense gained on all downs (pass and rush plays outside garbage time). |
| `explosive_rate_off_adj` | Float64 | Always null: explosive-play rate (pass EPA at least 2.4, rush EPA at least 1.8) on all downs for the offense is published raw: the opponent adjustment did not pass the pre-registered reliability rule. |
| `explosive_rate_off_shrunk` | Float64 | Display value: the raw explosive-play rate (pass EPA at least 2.4, rush EPA at least 1.8) the offense gained on all downs, shrunk toward the league mean by n / (n + 799.6). |
| `explosive_rate_off_n` | Int64 | Plays behind the offense values: its plays on all downs outside garbage time, pass and rush only (the n in the shrinkage). |
| `explosive_rate_off_rank` | Float64 | Rank of explosive_rate_off_shrunk (highest = 1, ties averaged). |
| `success_late_down_off_raw` | Float64 | Raw success rate (share of plays with positive EPA) the offense gained on third and fourth downs (pass and rush plays outside garbage time). |
| `success_late_down_off_adj` | Float64 | Always null: success rate (share of plays with positive EPA) on third and fourth downs is never opponent-adjusted; it is published raw with shrinkage. |
| `success_late_down_off_shrunk` | Float64 | Display value: the raw success rate (share of plays with positive EPA) the offense gained on third and fourth downs, shrunk toward the league mean by n / (n + 164.1). |
| `success_late_down_off_n` | Int64 | Plays behind the offense values: its plays on third and fourth downs outside garbage time, pass and rush only (the n in the shrinkage). |
| `success_late_down_off_rank` | Float64 | Rank of success_late_down_off_shrunk (highest = 1, ties averaged). |
| `success_late_down_def_raw` | Float64 | Raw success rate (share of plays with positive EPA) the defense allowed on third and fourth downs (pass and rush plays outside garbage time). |
| `success_late_down_def_adj` | Float64 | Always null: success rate (share of plays with positive EPA) on third and fourth downs is never opponent-adjusted; it is published raw with shrinkage. |
| `success_late_down_def_shrunk` | Float64 | Display value: the raw success rate (share of plays with positive EPA) the defense allowed on third and fourth downs, shrunk toward the league mean by n / (n + 184.9). |
| `success_late_down_def_n` | Int64 | Plays behind the defense values: its plays on third and fourth downs outside garbage time, pass and rush only (the n in the shrinkage). |
| `success_late_down_def_rank` | Float64 | Rank of success_late_down_def_shrunk (lowest = 1, ties averaged). |
| `epa_q2_off_raw` | Float64 | Raw EPA per play the offense gained on second-quarter plays (pass and rush plays outside garbage time). |
| `epa_q2_off_adj` | Float64 | Always null: EPA per play on second-quarter plays is never opponent-adjusted; it is published raw with shrinkage. |
| `epa_q2_off_shrunk` | Float64 | Display value: the raw EPA per play the offense gained on second-quarter plays, shrunk toward the league mean by n / (n + 237.9). |
| `epa_q2_off_n` | Int64 | Plays behind the offense values: its second-quarter plays outside garbage time, pass and rush only (the n in the shrinkage). |
| `epa_q2_off_rank` | Float64 | Rank of epa_q2_off_shrunk (highest = 1, ties averaged). |
| `epa_q2_def_raw` | Float64 | Raw EPA per play the defense allowed on second-quarter plays (pass and rush plays outside garbage time). |
| `epa_q2_def_adj` | Float64 | Always null: EPA per play on second-quarter plays is never opponent-adjusted; it is published raw with shrinkage. |
| `epa_q2_def_shrunk` | Float64 | Display value: the raw EPA per play the defense allowed on second-quarter plays, shrunk toward the league mean by n / (n + 287.8). |
| `epa_q2_def_n` | Int64 | Plays behind the defense values: its second-quarter plays outside garbage time, pass and rush only (the n in the shrinkage). |
| `epa_q2_def_rank` | Float64 | Rank of epa_q2_def_shrunk (lowest = 1, ties averaged). |
| `iso_ppp_def_raw` | Float64 | Raw EPA per play (isoPPP) the defense allowed on successful plays outside garbage time. |
| `iso_ppp_def_adj` | Float64 | Always null: EPA per play (isoPPP) on successful plays is never opponent-adjusted; it is published raw with shrinkage. |
| `iso_ppp_def_shrunk` | Float64 | Display value: the raw EPA per play (isoPPP) the defense allowed on successful plays, shrunk toward the league mean by n / (n + 299.2). |
| `iso_ppp_def_n` | Int64 | Plays behind the defense values: its successful plays outside garbage time (the n in the shrinkage). |
| `iso_ppp_def_rank` | Float64 | Rank of iso_ppp_def_shrunk (lowest = 1, ties averaged). |

**Raises**

| Exception | Description |
|---|---|
| `KeyError` | If `plays` is missing a required column. |
| `ValueError` | If a name in `metrics` is not a published breakdown. |

**Example**

```python
import polars as pl
import sportsdataverse.cfb as cfb
bd = cfb.cfb_adjusted_breakdowns(plays)
bd.sort("success_all_off_rank").select("pos_team", "success_all_off_shrunk", "success_all_off_n").head()

# Only some breakdowns

cfb.cfb_adjusted_breakdowns(plays, metrics=["success_all", "epa_early_down"])
```

### cfb_adjusted_epa {#cfb_adjusted_epa}

`cfb_adjusted_epa(plays: 'pl.DataFrame | pd.DataFrame', *, ridge_lambda: 'float | None' = None, method: "Literal['current', 'pre598']" = 'current', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Season opponent-adjusted per-team EPA from a season's play-by-play.

Fits one ridge of per-play `EPA` on offense-team, defense-team, and
home-field indicators (every team shrunk toward the league average by its own
play count) over the pass and rush plays that are not garbage time (the
score-margin rule, see the module docstring), nets each team's per-game raw
EPA on those same plays against the opponent's fitted strength, and averages
to a season figure. In-sample/descriptive (the
fit uses the whole season); for leak-free per-game values use
`cfb_adjusted_epa_by_game`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `plays` | `DataFrame \| DataFrame` |  | A cfbfastR-schema play-by-play frame (polars or pandas) with the columns listed in the module docstring. One season at a time. |
| `ridge_lambda` | `float \| None` | `None` | Ridge penalty. Under `method="current"` it is per play of a full team season: each team keeps `n / (n + ridge_lambda * 577)` of its own signal for its `n` fit plays and is shrunk toward the league average by the rest (a fixed ~43 plays at the default, ~6% of a full season; most of it on a handful of plays); must be > 0. Under `method="pre598"` it is passed unscaled to the old standardized ridge (the per-observation penalty; no 577 scaling, no positivity check). `None` (default) means 0.075 for `"current"` (the owner's choice, `_ADJ_EPA_LAMBDA`) and 0.035 for `"pre598"`. |
| `method` | `Literal['current', 'pre598']` | `'current'` | `"current"` (default) or `"pre598"`, the fit this function used before #598 (`0.1 <= wp_before <= 0.9` band, standardized ridge with the first team id as the reference level, lambda 0.035, own EPA on every play). pre598 reads `wp_before` instead of `period` / `pos_score_diff_start`. It is kept only to reproduce older output; nfl-data's NFL team summaries now use `"current"`, which beat it on NFL. |
| `return_as_pandas` | `bool` | `False` | Return a pandas `DataFrame` instead of polars. |

**Returns**

One row per team (>= 2 valid games): `team_id`, `pos_team`, `valid_games`, `adj_off_epa`, `adj_def_epa`, `off_strength_faced`, `def_strength_faced`, `net_adj_epa` and their `*_rank` columns.

No returns table is published for this function: no capture: it needs play-by-play joined with schedule fields (home, neutral_site, pos_team_id) that neither load_cfb_pbp nor load_cfb_pbp_r carries; only cfb_ratings builds that join, internally.

**Raises**

| Exception | Description |
|---|---|
| `KeyError` | If `plays` is missing a required column. |
| `ValueError` | If `method` is unknown, or (`"current"`) if `ridge_lambda` is not positive or every play is garbage time. |

**Example**

```python
import sportsdataverse.cfb as cfb
pbp = cfb.load_cfb_pbp(seasons=[2023])
cfb.cfb_adjusted_epa(pbp).sort("net_adj_epa_rank").head()

# Reproduce the pre-#598 fit (reads wp_before)

cfb.cfb_adjusted_epa(plays, method="pre598")
```

### cfb_adjusted_epa_by_game {#cfb_adjusted_epa_by_game}

`cfb_adjusted_epa_by_game(plays: 'pl.DataFrame | pd.DataFrame', *, ridge_lambda: 'float | None' = None, method: "Literal['current', 'pre598']" = 'current', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Walk-forward (point-in-time) opponent-adjusted EPA, one row per team-game.

For each week `w` the opponent-strength ridge is fit on non-garbage-time
plays from **weeks before `w` only**, then that week's games are adjusted with
those as-of strengths -- so the value uses no future information and is valid
as an in-season power-rating / model feature. Week 1 (no prior) yields null
adjustments; not-yet-seen opponents fall back to the league baseline (an
average team), and teams seen on few plays are shrunk most of the way there.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `plays` | `DataFrame \| DataFrame` |  | A cfbfastR-schema play-by-play frame (polars or pandas) with the module-docstring columns **plus** `week`. One season at a time. |
| `ridge_lambda` | `float \| None` | `None` | Ridge penalty, as in `cfb_adjusted_epa` (`None` means 0.075 for `"current"`, 0.035 for `"pre598"`). |
| `method` | `Literal['current', 'pre598']` | `'current'` | `"current"` (default) or `"pre598"`, the fit this function used before #598 (see `cfb_adjusted_epa`). pre598 also keeps the old week order: it sorts by `week` alone and does not read `seasonType`, so postseason games that restart at week 1 are fit with (and leak into) the regular season, exactly as before. It is kept only to reproduce older output; nfl-data's NFL team summaries now use `"current"`, which beat it on NFL. |
| `return_as_pandas` | `bool` | `False` | Return a pandas `DataFrame` instead of polars. |

**Returns**

One row per (game, team), sorted by `week` then `team_id`: `game_id`, `week`, `team_id`, `opponent_id`, `pos_team`, `raw_off_epa`, `adj_off_epa`, `raw_def_epa`, `adj_def_epa`, `off_strength_faced` (opponent offense), `def_strength_faced` (opponent defense), `net_adj_epa`. The `adj_*` / `net` columns are null for week 1 (and any week with no prior fit). A team-game with plays on one side only (a pass-only frame and a team that threw no pass) keeps its row, with the other side's columns null; `method="pre598"` keeps its old rows, which drop a game the team defended but ran no play in.

No returns table is published for this function: no capture: it needs play-by-play joined with schedule fields (home, neutral_site, pos_team_id) that neither load_cfb_pbp nor load_cfb_pbp_r carries; only cfb_ratings builds that join, internally.

**Raises**

| Exception | Description |
|---|---|
| `KeyError` | If `plays` is missing a required column (incl. `week`, and `seasonType` unless `method="pre598"`). |
| `ValueError` | If `method` is unknown, or (`"current"`) if `ridge_lambda` is not positive. (Every play garbage time gives an empty frame; a team-game with no non-garbage play has no row -- none of 38,620 in 2014-2026.) |

**Example**

```python
import sportsdataverse.cfb as cfb
pbp = cfb.load_cfb_pbp(seasons=[2023])
tg = cfb.cfb_adjusted_epa_by_game(pbp)
tg.filter(pl.col("week") >= 5).sort("net_adj_epa", descending=True).head()
```

### cfb_adjusted_epa_ledger {#cfb_adjusted_epa_ledger}

`cfb_adjusted_epa_ledger(plays: 'pl.DataFrame | pd.DataFrame', *, ridge_lambda: 'float | None' = None, influence: 'bool' = True, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Per-game decomposition of `cfb_adjusted_epa`'s season figure, one row per team-game.

The season `net_adj_epa` is a mean over games of `adj_off_epa` minus a mean over
games of `adj_def_epa`, and each game's adjusted value is its raw EPA plus a schedule
term (the opponent's fitted strengths). This frame lays that sum out: per team-game the
raw net EPA, the schedule term, the game's weight in each mean and its contribution. It
uses the same plays, fit and penalty as `cfb_adjusted_epa` (`method="current"`),
so for every team `contribution` sums to its season `net_adj_epa`, and
`raw_contribution + schedule_contribution == contribution` row by row. The fitted
home-field term is not netted out of a team's own EPA (nor is it in the season figure),
so the ledger records each game's `site` and has no home term.

With `influence=True` it also refits the season once per game without that game
(leave one game out) and reports how far the game moved each of its two teams' season
values (the refit moves every team; the ledger reports the two that played).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `plays` | `DataFrame \| DataFrame` |  | A cfbfastR-schema play-by-play frame (polars or pandas) with the columns `cfb_adjusted_epa` reads. One season at a time. `season`, `week` and `seasonType` are carried through when present. |
| `ridge_lambda` | `float \| None` | `None` | Ridge penalty, as in `cfb_adjusted_epa` (`None` means 0.075). |
| `influence` | `bool` | `True` | Add `loo_net_adj_epa` and `game_influence` (one ridge refit per game; seconds for a full FBS season). |
| `return_as_pandas` | `bool` | `False` | Return a pandas `DataFrame` instead of polars. |

**Returns**

One row per (game, team) for the teams `cfb_adjusted_epa` rates (two or more valid games), sorted by `team_id`, then `week` (when present), then `game_id`: `game_id`, the carried `season` / `week` / `season_type`, `team_id`, `pos_team`, `opponent_id`, `site` (`home` / `away` / `neutral`), `off_plays` / `def_plays` (the team's offensive / defensive plays in the fit), `raw_off_epa`, `raw_def_epa`, `raw_net_epa`, `off_strength_faced` / `def_strength_faced` (the opponent's fitted offense / defense, EPA/play), `schedule_adj` (`off_strength_faced - def_strength_faced`: what the schedule term adds to this game's raw net), `adj_off_epa`, `adj_def_epa`, `adj_net_epa`, `off_weight` / `def_weight` (the game's weight in each season mean: 1 / the games where that side has fit plays, so the two differ when a game has plays on one side only), `raw_contribution`, `schedule_contribution`, `contribution` (to the season value), `net_adj_epa` (the season value, repeated) and, with `influence`, `loo_net_adj_epa` (the season value without this game) and `game_influence` (`net_adj_epa - loo_net_adj_epa`; both null when the team would keep fewer than two games).

| col_name | type | description |
|---|---|---|
| `game_id` | String | Game id of the team-game (the play-by-play game_id). |
| `season` | Int64 | Season carried through from the plays when present. |
| `week` | Int64 | Week carried through from the plays when present. |
| `season_type` | Int64 | ESPN season type carried from the plays' seasonType (2 = regular season, 3 = postseason) when present. |
| `team_id` | String | Id of the rated team (the pos_team_id the fit uses). |
| `pos_team` | String | Name of the rated team. |
| `opponent_id` | String | Id of the opponent in this game. |
| `site` | String | Where the rated team played: home, away or neutral. |
| `off_plays` | Int64 | The team's offensive plays in this game that entered the fit. |
| `def_plays` | Int64 | The team's defensive plays in this game that entered the fit. |
| `raw_off_epa` | Float64 | Raw offensive EPA per play in this game. |
| `raw_def_epa` | Float64 | Raw EPA per play allowed in this game. |
| `raw_net_epa` | Float64 | raw_off_epa minus raw_def_epa for this game. |
| `off_strength_faced` | Float64 | The opponent's fitted offensive strength, EPA per play (what the defense faced). |
| `def_strength_faced` | Float64 | The opponent's fitted defensive strength, EPA per play (what the offense faced). |
| `schedule_adj` | Float64 | off_strength_faced minus def_strength_faced: what the schedule term adds to this game's raw net. |
| `adj_off_epa` | Float64 | Opponent-adjusted offensive EPA per play for this game. |
| `adj_def_epa` | Float64 | Opponent-adjusted EPA per play allowed for this game. |
| `adj_net_epa` | Float64 | adj_off_epa minus adj_def_epa for this game. |
| `off_weight` | Float64 | This game's weight in the season offensive mean: 1 / the games with offensive fit plays. |
| `def_weight` | Float64 | This game's weight in the season defensive mean: 1 / the games with defensive fit plays. |
| `raw_contribution` | Float64 | The raw part of this game's contribution to the season net_adj_epa. |
| `schedule_contribution` | Float64 | The schedule part of this game's contribution to the season net_adj_epa. |
| `contribution` | Float64 | This game's contribution to the season net_adj_epa (raw plus schedule); sums to it per team. |
| `net_adj_epa` | Float64 | The team's season net adjusted EPA per play, repeated on each of its games. |
| `loo_net_adj_epa` | Float64 | The team's season net_adj_epa refit without this game (with influence); null under two games or when a play's opponent id is null. |
| `game_influence` | Float64 | net_adj_epa minus loo_net_adj_epa: how far this game moved the team's season value. |

**Raises**

| Exception | Description |
|---|---|
| `KeyError` | If `plays` is missing a required column. |
| `ValueError` | If `ridge_lambda` is not positive or every play is garbage time. |

**Example**

```python
import polars as pl
import sportsdataverse.cfb as cfb
ledger = cfb.cfb_adjusted_epa_ledger(plays)
ledger.filter(pl.col("pos_team") == "LSU").select("opponent_id", "raw_net_epa", "schedule_adj")

# The games that moved a team the most

ledger.sort(pl.col("game_influence").abs(), descending=True).head()
```

### cfb_compute_results {#cfb_compute_results}

`cfb_compute_results(teams: 'pl.DataFrame', games: 'pl.DataFrame', week_num: 'int', *, rng: 'np.random.Generator | None' = None, elo: 'dict[str, float] | None' = None, home_field: 'float' = 59.4, margin_sd: 'float' = 16.7, **kwargs: 'Any') -> 'dict[str, pl.DataFrame]'`

Default results generator — nflseedR's dynamic ELO model for CFB.

Fills `result` for week `week_num` games that are still unplayed and
updates each team's ELO rating from that week's results (real results
included). The ELO machinery is nflseedR's `nflseedR_compute_results`
minus the NFL rest-day adjustment (CFB plays weekly — documented
simplification); the home-field bonus and the margin noise are fitted to
FBS results (`home_field`, `margin_sd`).

The defaults come from cfbseedR's `data-raw/cfb_elo_constants.R`, fitted
on 8,551 completed FBS-vs-FBS games from 2014-2025 (2020 left out):
`home_field = 25 * 2.376` points of within-season home edge (SE 0.168),
and `margin_sd` = 16.734 points, the spread of real margins around the
pregame-ELO estimate this function computes (SE 0.128). They replace
nflseedR's NFL values (20 ELO = 0.8 points, sd 13). cfbseedR uses the
same numbers; refit both together.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `teams` | `DataFrame` |  | Per-sim team table (`sim`, `team`, `conference`, optionally `elo` carried over from the previous week). |
| `games` | `DataFrame` |  | Per-sim games table (engine schema; see `sportsdataverse.cfb.cfb_standings`). |
| `week_num` | `int` |  | The week to fill. |
| `rng` | `Generator \| None` | `None` | numpy Generator (seeded by `cfb_simulations`). A fresh default generator is created when omitted. |
| `elo` | `dict[str, float] \| None` | `None` | Optional initial ratings `{team: elo}` applied to every sim. Teams missing from the dict start at 1500. When neither `elo` nor a `teams.elo` column exists, ratings initialize randomly at `N(1500, 150)` per (sim, team) — nflseedR behavior. |
| `home_field` | `float` | `59.4` | Home-field advantage in ELO points, added for games that are not neutral (default 59.4, i.e. 2.38 points of margin at 25 ELO per point). `20.0` restores the pre-fit NFL value. |
| `margin_sd` | `float` | `16.7` | Standard deviation, in points, of a simulated margin around its ELO estimate (default 16.7). `13.0` restores the NFL value. |

**Returns**

`{"teams": ..., "games": ...}` — updated frames, mirroring nflseedR's returned list.

| col_name | type | description |
|---|---|---|
| `sim` | Int64 | Simulation identifier the game row belongs to (1..n simulated seasons; ELO ratings never mix across simulations). |
| `week` | Int64 | Week of the season the game is played in; only games matching the requested week_num are filled. |
| `game_type` | String | Game classification in the seedr engine schema - REG (regular season), CONF_CHAMP (conference championship) or POST (postseason/CFP). |
| `home_team` | String | Team name of the home team in the simulated game (returned games frame). |
| `away_team` | String | Team name of the away team in the simulated game (returned games frame). |
| `result` | Float64 | Home-team margin of victory (home score minus away score) - real results are preserved and the target week's unplayed games are filled from the ELO model. |
| `neutral` | Int64 | Neutral-site flag (1 = neutral site, 0 = true home game; only non-neutral games receive the ELO home bump). |

**Example**

```python
from sportsdataverse.cfb.cfb_simulations import cfb_compute_results
out = cfb_compute_results(teams, games, 5, rng=rng)
teams, games = out["teams"], out["games"]

# Simulate with the NFL constants instead (``cfb_simulations`` passes only ``rng``, so bind overrides with ``functools.partial``)

import functools
from sportsdataverse.cfb.cfb_simulations import cfb_compute_results, cfb_simulations
nfl_elo = functools.partial(cfb_compute_results, home_field=20.0, margin_sd=13.0)
sims = cfb_simulations(games, teams, compute_results=nfl_elo, seed=1)
```

### cfb_draft_projection {#cfb_draft_projection}

`cfb_draft_projection(target_draft_year: 'int', *, division: 'str' = 'fbs', history_years: 'list[int] | None' = None, l2: 'float' = 1.0, return_as_pandas: 'bool' = False) -> 'dict[str, pl.DataFrame] | dict[str, pd.DataFrame]'`

Project NFL-draft probability per player + expected picks per team.

Fits an L2 logistic of `drafted` on `[recruit_stars, talent_points,
career_production_z, class_year]` over draft years strictly before the
target (the as-of boundary, enforced internally), then scores the target
year's eligible players.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `target_draft_year` | `int` |  | Draft year to project. |
| `division` | `str` | `'fbs'` | Division slug for constants lookups. |
| `history_years` | `list[int] \| None` | `None` | Training draft years (default: the five before target). |
| `l2` | `float` | `1.0` | Logistic L2 penalty. |
| `return_as_pandas` | `bool` | `False` | If True, both frames return as pandas. |

**Returns**

`{"players": ..., "teams": ...}` — players: `draft_year` (Int64), `team_id` / `player_id` / `player_name` (Utf8), `draft_prob` (Float64); teams: `draft_year`, `team_id`, `proj_draft_picks` (Float64, the sum of member draft probabilities). Zero-row (typed) frames when no data is available.

**Example**

```python
from sportsdataverse.cfb import cfb_draft_projection
out = cfb_draft_projection(2024)
out["teams"].sort("proj_draft_picks", descending=True).head(10)
```

### cfb_field_position {#cfb_field_position}

`cfb_field_position(seasons: 'Union[int, list[int]]', *, exclude_garbage: 'bool' = True, return_as_pandas: 'bool' = False) -> 'Union[pl.DataFrame, pd.DataFrame]'`

Team-season field-position value: avg start, drive EP, margin, pts/drive.

Derives one row per drive from `load_cfb_pbp`, values each starting
yard line with the bundled EP curve, and aggregates per (season, team):
`avg_start_yardline` (yards from own goal, higher = better),
`fp_ep` (mean drive-start EP), `fp_margin` (own `fp_ep` minus the
mean drive-start EP of opponents' drives faced), and
`points_per_drive` (mean realized offensive points: TD=7, FG=3;
non-offensive negative results such as safeties and defensive return
TDs are floored to 0 before averaging).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `Union[int, list[int]]` |  | season or list of seasons (hosted pbp covers 2002-2021). |
| `exclude_garbage` | `bool` | `True` | drop drives that start in Connelly garbage time. |
| `return_as_pandas` | `bool` | `False` | return a pandas `DataFrame` instead of polars. |

**Returns**

One row per (season, team_id); zero-row frame with the documented schema on empty input.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season the field-position stats cover. |
| `team_id` | String | Team ESPN id (character join key). |
| `drives` | Int64 | Offensive drives counted (garbage-time drives excluded by default). |
| `avg_start_yardline` | Float64 | Mean drive-start yard line from the team's own goal (higher = better field position). |
| `fp_ep` | Float64 | Mean bundled expected points of the team's drive starts. |
| `fp_margin` | Float64 | Own fp_ep minus the mean drive-start EP of opponents' drives faced. |
| `points_per_drive` | Float64 | Mean realized offensive points per drive (TD=7, FG=3). |

**Example**

```python
from sportsdataverse.cfb import cfb_field_position
df = cfb_field_position([2021])
print(df.shape)

# Pipeline next step (one line)

df.sort("fp_margin", descending=True).head()
```

### cfb_hierarchical_ratings {#cfb_hierarchical_ratings}

`cfb_hierarchical_ratings(schedule: 'pl.DataFrame', season: 'int', t: 'int', *, first_season: 'int' = 2014, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

As-of hierarchical team strengths for slot `t` of `season`, in points.

Feed the result to `~sportsdataverse.cfb.cfb_game_predict.cfb_predict_games` with
`model="hierarchical"`. Expected home margin is `theta_home - theta_away + hfa` off
neutral sites.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `schedule` | `DataFrame` |  | A `~sportsdataverse.cfb.load_cfb_schedule` frame covering `first_season` through `season`. It needs `game_id`, `season`, `week`, `season_type`, `fbs_participant`, `home_id`, `away_id`, `neutral_site`, `home_conference`, `away_conference`, `home_points` and `away_points`. Only completed games before the slot are read, so a whole season's schedule can be passed. |
| `season` | `int` |  | Season of the slot. |
| `t` | `int` |  | Slot to rate: the regular-season week, or `100 + week` for the postseason (bowls are postseason week 1, so `t=101`). |
| `first_season` | `int` | `2014` | Start of the carryover chain, seeded with zero strengths. The gated model starts at 2014; another start gives a different (ungated) model. |
| `return_as_pandas` | `bool` | `False` | If True, return a pandas DataFrame; otherwise polars. |

**Returns**

One row per team in the corpus, with columns: | col_name | type | description | |---|---|---| | season | Int64 | Season of the slot. | | asof_t | Int64 | The slot rated; only games before it were used. | | team_id | String | ESPN team id (the `cfb_ratings` key dtype). | | theta | Float64 | Team strength in points, relative to the corpus average. | | hfa | Float64 | Home-field advantage in points (one value per fit). | | tau_team | Float64 | Fitted between-team spread of strength. | | sigma_obs | Float64 | Fitted per-game residual spread. |

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season of the slot rated. |
| `asof_t` | Int64 | The slot rated (regular-season week, or 100 + postseason week); only completed games before it were used. |
| `team_id` | String | ESPN team id (character, the cfb_ratings join key). |
| `theta` | Float64 | Team strength in points relative to the corpus average; expected home margin is theta_home - theta_away + hfa. |
| `hfa` | Float64 | Home-field advantage in points from this fit, applied off neutral sites (one value per fit). |
| `tau_team` | Float64 | Fitted between-team spread of strength in points. |
| `sigma_obs` | Float64 | Fitted per-game residual spread of the margin in points. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `schedule` has no completed `first_season` games, or `season` has no completed games before slot `t`. It never falls back to the closed form. |

**Example**

```python
from sportsdataverse.cfb import load_cfb_schedule, cfb_hierarchical_ratings
sched = load_cfb_schedule(seasons=list(range(2014, 2027)))
hier = cfb_hierarchical_ratings(sched, 2026, 13)
```

### cfb_kickoff_out_of_bounds_spot_expr {#cfb_kickoff_out_of_bounds_spot_expr}

`cfb_kickoff_out_of_bounds_spot_expr(season: polars.expr.expr.Expr) -> polars.expr.expr.Expr`

The receiving team's yardline after a kickoff out of bounds: the 40 through 2011, the 35 from 2012.

Reads `KICKOFF_OUT_OF_BOUNDS_SPOT_BY_SEASON` (the NCAA 2012 kickoff rule).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `Expr` |  | Integer season expression (`pl.col("season")`). |

**Returns**

An integer expression of the out-of-bounds spot per row.

**Example**

```python
import polars as pl
from sportsdataverse.cfb import cfb_kickoff_out_of_bounds_spot_expr

df = pl.DataFrame({"season": [2011, 2012]})
print(df.select(cfb_kickoff_out_of_bounds_spot_expr(pl.col("season"))).to_series().to_list())  # [40, 35]
```

### cfb_player_war {#cfb_player_war}

`cfb_player_war(pbp: 'pl.DataFrame', rosters: 'pl.DataFrame | None' = None, schedule: 'pl.DataFrame | None' = None, *, model_set: 'ModelSet' = 'auto', n_boot: 'int' = 0, seed: 'int' = 2018, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Offensive player wins above replacement per season for FBS players, by the nflWAR method (naive WPA).

The nflWAR method (Yurko, Ventura and Horowitz 2019, JQAS 15(3)) as
`sportsdataverse.nfl.nfl_player_war` implements it, on SDV's ESPN CFB play-by-play: varying-intercept
models of win probability added fit by REML per season, each player's intercept taken as his WPA per play,
and the difference from his position's pooled replacement-level intercept summed over his plays. FBS
offenses only (FCS defenses are opponents), regular season only. WPA is the chained naive WPA (no pregame
line), with a touchdown valued before its try: the try's WP change goes on no player. Each season's
replacement depth is the fewest players whose usage reaches the share nflWAR's depth covers in the NFL
(`REPLACEMENT_SHARE`), logged at INFO. The module docstring of `sportsdataverse.cfb.cfb_player_war`
lists every difference from the NFL.

The model set follows the data each season supports (`model_set`): `split` (air and yards-after-catch
models; 2026 on), `pass` (one pass model; 2014 on) and `qb` (QBs only;
2004-2013). `pass_war`
is the column to compare across seasons. From 2021 to 2024 ESPN names the target on fewer incompletions
(68.6-81.9% of attempts carry one, against 87.8-88.9% in 2014-2020), so receivers' WAR there leans on the
incompletions that do; a pass with no target is charged to its passer alone.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `pl.DataFrame` |  | SDV ESPN CFB play-by-play, as `sportsdataverse.cfb.load_cfb_pbp` returns it (the columns in `PBP_COLUMNS`), in any row order (the chained WPA follows `game_play_number` within a game). Any number of seasons; postseason rows are ignored. |
| `rosters` | `pl.DataFrame \| None` | `None` | Season rosters with `season`, `athlete_id` and `position_abbreviation`. Each player-season takes the skill position listed most often. `None` loads `sportsdataverse.cfb.load_cfb_rosters` for the seasons from 2014 in `pbp`. |
| `schedule` | `pl.DataFrame \| None` | `None` | The schedule (`game_id`, `home_id`, `away_id`, `home_division`, `away_division`, `neutral_site`) for the FBS and neutral-site flags. `None` loads `sportsdataverse.cfb.load_cfb_schedule` for the seasons in `pbp`. |
| `model_set` | `str` | `'auto'` | `auto` (the default) fits each season with the richest set it supports and warns for each season that is not `split`. `split`, `pass` or `qb` fits that set, and raises for a season that cannot support it (a lower set is always allowed). |
| `n_boot` | `int` | `0` | Drive-level resamples for the interval columns; 0 (the default) leaves them null. Use 200 or more for a published interval (under 100 warns). nflWAR's percentile interval: each resample re-estimates the shrinkage, so it is wide and need not contain `war`. A player a resample misses scores 0 there. |
| `seed` | `int` | `2018` | Seed for the resampling; each season draws from `(seed, season)`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

pl.DataFrame | pd.DataFrame: One row per season and rated player, sorted by season and descending `war`, nulls last; columns `CFB_PLAYER_WAR_SCHEMA`. `model_set` and `n_teams` (the season's FBS offenses) are on every row. `pass_war` is the pass model's WAR, except for receivers in `split`, where it is `air_war + yac_war` (their `pass_ipa` is null); `air_*` / `yac_*` are null for QBs and outside `split`, and `pass_*` / `air_*` / `yac_*` hold no receiving value for a QB-only season's receivers (they are not rated). `war = pass_war + rush_war`. A WAR column is null only when a position has no replacement level (too few players in a part season, or every QB at or above 10% of some team's QB plays).

| col_name | type | description |
|---|---|---|
| `season` | Int64 | CFB season the WAR was fit on (FBS regular season only; each season is fit on its own). |
| `player_id` | Int64 | ESPN athlete id of the rated player (Int64; the roster and play-by-play join key). |
| `player_name` | String | The name the play-by-play gives the player most often that season. |
| `position` | String | `QB`, `RB` (RB and FB), `WR` or `TE`, from the roster; `QB` for every rated player in a QB-only season (2004-2013). |
| `team` | String | Team the player made the most model plays for that season. |
| `team_id` | Int64 | ESPN team id of `team`. |
| `model_set` | String | Pass models the season was fit with: `split` (air/YAC, 2026), `pass` (one pass model, 2014-2025) or `qb` (QBs only, 2004-2013). |
| `n_teams` | Int64 | FBS offenses in the season, the base of the replacement depths. |
| `pass_attempts` | Int64 | Passes in the QB pass model, sacks excluded (QBs; 0 for others). |
| `sacks` | Int64 | Sacks taken, rated as rushes (QBs; 0 for others). |
| `rush_attempts` | Int64 | Rushes in the rush models, scrambles included, sacks excluded. |
| `targets` | Int64 | Targets in the receiver pass models (RB, WR, TE; 0 for QBs). |
| `replacement_passer` | Boolean | QB pooled into the replacement level (under 10% of every team's QB plays); null for others. |
| `replacement_receiver` | Boolean | Receiver past the position's per-season FBS depth by targets; null for QBs. |
| `replacement_rusher` | Boolean | Non-QB rusher past the per-season FBS depth by rushes of their rushing pool (RBs alone; WRs and TEs ranked together); null for QBs. |
| `air_ipa` | Float64 | Air-yards WPA added per target: the model intercept (receivers in `split`; null otherwise). |
| `yac_ipa` | Float64 | Yards-after-catch WPA added per target (receivers in `split`; null otherwise). |
| `pass_ipa` | Float64 | Whole-play WPA added per pass or target from the one pass model (QBs in every season, receivers in `pass`; null for receivers in `split`). |
| `rush_ipa` | Float64 | WPA added per rush (QBs: rushes and sacks). |
| `air_war` | Float64 | Air wins above replacement: plays x (`air_ipa` - replacement level's); receivers in `split`, null otherwise. |
| `yac_war` | Float64 | Yards-after-catch wins above replacement (receivers in `split`; null otherwise). |
| `pass_war` | Float64 | Passing or receiving wins above replacement; `air_war + yac_war` for receivers in `split`. |
| `rush_war` | Float64 | Rushing wins above replacement. |
| `war` | Float64 | Total wins above replacement, `pass_war + rush_war`. |
| `war_sd` | Float64 | Standard deviation of `war` over the drive resamples; null when `n_boot` is 0. |
| `war_lower` | Float64 | 2.5th percentile of `war` over the drive resamples; null when `n_boot` is 0. |
| `war_upper` | Float64 | 97.5th percentile of `war` over the drive resamples; null when `n_boot` is 0. |
| `n_boot` | Int64 | Drive resamples behind the interval (0 when none; a resample too thin to fit is not counted). |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `pbp`, `rosters` or `schedule` lacks a required column; an id is not an integer; or `n_boot` or `model_set` is invalid. Also when a season cannot support an explicit `model_set`, leaves no pass or no rush plays once joined to the rosters, or is too small to fit a model. |

**Example**

```python
from sportsdataverse.cfb import cfb_player_war, load_cfb_pbp
war = cfb_player_war(load_cfb_pbp([2024]))
war.filter(war["position"] == "QB").head(10)
```

### cfb_predict_games {#cfb_predict_games}

`cfb_predict_games(games: 'pl.DataFrame', ratings: 'pl.DataFrame', *, era: 'str' = 'modern', model: "Literal['closed_form', 'hierarchical']" = 'closed_form', hierarchical: 'pl.DataFrame | None' = None, strict: 'bool' = False, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Predict a whole schedule of games from a ratings frame (vectorized).

Applies the three closed-form predictors across every row of `games` in
one pass. `ratings` is joined twice -- once on `home_team_id` and once on
`away_team_id` -- so each game carries both teams' `adj_net` / `adj_off_epa`
/ `adj_def_epa` / `off_pace`. The totals model's `game_pace` factor is
computed here as `home_off_pace * away_off_pace / league_avg_pace`, where the
league average is the mean `off_pace` of the passed ratings frame.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `games` | `DataFrame` |  | Schedule frame with `game_id`, `home_team_id`, `away_team_id`, and `neutral_site` columns. ESPN's `home_id` / `away_id` (what `~sportsdataverse.cfb.cfb_loaders.load_cfb_schedule` ships) are accepted, and both team ids are cast to the dtype of `ratings["team_id"]` before the join (an integer id becomes text, never through a float). |
| `ratings` | `DataFrame` |  | A `cfb_ratings.cfb_ratings`-style frame with `team_id`, `adj_net`, `adj_off_epa`, `adj_def_epa`, and `off_pace`. |
| `era` | `str` | `'modern'` | Era key into `cfb_prediction_constants.CFB_CONSTANTS`. |
| `model` | `Literal['closed_form', 'hierarchical']` | `'closed_form'` | `"closed_form"` (the default and the served path) or `"hierarchical"` (opt-in). With `"hierarchical"`, `exp_margin` is `theta_home - theta_away + hfa` off neutral sites from `hierarchical`, and `home_win_prob` is `Phi(exp_margin / HIER_MARGIN_SD)`. `exp_total` stays closed-form, since the hierarchical model has no totals. |
| `hierarchical` | `DataFrame \| None` | `None` | The `~sportsdataverse.cfb.cfb_hierarchical.cfb_hierarchical_ratings` frame for the slot being predicted. Required when `model="hierarchical"`. When `games` carries `season`, `week` and `season_type` (schedule names; a postseason game is slot `100 + week`), every game must be at or after the fit's `(season, asof_t)`: the fit read every completed game before that slot. Without those columns the check cannot run and a `UserWarning` says so. |
| `strict` | `bool` | `False` | Raise ValueError for a known ratings-engine mismatch. |
| `return_as_pandas` | `bool` | `False` | If True, return a pandas DataFrame; otherwise polars. |

**Returns**

One row per game with `game_id`, `home_team_id`, `away_team_id`, `neutral_site`, `exp_margin`, `home_win_prob`, `exp_total`. The team ids are in the dtype of `ratings["team_id"]` (also when the input named them `home_id` / `away_id`). A game with a team missing from `ratings` has a null `exp_total`, and on the closed-form path a null `exp_margin` and `home_win_prob`.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | Game identifier carried through from the input schedule. |
| `home_team_id` | String | Home team ESPN id, in the dtype of the ratings `team_id` join key (text from cfb_ratings, Int64 from load_cfb_ratings). |
| `away_team_id` | String | Away team ESPN id, in the dtype of the ratings `team_id` join key (text from cfb_ratings, Int64 from load_cfb_ratings). |
| `neutral_site` | Boolean | Whether the game is at a neutral site (home-field advantage is dropped when true). |
| `exp_margin` | Float64 | Expected home scoring margin in points (net_points_scale * net rating differential + the ridge-native home-field advantage on non-neutral fields). |
| `home_win_prob` | Float64 | Home win probability, Phi(exp_margin / margin_sd) under a Gaussian margin model. |
| `exp_total` | Float64 | Expected combined point total from the fitted efficiency + pace totals model. |

**Raises**

| Exception | Description |
|---|---|
| `AssertionError` | If, after the cast, a team-id join key's dtype still disagrees with `ratings["team_id"]` (an internal guard on the cast; not expected to fire). |
| `ValueError` | If `games` has neither `home_team_id` / `away_team_id` nor `home_id` / `away_id`, or has both and a null `home_team_id` / `away_team_id` where ESPN's column has an id (a mixed concat); a team id has no safe cast to `ratings["team_id"]`'s dtype (a non-numeric text id against integer ratings, a fractional id); `model` is unknown; a `hierarchical` frame is passed without `model="hierarchical"`, or `model="hierarchical"` has no `hierarchical` frame; that frame holds more than one as-of fit; a team in `games` has no hierarchical strength; or a game is before the fit's slot (or has a null slot). It never falls back to the closed form. |
| `polars.exceptions.InvalidOperationError` | With `model="hierarchical"`, if a `hierarchical` team id is not integer text while `ratings["team_id"]` is an integer. |

**Example**

```python
from sportsdataverse.cfb.cfb_game_predict import cfb_predict_games
from sportsdataverse.cfb import cfb_ratings, load_cfb_schedule
ratings = cfb_ratings(2023)
preds = cfb_predict_games(load_cfb_schedule(2023), ratings)

# Opt-in hierarchical margins (as of week 13, from completed games before it)

import polars as pl
from sportsdataverse.cfb import cfb_hierarchical_ratings, cfb_ratings, load_cfb_schedule
hier = cfb_hierarchical_ratings(load_cfb_schedule(list(range(2014, 2027))), 2026, 13)
week13_games = load_cfb_schedule(2026).filter(
    (pl.col("season_type") == "regular") & (pl.col("week") == 13)
)
ratings_2026 = cfb_ratings(2026)  # still feeds exp_total
preds = cfb_predict_games(week13_games, ratings_2026, model="hierarchical", hierarchical=hier)
```
