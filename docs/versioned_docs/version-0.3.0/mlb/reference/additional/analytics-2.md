---
title: "MLB — additional Python functions — Analytics: mlb_player–x_era"
sidebar_label: "Analytics: mlb_player–x_era"
sidebar_position: 15
description: "MLB — additional Python functions — Analytics: mlb_player–x_era — function reference in sdv-py, the SportsDataverse Python package."
---
# MLB — additional Python functions — Analytics: mlb_player–x_era

### mlb_player_value_parts {#mlb_player_value_parts}

`mlb_player_value_parts(pbp: 'pl.DataFrame', runners: 'pl.DataFrame', schedule: 'pl.DataFrame', *, pitches: 'Optional[pl.DataFrame]' = None, expected_era: 'Optional[pl.DataFrame]' = None, leverage: 'Optional[pl.DataFrame]' = None, fielding_time: 'Optional[pl.DataFrame]' = None, min_fit: 'int' = 50, return_as_pandas: 'bool' = False) -> "Union[pl.DataFrame, 'pd.DataFrame']"`

One season's value parts, in runs against the league average, by player and game.

With `pitches` (2015 on) every part is measured. Without them there is no fielding, and
pitchers get runs allowed only, park adjusted.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | One season of `load_mlb_pbp`. |
| `runners` | `DataFrame` |  | The same season of `load_mlb_runners`, in its own order: a runner's moves within a plate appearance have no number, so their row order is the order they happened. |
| `schedule` | `DataFrame` |  | `load_mlb_schedule` for the season, and the two before it for park factors. |
| `pitches` | `Optional[DataFrame]` | `None` | The season's pitches (`load_mlb_statcast`). Needs `expected_era` and `leverage`. |
| `expected_era` | `Optional[DataFrame]` | `None` | The season's `load_mlb_xera`. |
| `leverage` | `Optional[DataFrame]` | `None` | The season's `load_mlb_leverage_index`. |
| `fielding_time` | `Optional[DataFrame]` | `None` | Output of `retrosheet_fielding_time`, for `position` without `pitches`. |
| `min_fit` | `int` | `50` | Fewest balls in play the range model is fitted on, as in `mlb_fielding_oaa`. |
| `return_as_pandas` | `bool` | `False` | Return `pandas.DataFrame` instead of polars. |

**Returns**

one row per game, player, club and part. | Column | Type | Description | |---|---|---| | season | Int64 | Season | | game_pk | Int64 | MLB game id | | player_id | Int64 | MLB player id | | team_id | Int64 | MLB club id | | part | Utf8 | Part name | | runs | Float64 | Runs above average; each part adds to zero over the season | | opportunities | Float64 | Plate appearances for `batting` (none for a pitcher at bat), batters faced for `pitching`, chances otherwise |

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season the row covers. |
| `game_pk` | Int64 | MLB game id (`gamePk`). |
| `player_id` | Int64 | MLB id of the player. |
| `team_id` | Int64 | MLB id of the club. |
| `part` | String | Part of the value the row holds, such as `batting`. |
| `runs` | Float64 | Runs above average; each part adds to zero over the season. |
| `opportunities` | Float64 | Plate appearances for `batting` (none for a pitcher at bat), batters faced for `pitching`, chances otherwise. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `pbp` has no final regular-season game in `schedule` or more than one season, or `pitches` come without `expected_era` and `leverage`. |

**Example**

```python
from sportsdataverse import mlb
parts = mlb.mlb_player_value_parts(
    mlb.load_mlb_pbp([1995]), mlb.load_mlb_runners([1995]), mlb.load_mlb_schedule([1993, 1994, 1995])
)
```

### mlb_runs_per_win {#mlb_runs_per_win}

`mlb_runs_per_win(schedule: 'pl.DataFrame', *, exponent: 'float' = 0.275, return_as_pandas: 'bool' = False) -> "Union[pl.DataFrame, 'pd.DataFrame']"`

Runs that buy one win at each season's scoring level.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `schedule` | `DataFrame` |  | One or more seasons of `load_mlb_schedule`. |
| `exponent` | `float` | `0.275` | Power on runs per game in the run-to-win curve. The default was fitted on club seasons 1988 to 2023. |
| `return_as_pandas` | `bool` | `False` | Return `pandas.DataFrame` instead of polars. |

**Returns**

one row per season. | Column | Type | Description | |---|---|---| | season | Int64 | Season | | runs_per_game | Float64 | Both clubs' runs per game | | runs_per_win | Float64 | Runs that buy one win for an average club |

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season the row covers. |
| `runs_per_game` | Float64 | Both clubs' runs per game. |
| `runs_per_win` | Float64 | Runs that buy one win for an average club. |

**Example**

```python
from sportsdataverse.mlb import load_mlb_schedule, mlb_runs_per_win
mlb_runs_per_win(load_mlb_schedule([2023, 2024]))
```

### mlb_sequence_run_value {#mlb_sequence_run_value}

`mlb_sequence_run_value(pitches: 'pl.DataFrame', *, return_as_pandas: 'bool' = False) -> "'Union[pl.DataFrame, pd.DataFrame]'"`

Mean run value grouped by the ordered `(prev_pitch_type, pitch_type)` sequence.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pitches` | `DataFrame` |  | Output of `sportsdataverse.mlb.mlb_pitch_features.add_sequence_features` (needs `prev_pitch_type`, `pitch_type`, `run_value` / `delta_run_exp`). |
| `return_as_pandas` | `bool` | `False` | When `True`, return a `pandas.DataFrame`. |

**Returns**

`prev_pitch_type`, `pitch_type`, `mean_run_value`, `n` — one row per observed ordered pair (rows with a null `prev_pitch_type`, i.e. the first pitch of a PA, are dropped). Empty input returns a zero-row frame with this schema.

| col_name | type | description |
|---|---|---|
| `prev_pitch_type` | String | Pitch type of the preceding pitch in the sequence. |
| `pitch_type` | String | Pitch type of the current pitch. |
| `mean_run_value` | Float64 | Mean run value of the current pitch, grouped by the ordered (prev_pitch_type, pitch_type) pair. |
| `n` | Int64 | Number of pitches observed for this ordered pair. |

**Example**

```python
from sportsdataverse.mlb.mlb_pitch_sequencing import mlb_sequence_run_value
out = mlb_sequence_run_value(feats)
print(out.sort("mean_run_value").head())
```

### mlb_stolen_base_value {#mlb_stolen_base_value}

`mlb_stolen_base_value(sb_attempts: 'pl.DataFrame', sprint_speed: 'pl.DataFrame', poptime: 'pl.DataFrame', *, speed_bin: 'float' = 0.5, pop_bin: 'float' = 0.05, pop_col: 'str' = 'pop_2b_sba', alpha: 'float' = 2.0, return_as_pandas: 'bool' = False) -> 'Union[pl.DataFrame, pd.DataFrame]'`

Per-runner stolen-base run value, from what each attempt came to.

A stolen base is worth `RUN_VALUES["sb"]` and a caught stealing `RUN_VALUES["cs"]` (the
documented fallback constants; see the module docstring for why not
`sportsdataverse.mlb.mlb_run_values.event_run_value`). `sb_run_value` is their sum,
the value to set beside Savant: over the full 2024 season it correlates 0.91 with
`runs_stolen_on_running_act` of the basestealing run-value leaderboard (384 runners).
`sb_runs_above_expected` takes off what an average runner of that speed would have earned on
the same attempts against that catcher's pop time, from the surface of
`sb_success_surface`.

A season value needs every attempt, so pass `sb_attempts_from_statsapi` output:
`sb_attempts_from_pitches` finds only about 1 in 10. Pickoffs are not attempts here.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `sb_attempts` | `DataFrame` |  | One row per attempt (see `sb_attempts_from_statsapi`). MiLB feeds run through the same function -- there is no Savant basestealing leaderboard oracle for MiLB. |
| `sprint_speed` | `DataFrame` |  | Sprint-speed leaderboard frame (`runner_id`, `sprint_speed`). |
| `poptime` | `DataFrame` |  | Pop-time leaderboard frame (`catcher_id`, `pop_col`). |
| `speed_bin` | `float` | `0.5` | Sprint-speed bin width. Defaults to `0.5`. |
| `pop_bin` | `float` | `0.05` | Pop-time bin width. Defaults to `0.05`. |
| `pop_col` | `str` | `'pop_2b_sba'` | Pop-time column name in `poptime`. Defaults to `"pop_2b_sba"`. |
| `alpha` | `float` | `2.0` | Laplace smoothing strength for the surface. Defaults to `2.0`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

one row per runner. | Column | Type | Description | |---|---|---| | runner_id | Utf8 | Runner MLBAM id | | attempts | Int64 | Stolen-base attempts | | p_success_mean | Float64 | Mean modeled success probability across attempts | | sb_run_value | Float64 | Runs from the bases stolen and the outs made trying | | sb_runs_above_expected | Float64 | `sb_run_value` less the modeled value of the same attempts |

| col_name | type | description |
|---|---|---|
| `runner_id` | String | MLBAM player id of the baserunner, stored as a string; the table has one row per runner. |
| `attempts` | Int64 | Number of the runner's stolen-base attempts in the input. |
| `p_success_mean` | Float64 | Mean modeled stolen-base success probability across the runner's attempts. Each probability comes from the smoothed success surface binned by the runner's sprint speed, the catcher's pop time and the base; attempts with a runner or catcher on no board share a bin of their own. |
| `sb_run_value` | Float64 | Runs the runner's stolen-base attempts came to. Each steal adds the stolen-base run constant (0.175) and each caught stealing the caught-stealing one (-0.467). Rows are sorted by this value, highest first. |
| `sb_runs_above_expected` | Float64 | sb_run_value minus what the same attempts were expected to earn at their modeled success probabilities, in runs; positive means the runner beat the odds his speed, the catcher and the base gave him. |

**Example**

```python
from sportsdataverse.mlb.mlb_stolen_base import mlb_stolen_base_value
sb_value = mlb_stolen_base_value(sb_attempts, sprint_speed, poptime)
```

### mlb_times_through_order {#mlb_times_through_order}

`mlb_times_through_order(pitches: 'pl.DataFrame', *, season: 'int' = 2024, return_as_pandas: 'bool' = False) -> "'Union[pl.DataFrame, pd.DataFrame]'"`

Per-pitch fitted times-through-order fatigue adjustment.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pitches` | `DataFrame` |  | Output of `sportsdataverse.mlb.mlb_pitch_features.add_sequence_features` (needs `times_through_order`). |
| `season` | `int` | `2024` | Season year, selects the fitted `tto_penalty` coefficients via `sportsdataverse.mlb.mlb_pitching_constants.get_baselines`. |
| `return_as_pandas` | `bool` | `False` | When `True`, return a `pandas.DataFrame`. |

**Returns**

`pitcher`, `game_pk`, `at_bat_number`, `pitch_number`, `times_through_order`, `fatigue_rv_adj` (the fitted marginal penalty for that TTO level). Empty input returns a zero-row frame with this schema.

| col_name | type | description |
|---|---|---|
| `pitcher` | Int64 | MLB Advanced Media (MLBAM) id for the pitcher. |
| `game_pk` | Int64 | Game identifier. |
| `at_bat_number` | Int64 | Game-level plate-appearance sequence number. |
| `pitch_number` | Int64 | Pitch sequence number within the plate appearance. |
| `times_through_order` | Int64 | Times through the batting order (1-3). |
| `fatigue_rv_adj` | Float64 | Fitted per-TTO run-value marginal (mlb_pitching_constants.tto_penalty) for this pitch's TTO level. |

**Example**

```python
from sportsdataverse.mlb.mlb_pitch_features import pitch_features, add_sequence_features
from sportsdataverse.mlb.mlb_pitch_fatigue import mlb_times_through_order
feats = add_sequence_features(pitch_features(raw_pitches))
out = mlb_times_through_order(feats, season=2024)
print(out.select("times_through_order", "fatigue_rv_adj").unique())
```

### mlb_umpire_bias {#mlb_umpire_bias}

`mlb_umpire_bias(pitches: 'pl.DataFrame', *, model: 'Optional[Dict[str, Any]]' = None, return_as_pandas: 'bool' = False) -> "Union[pl.DataFrame, 'pd.DataFrame']"`

Per-umpire called-strike bias residual (observed minus expected).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pitches` | `DataFrame` |  | Called pitches with `umpire_id`, `description`, `plate_x`, `plate_z`, `sz_top`, `sz_bot`. |
| `model` | `Optional[Dict[str, Any]]` | `None` | Pre-fit model dict from `fit_zone_model`; fits on `pitches` itself when `None`. |
| `return_as_pandas` | `bool` | `False` | Return `pandas.DataFrame` instead of polars. |

**Returns**

one row per umpire and era (`abs_era` splits an umpire's 2026+ calls from the earlier ones; a frame on one side of 2026 keeps one row per umpire). | Column | Type | Description | |---|---|---| | umpire_id | Utf8 | Umpire identifier | | abs_era | Boolean | The calls are from 2026 on: challengeable, scored in the new plate frame | | n_called | Int64 | Called pitches observed for this umpire | | obs_strike_rate | Float64 | Realized called-strike rate | | exp_strike_rate | Float64 | Mean model-predicted called-strike probability | | bias | Float64 | obs_strike_rate - exp_strike_rate (positive = strike-generous) |

| col_name | type | description |
|---|---|---|
| `umpire_id` | String | Umpire identifier (statsapi people id, stringified). |
| `abs_era` | Boolean | The pitch is from 2026 on -- Savant location at the middle of the plate against the ABS zone, and the call was challengeable (rules/mlb.yaml#mlb-2026-abs-challenge-system); excluded from the fit, scored and reported on its own row. |
| `n_called` | Int64 | Called pitches (strike or ball) observed for this umpire. |
| `obs_strike_rate` | Float64 | Realized called-strike rate for this umpire. |
| `exp_strike_rate` | Float64 | Mean model-predicted called-strike probability for this umpire's pitches. |
| `bias` | Float64 | obs_strike_rate minus exp_strike_rate (positive = strike-generous). |

**Example**

```python
from sportsdataverse.mlb.mlb_umpire_zone import mlb_umpire_bias
bias = mlb_umpire_bias(pitches)
```

### mlb_umpire_called_strike_prob {#mlb_umpire_called_strike_prob}

`mlb_umpire_called_strike_prob(pitches: 'pl.DataFrame', *, model: 'Optional[Dict[str, Any]]' = None, return_as_pandas: 'bool' = False) -> "Union[pl.DataFrame, 'pd.DataFrame']"`

P(called strike) per pitch from the zone logistic.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pitches` | `DataFrame` |  | Frame with `plate_x`, `plate_z`, `sz_top`, `sz_bot` (one row per pitch, not required to be called pitches only). |
| `model` | `Optional[Dict[str, Any]]` | `None` | Pre-fit model dict from `fit_zone_model`; fits on `pitches` itself when `None` (using only its called pitches). |
| `return_as_pandas` | `bool` | `False` | Return `pandas.DataFrame` instead of polars. |

**Returns**

one row per input pitch. | Column | Type | Description | |---|---|---| | called_strike_prob | Float64 | P(called strike \| pitch location) | | abs_era | Boolean | The pitch is from 2026 on: middle-of-plate location, ABS zone, challengeable call |

| col_name | type | description |
|---|---|---|
| `called_strike_prob` | Float64 | P(called strike \| pitch location) from the standardized zone-coordinate logistic. |
| `abs_era` | Boolean | The pitch is from 2026 on -- Savant location at the middle of the plate against the ABS zone, and the call was challengeable (rules/mlb.yaml#mlb-2026-abs-challenge-system); excluded from the fit, scored and reported on its own row. |

**Example**

```python
from sportsdataverse.mlb.mlb_umpire_zone import mlb_umpire_called_strike_prob
prob = mlb_umpire_called_strike_prob(pitches)
```

### pitch_features {#pitch_features}

`pitch_features(pitches: 'pl.DataFrame', *, return_as_pandas: 'bool' = False) -> 'Union[pl.DataFrame, pd.DataFrame]'`

Build the per-pitch feature substrate every pitching model consumes.

Standardizes physics (velocity/spin/movement/release/extension) within
`pitcher` and season (`game_year`, else the year of `game_date`),
derives strike-zone-relative location features, pins id columns to
`Int64`, and passes Savant's per-pitch `delta_run_exp` through
unchanged as `run_value` (the single run-value label used by
Stuff+/Command+/TTO/tunneling). The season is part of the standardization
key because Savant's `release_speed` (and release point / spin) switched
from PITCHf/x readings at 50 ft to TrackMan readings at release in 2017, a
level shift of about +0.5-1 mph
(`rules/mlb.yaml#mlb-2017-release-speed-statcast`); pooling a pitcher's
2016 and 2017 pitches in one mean would read the source change as a
velocity change. A frame with neither season column standardizes within
`pitcher` alone.

When the frame carries Savant's `game_type`, the mean and SD come from
the pitcher's REGULAR-season pitches (`game_type == "R"`) and are applied
to every row. Spring-training and exhibition velocities, thrown while a
pitcher is still ramping up, therefore never move his regular-season
z-scores, and a postseason pitch is measured against his regular-season
baseline. A pitcher-season with no regular-season pitch is standardized
on its postseason pitches (`F`/`D`/`L`/`W`), and one with neither
over all its own rows, spring training included. Every row and every input column (`game_type`
included) is kept: the substrate feeds both the regular-season and the
postseason tables, and each model builder selects its season type with
`sportsdataverse.mlb.mlb_hitting_constants.filter_season_type`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pitches` | `DataFrame` |  | Raw Savant pitch frame (e.g. from `sportsdataverse.mlb.mlb_statcast_search`), one row per pitch, carrying `pitcher`, `release_speed`, `release_spin_rate`, `pfx_x`, `pfx_z`, `release_pos_x`, `release_pos_z`, `release_extension`, `plate_x`, `plate_z`, `sz_top`, `sz_bot`, `delta_run_exp`. |
| `return_as_pandas` | `bool` | `False` | When `True`, return a `pandas.DataFrame`. |

**Returns**

One row per pitch with the input columns plus `velo_z`, `spin_z`, `pfx_x_z`, `pfx_z_z`, `release_pos_x_z`, `release_pos_z_z`, `extension_z` (standardized within `pitcher` and season, against the regular-season pitches when `game_type` is present), `plate_z_norm`, `plate_x_abs`, `in_zone`, `dist_from_heart`, and `run_value`. Empty/malformed input returns a zero-row frame carrying the added schema.

| col_name | type | description |
|---|---|---|
| `velo_z` | Float64 | Release speed standardized (z-score) within pitcher. |
| `spin_z` | Float64 | Release spin rate standardized (z-score) within pitcher. |
| `pfx_x_z` | Float64 | Horizontal movement (pfx_x) standardized (z-score) within pitcher. |
| `pfx_z_z` | Float64 | Vertical movement (pfx_z) standardized (z-score) within pitcher. |
| `release_pos_x_z` | Float64 | Horizontal release position standardized (z-score) within pitcher. |
| `release_pos_z_z` | Float64 | Vertical release position standardized (z-score) within pitcher. |
| `extension_z` | Float64 | Release extension standardized (z-score) within pitcher. |
| `run_value` | Float64 | Savant per-pitch delta_run_exp, passed through unchanged as the spine's single run-value label. |
| `plate_x_abs` | Float64 | Absolute horizontal plate location (distance from the center of the zone). |
| `plate_z_norm` | Float64 | Vertical plate location normalized to the batter's own strike zone, 0 = bottom, 1 = top. |
| `in_zone` | Int64 | 1 if the pitch crossed the strike zone (normalized location + horizontal bound), else 0. |
| `dist_from_heart` | Float64 | Euclidean distance from the normalized zone center (0, 0.5) -- lower is more hittable. |

**Example**

```python
from sportsdataverse.mlb import mlb_statcast_search
from sportsdataverse.mlb.mlb_pitch_features import pitch_features
raw = mlb_statcast_search("2024-06-15", "2024-06-15", player_type="pitcher")
feats = pitch_features(raw)
print(feats.select("pitch_type", "in_zone", "run_value").head())

# Pipeline next step

feats.filter(pl.col("in_zone") == 1).group_by("pitch_type").agg(pl.col("run_value").mean())
```

### pitcher_appearance_trends {#pitcher_appearance_trends}

`pitcher_appearance_trends(pitches: 'pl.DataFrame', *, window: 'int' = 5, return_as_pandas: 'bool' = False) -> "'Union[pl.DataFrame, pd.DataFrame]'"`

Leakage-safe per-appearance trailing velocity/workload trends.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pitches` | `DataFrame` |  | Raw (or feature-substrate) pitch frame carrying `pitcher`, `game_pk`, `game_date`, `pitch_type`, `release_speed`. |
| `window` | `int` | `5` | Number of trailing PRIOR appearances used for the rolling statistics (never includes the current appearance). |
| `return_as_pandas` | `bool` | `False` | When `True`, return a `pandas.DataFrame`. |

**Returns**

Per `(pitcher, game_pk, game_date)`: `fb_velo` (this game's mean fastball `release_speed`), `velo_trend` (OLS slope of `fb_velo` over the trailing `window` prior appearances), `velo_drop` (trailing-baseline mean minus this game's `fb_velo`), `pitches_game`, `trailing_workload` (mean `pitches_game` over the trailing window), `days_rest`. The first appearance for a pitcher has null trailing stats (no prior data). Empty input returns a zero-row frame with this schema.

| col_name | type | description |
|---|---|---|
| `pitcher` | Int64 | MLB Advanced Media (MLBAM) id for the pitcher. |
| `game_pk` | Int64 | Game identifier. |
| `game_date` | Date | Calendar date of the game (YYYY-MM-DD). |
| `fb_velo` | Float64 | Mean fastball release speed for this appearance. |
| `velo_trend` | Float64 | OLS slope of fb_velo over the trailing prior appearances (leakage-safe). |
| `velo_drop` | Float64 | Trailing-baseline mean fb_velo minus this appearance's fb_velo. |
| `pitches_game` | Int64 | Pitches thrown in this appearance. |
| `trailing_workload` | Float64 | Mean pitches_game over the trailing prior appearances (leakage-safe). |
| `days_rest` | Float64 | Days since the pitcher's previous appearance. |

**Example**

```python
from sportsdataverse.mlb.mlb_pitch_injury import pitcher_appearance_trends
out = pitcher_appearance_trends(raw_pitches, window=5)
print(out.select("game_date", "velo_drop", "days_rest").tail())
```

### predict_sb_success {#predict_sb_success}

`predict_sb_success(upcoming: 'pl.DataFrame', history: 'pl.DataFrame', cutoff_date: 'Any', *, speed_bin: 'float' = 0.5, pop_bin: 'float' = 0.05, pop_col: 'str' = 'pop_2b_sba', alpha: 'float' = 2.0, return_as_pandas: 'bool' = False) -> 'Union[pl.DataFrame, pd.DataFrame]'`

As-of-date predictive P(success): the surface is fit on history strictly before `cutoff_date`.

The leakage boundary: `sportsdataverse.mlb.mlb_run_values.as_of_split`
drops every `history` row with `game_date >= cutoff_date` before the
success-rate grid is built, so `upcoming` attempts are scored only
against what was knowable at that date.

The bases grew and pickoff attempts were limited on Opening Day 2023, and the success rate jumped: a
surface fit on 2022 gave the 4,068 attempts of 2023 a 74.1% chance and 83.4% succeeded. Scoring a date
from then on with older history warns; drop the rows before 2023-03-30 once 2023 has enough of its own.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `upcoming` | `DataFrame` |  | Attempts to score, each carrying `runner_id`, `base`, `sprint_speed`, and the `pop_col` pop-time column. |
| `history` | `DataFrame` |  | Prior attempts with `game_date`, `outcome`, `sprint_speed`, and `pop_col` -- used to fit the surface via `as_of_split`. |
| `cutoff_date` | `Any` |  | Exclusive upper bound on `history["game_date"]`. |
| `speed_bin` | `float` | `0.5` | Sprint-speed bin width. Defaults to `0.5`. |
| `pop_bin` | `float` | `0.05` | Pop-time bin width. Defaults to `0.05`. |
| `pop_col` | `str` | `'pop_2b_sba'` | Pop-time column name. Defaults to `"pop_2b_sba"`. |
| `alpha` | `float` | `2.0` | Laplace smoothing strength. Defaults to `2.0`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

one row per scored attempt. | Column | Type | Description | |---|---|---| | runner_id | Utf8 | Runner MLBAM id | | base | Utf8 | Attempted base | | p_success | Float64 | Modeled success probability, as-of `cutoff_date` |

| col_name | type | description |
|---|---|---|
| `runner_id` | String | MLBAM player id of the baserunner on the scored stolen-base attempt, cast to a string. |
| `base` | String | Base the runner is attempting to steal, carried through from the upcoming-attempts input and used as one of the keys matched against the historical success-rate surface. |
| `p_success` | Float64 | Modeled probability (0-1) that the steal succeeds. It is the Laplace-smoothed success rate, (successes + alpha) / (attempts + 2*alpha), of prior attempts before the cutoff date that share the same base, sprint-speed bin and catcher pop-time bin. It defaults to 0.5 when no prior attempts fall in that cell. |

**Example**

```python
from sportsdataverse.mlb.mlb_stolen_base import predict_sb_success
preds = predict_sb_success(upcoming, history, cutoff_date=dt.date(2024, 6, 15))
```

### retrosheet_fielding_time {#retrosheet_fielding_time}

`retrosheet_fielding_time(fielding: 'pl.DataFrame', register: 'pl.DataFrame', pbp: 'pl.DataFrame', schedule: 'pl.DataFrame', *, return_as_pandas: 'bool' = False) -> "Union[pl.DataFrame, 'pd.DataFrame']"`

Time at each position by game from Retrosheet, for seasons before Statcast names the fielders.

Anything built from this must carry Retrosheet's notice (`RETROSHEET_NOTICE`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `fielding` | `DataFrame` |  | One season of `load_mlb_retrosheet_fielding`. |
| `register` | `DataFrame` |  | `load_mlb_chadwick_register`, for `key_retro` and `key_mlbam`. |
| `pbp` | `DataFrame` |  | The same season of `load_mlb_pbp`. |
| `schedule` | `DataFrame` |  | The same season of `load_mlb_schedule`. |
| `return_as_pandas` | `bool` | `False` | Return `pandas.DataFrame` instead of polars. |

**Returns**

one row per game, player and position. Pitchers are left out. | Column | Type | Description | |---|---|---| | season | Int64 | Season | | game_pk | Int64 | MLB game id | | player_id | Int64 | MLB player id | | team_id | Int64 | MLB club id | | position | Int64 | Scorer's position number, 2 to 9 | | time | Float64 | Plate appearances in the field, at 38 for each 27 outs |

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season the row covers. |
| `game_pk` | Int64 | MLB game id (`gamePk`). |
| `player_id` | Int64 | MLB id of the player. |
| `team_id` | Int64 | MLB id of the club. |
| `position` | Int64 | Scorer's position number, 2 to 9. |
| `time` | Float64 | Plate appearances in the field, at 38 for each 27 outs. |

**Example**

```python
from sportsdataverse import mlb
time = mlb.retrosheet_fielding_time(
    mlb.load_mlb_retrosheet_fielding([1995]),
    mlb.load_mlb_chadwick_register(),
    mlb.load_mlb_pbp([1995]),
    mlb.load_mlb_schedule([1995]),
)
```

### sb_attempts_from_pitches {#sb_attempts_from_pitches}

`sb_attempts_from_pitches(pitches: 'pl.DataFrame') -> 'pl.DataFrame'`

Extract stolen-base / caught-stealing attempts from pitch-level Statcast rows.

Detects attempts via a `des` regex (see module docstring for why --
the `events` column does not carry these in the flat per-pitch search)
and reads the attempting runner off the pre-play occupancy column
implied by the attempted base (2B attempt -> `on_1b`, 3B -> `on_2b`,
home -> `on_3b`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pitches` | `DataFrame` |  | A `sportsdataverse.mlb.mlb_statcast_extra.mlb_statcast_search` frame with `des`, `fielder_2`, `on_1b`/`on_2b`/`on_3b`, and (if present) `game_date`. |

**Returns**

one row per attempt. | Column | Type | Description | |---|---|---| | game_date | Date | Game date (if present in the input) | | runner_id | Utf8 | Attempting runner's MLBAM id | | catcher_id | Utf8 | Catcher MLBAM id (Savant `fielder_2`) | | base | Utf8 | `2B` \| `3B` \| `HOME` | | outcome | Utf8 | `success` \| `caught` |

| col_name | type | description |
|---|---|---|
| `game_date` | String | Game date (YYYY-MM-DD). |
| `runner_id` | String | MLBAM player id of the attempting runner as a string, read from the pre-play occupancy of the base the runner started from (first base for a 2B attempt, second for 3B, third for home). |
| `catcher_id` | String | MLBAM player id of the catcher on the play as a string, taken from Savant's fielder_2 column. |
| `base` | String | Base the runner tried to steal, parsed from the play description: "2B", "3B" or "HOME". |
| `outcome` | String | Result of the attempt: "caught" when the play description matches caught stealing, otherwise "success" for a stolen base. |

**Example**

```python
from sportsdataverse.mlb.mlb_stolen_base import sb_attempts_from_pitches
sb_attempts = sb_attempts_from_pitches(pitches)
```

### sb_attempts_from_statsapi {#sb_attempts_from_statsapi}

`sb_attempts_from_statsapi(feeds: 'Iterable[tuple[int, Mapping[str, Any]]]', pitches: 'pl.DataFrame') -> 'pl.DataFrame'`

Extract every stolen-base / caught-stealing attempt from StatsAPI game feeds.

StatsAPI records each attempt as a runner event but does not name the catcher, so
the catcher, the pitcher, the date and the bases come from the Savant pitch the attempt
happened on. An attempt that went on no pitch (a pickoff throw) has a null
`pitch_number`; that one, or one whose pitch is not in `pitches`, takes the catcher
of the plate appearance's last pitch and is not marked `catcher_throw`.

`catcher_throw` marks the attempts a catcher is judged on, as Savant's throwing
leaderboard counts them: the lead runner's steal of second or third on a pitch, with
nobody on third, that either succeeded or was caught with the catcher credited. The
trailing runner of a double steal is not marked, nor is a steal behind a runner on
third, where the catcher often holds the ball. Over 2016-2022 the marked attempts match
that board's `sb_attempts` per catcher at r 0.995 to 0.999.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `feeds` | `Iterable[tuple[int, Mapping[str, Any]]]` |  | `(game_pk, feed)` pairs, such as `{game_pk: feed}.items()`. A feed is a StatsAPI live feed (`liveData.plays.allPlays`) or play-by-play payload (`allPlays`). Games with no row in `pitches` are skipped. |
| `pitches` | `DataFrame` |  | A `sportsdataverse.mlb.mlb_statcast_extra.mlb_statcast_search` frame with `game_pk`, `at_bat_number`, `pitch_number`, `fielder_2`, `pitcher`, `on_3b` and `game_date`. Filter it to the game types wanted: the attempts follow it. |

**Returns**

one row per attempt, in feed order. | Column | Type | Description | |---|---|---| | game_date | Date | Game date | | runner_id | Utf8 | Attempting runner's MLBAM id | | catcher_id | Utf8 | Catcher MLBAM id (Savant `fielder_2`); null if no pitch names one | | base | Utf8 | `2B` \| `3B` \| `HOME` | | outcome | Utf8 | `success` \| `caught` | | game_pk | Int64 | MLB game id | | at_bat_number | Int64 | Plate appearance number in the game, from 1 | | pitch_number | Int64 | Pitch of the plate appearance the attempt happened on; null when it went on none | | pitcher_id | Utf8 | Pitcher MLBAM id | | catcher_throw | Boolean | Whether the attempt counts toward the catcher's throwing value |

| col_name | type | description |
|---|---|---|
| `game_date` | Date | Game date, from the Savant pitches. |
| `runner_id` | String | MLBAM id of the runner who tried to steal. |
| `catcher_id` | String | MLBAM id of the catcher on the pitch (Savant `fielder_2`). When the attempt has no matching pitch, the catcher on the plate appearance's last pitch; null if there is none. |
| `base` | String | Base attempted: `2B`, `3B` or `HOME`. |
| `outcome` | String | `success` or `caught`. |
| `game_pk` | Int64 | MLB game identifier, as given with the feed; the join key to Savant's pitches and the other MLB releases. |
| `at_bat_number` | Int64 | Plate appearance number within the game, starting at 1. |
| `pitch_number` | Int64 | Pitch of the plate appearance the attempt happened on. |
| `pitcher_id` | String | MLBAM id of the pitcher. |
| `catcher_throw` | Boolean | True when the attempt counts toward the catcher's throwing value: the lead runner's steal of second or third, on a known pitch with nobody on third and a known catcher, successful or caught with the catcher credited. |

**Example**

```python
from sportsdataverse.mlb.mlb_catcher_defense import mlb_catcher_throwing
from sportsdataverse.mlb import mlb_pbp_live, mlb_statcast_search
from sportsdataverse.mlb.mlb_stolen_base import sb_attempts_from_statsapi
feeds = {746856: mlb_pbp_live(746856)}
pitches = mlb_statcast_search(start_dt="2024-07-06", end_dt="2024-07-06")
attempts = sb_attempts_from_statsapi(feeds.items(), pitches)
throwing = mlb_catcher_throwing(attempts.filter("catcher_throw"))
```

### sb_success_surface {#sb_success_surface}

`sb_success_surface(sb_attempts: 'pl.DataFrame', sprint_speed: 'pl.DataFrame', poptime: 'pl.DataFrame', *, speed_bin: 'float' = 0.5, pop_bin: 'float' = 0.05, pop_col: 'str' = 'pop_2b_sba', alpha: 'float' = 2.0) -> 'pl.DataFrame'`

Empirical P(stolen-base success) surface over `(sprint speed, pop time, base)`.

Rate per bin is Laplace-smoothed: `(successes + alpha) / (n + 2 * alpha)`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `sb_attempts` | `DataFrame` |  | One row per attempt (`runner_id`, `catcher_id`, `base`, `outcome`). |
| `sprint_speed` | `DataFrame` |  | A `sportsdataverse.mlb.mlb_statcast.mlb_statcast_leaderboard_sprint_speed` frame with `runner_id` (Utf8) and `sprint_speed`. |
| `poptime` | `DataFrame` |  | A `sportsdataverse.mlb.mlb_statcast.mlb_statcast_leaderboard_poptime` frame with `catcher_id` (Utf8) and the pop-time column named by `pop_col`. |
| `speed_bin` | `float` | `0.5` | Bin width (ft/sec) for sprint speed. Defaults to `0.5`. |
| `pop_bin` | `float` | `0.05` | Bin width (seconds) for pop time. Defaults to `0.05`. |
| `pop_col` | `str` | `'pop_2b_sba'` | Name of the pop-time column in `poptime`. Defaults to `"pop_2b_sba"`. |
| `alpha` | `float` | `2.0` | Laplace smoothing strength. Defaults to `2.0`. |

**Returns**

one row per observed `(speed_b, pop_b, base)`. | Column | Type | Description | |---|---|---| | speed_b | Int64 | Sprint-speed bin index | | pop_b | Int64 | Pop-time bin index | | base | Utf8 | Attempted base | | p_success | Float64 | Laplace-smoothed empirical success probability | | n | Int64 | Attempts observed in this bin |

| col_name | type | description |
|---|---|---|
| `speed_b` | Int64 | Sprint-speed bin index: the runner's Statcast sprint speed (ft/sec) divided by the bin width (default 0.5) and floored. Null when the runner has no sprint-speed match. |
| `pop_b` | Int64 | Pop-time bin index: the catcher's pop time in seconds (by default the pop_2b_sba column) divided by the bin width (default 0.05) and floored. Null when the catcher has no pop-time match. |
| `base` | String | Base the runner attempted to steal, carried through from the attempts input. |
| `p_success` | Float64 | Laplace-smoothed empirical stolen-base success probability for the bin, computed as (successes + alpha) / (n + 2 * alpha), with alpha defaulting to 2. |
| `n` | Int64 | Number of stolen-base attempts observed in this sprint-speed, pop-time and base bin. |

**Example**

```python
from sportsdataverse.mlb.mlb_stolen_base import sb_success_surface
surface = sb_success_surface(sb_attempts, sprint_speed, poptime)
```

### siera_like {#siera_like}

`siera_like(pitches: 'pl.DataFrame', season: 'int', *, season_type: 'str' = 'regular', return_as_pandas: 'bool' = False) -> "'Union[pl.DataFrame, pd.DataFrame]'"`

SIERA-like ERA estimator from K%/BB%/GB% (**experimental / provisional**).

Evaluates the published SIERA functional form with
`mlb_pitching_constants.siera_coef`, fitted on next-season ERA for pitchers
with 200 batters faced in both seasons. On 2024-2026, seasons outside the
fit, it misses that ERA by 1.07 runs (RMSE); the average ERA misses by 1.16
and last season's own ERA by 1.43. The walk rate adds little to it, and
below a ground-ball rate of about 0.36 fewer ground balls lower the estimate.
Every pitcher is scored: under about 30 batters faced, which most postseason
lines are, the value can be far off and even negative. A pitcher
with no batted ball, or a frame without `bb_type`, is scored at a
ground-ball rate of 0, which reads about 1.2 runs too low. Use
`x_era`, checked against Savant's xERA, for how a pitcher did.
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
